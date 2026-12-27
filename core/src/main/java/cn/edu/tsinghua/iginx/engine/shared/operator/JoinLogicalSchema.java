/*
 * IGinX - the polystore system with high performance
 * Copyright (C) Tsinghua University
 * TSIGinX@gmail.com
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License as published by the Free Software Foundation; either
 * version 3 of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * Lesser General Public License for more details.
 *
 * You should have received a copy of the GNU Lesser General Public License
 * along with this program; if not, write to the Free Software Foundation,
 * Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301, USA.
 */
package cn.edu.tsinghua.iginx.engine.shared.operator;

import cn.edu.tsinghua.iginx.auth.PathAuthorizer;
import cn.edu.tsinghua.iginx.engine.logical.utils.LogicalFilterUtils;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import cn.edu.tsinghua.iginx.security.SecurityConfig;
import cn.edu.tsinghua.iginx.sql.statement.frompart.FromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.PathFromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.SubQueryFromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.join.JoinCondition;
import cn.edu.tsinghua.iginx.sql.statement.frompart.join.JoinType;
import cn.edu.tsinghua.iginx.sql.statement.select.UnarySelectStatement;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Immutable snapshot of one FROM join, before the physical input headers are available. */
public final class JoinLogicalSchema {
  public enum Origin {
    LEFT,
    RIGHT,
    MERGED,
    DEFERRED,
    DOWNGRADED_KEY,
    UNKNOWN
  }

  private final List<String> leftPrefixes = new ArrayList<>();
  private final List<String> leftPatterns = new ArrayList<>();
  private final List<String> rightPatterns;
  private final Set<String> merged = new HashSet<>();
  private final Set<String> leftMerged = new HashSet<>();
  private final Set<String> downgradedKeys = new HashSet<>();
  private final boolean natural;
  private final Set<String> references;
  private final Set<String> deferred = new HashSet<>();
  private final Set<String> onPaths;
  private final InputScan leftScan;
  private final InputScan rightScan;

  /** rightIndex is the FROM index of the right input (one for the first join). */
  public JoinLogicalSchema(List<FromPart> parts, int rightIndex, Set<String> references) {
    this(parts, rightIndex, references, false);
  }

  public JoinLogicalSchema(
      List<FromPart> parts, int rightIndex, Set<String> references, boolean allowPruning) {
    rightPatterns = patterns(parts.get(rightIndex));
    boolean hasNatural = false;
    for (int i = 0; i <= rightIndex; i++) {
      FromPart part = parts.get(i);
      if (i < rightIndex) {
        leftPatterns.addAll(patterns(part));
        if (part.getPrefix() != null) {
          leftPrefixes.add(part.getPrefix() + ".");
        }
      }
      if (i > 0) {
        JoinCondition condition = part.getJoinCondition();
        merged.addAll(condition.getJoinColumns());
        if (i < rightIndex) {
          leftMerged.addAll(condition.getJoinColumns());
        }
        if (!condition.isJoinByKey()) {
          if (i == 1) {
            registerKey(parts.get(0));
          } else if (parts.get(i - 1).getJoinCondition().isJoinByKey()) {
            // A previous USING KEY produced a single shared, unqualified key.
            downgradedKeys.add(Constants.KEY);
          }
          registerKey(part);
        }
        hasNatural |= JoinType.isNaturalJoin(condition.getJoinType());
      }
    }
    natural = hasNatural;
    JoinCondition join = parts.get(rightIndex).getJoinCondition();
    onPaths =
        join.getFilter() == null
            ? Collections.emptySet()
            : Collections.unmodifiableSet(LogicalFilterUtils.getPathsFromFilter(join.getFilter()));
    this.references = new HashSet<>(references);
    // Only a mandatory cross-input equality rules out a match for every row whose
    // requested cells are all NULL. A preserved side must still emit those sparse rows.
    boolean equiJoin =
        allowPruning
            && references.stream().noneMatch(path -> path.contains("*"))
            && onPaths.stream().noneMatch(path -> path.contains("*"))
            && FilterUtils.getJoinColumnsFromFilter(join.getFilter()).stream()
                .anyMatch(
                    pair -> {
                      Origin a = originOf(pair.k);
                      Origin b = originOf(pair.v);
                      return (a == Origin.LEFT && b == Origin.RIGHT)
                          || (a == Origin.RIGHT && b == Origin.LEFT);
                    });
    JoinType type = join.getJoinType();
    leftScan =
        rightIndex == 1 && parts.get(0) instanceof PathFromPart
            ? inputScan(
                parts.get(0),
                equiJoin && (type == JoinType.InnerJoin || type == JoinType.RightOuterJoin))
            : null;
    rightScan =
        parts.get(rightIndex) instanceof PathFromPart
            ? inputScan(
                parts.get(rightIndex),
                equiJoin && (type == JoinType.InnerJoin || type == JoinType.LeftOuterJoin))
            : null;
    // Bare * expands the public result, never the hidden originals of merged columns.
    this.references.remove("*");
    if (natural && rightIndex == parts.size() - 1) {
      for (String path : this.references) {
        if (originOf(path) == Origin.DEFERRED
            && !path.startsWith(MarkJoin.MARK_PREFIX)
            && !matches(leftPatterns, path)
            && !matches(rightPatterns, path)) {
          deferred.add(path);
        }
      }
    }
  }

  private void registerKey(FromPart part) {
    String prefix = part.getPrefix();
    if (prefix != null) {
      downgradedKeys.add(prefix + "." + Constants.KEY);
    } else if (retainsSharedKey(part)) {
      downgradedKeys.add(Constants.KEY);
    }
  }

  // Simple projections preserve a shared USING KEY, but cannot create one over an ON join.
  private static boolean retainsSharedKey(FromPart part) {
    while (part instanceof SubQueryFromPart
        && ((SubQueryFromPart) part).getSubQuery() instanceof UnarySelectStatement) {
      UnarySelectStatement query = (UnarySelectStatement) ((SubQueryFromPart) part).getSubQuery();
      if (!query.isSimpleQuery() || query.isDistinct() || query.getFromParts().isEmpty()) {
        return false;
      }
      if (query.hasJoinParts()) {
        return query.getFromPart(query.getFromParts().size() - 1).getJoinCondition().isJoinByKey();
      }
      part = query.getFromPart(0);
    }
    return false;
  }

  private static List<String> patterns(FromPart part) {
    if (part instanceof SubQueryFromPart && part.hasAlias()) {
      // SubQueryFromPart.getPatterns() describes the query *before* the outer Rename.
      return Collections.singletonList(part.getPrefix() + ".*");
    }
    return new ArrayList<>(part.getPatterns());
  }

  /** Storage names, before the input's Rename. */
  public static final class InputScan {
    public final String prefix;
    public final List<String> paths;

    private InputScan(String prefix, List<String> paths) {
      this.prefix = prefix;
      this.paths = Collections.unmodifiableList(paths);
    }

    public boolean isNarrow() {
      return !paths.contains(prefix + ".*");
    }
  }

  public InputScan getInputScan(boolean left) {
    return left ? leftScan : rightScan;
  }

  private InputScan inputScan(FromPart part, boolean prune) {
    String prefix = part.getOriginPrefix();
    if (prune && !prefix.contains("*") && !mayContainReservedPaths(prefix)) {
      Set<String> dependencies = new HashSet<>(references);
      dependencies.addAll(onPaths);
      String visible = part.getPrefix() + ".";
      List<String> paths = new ArrayList<>();
      for (String path : dependencies) {
        if (path.startsWith(visible) && !downgradedKeys.contains(path)) {
          paths.add(prefix + "." + path.substring(visible.length()));
        }
      }
      if (!paths.isEmpty()) {
        Collections.sort(paths);
        return new InputScan(prefix, paths);
      }
    }
    return new InputScan(prefix, Collections.singletonList(prefix + ".*"));
  }

  // Probes run after authorization. Leave the wildcard to the authorizer when
  // the source is inside a reserved namespace or contains one.
  private static boolean mayContainReservedPaths(String prefix) {
    SecurityConfig security = SecurityConfig.getInstance();
    List<String> reserved = security.getReservedPrefixes();
    if (!security.isEnabled() || reserved.isEmpty()) {
      return false;
    }
    String scope = prefix.replace("`", "") + ".";
    return PathAuthorizer.isReserved(prefix, reserved)
        || reserved.stream().anyMatch(path -> path.startsWith(scope));
  }

  public static String scanPattern(PathFromPart part) {
    return part.getOriginPrefix() + ".*";
  }

  /**
   * Follow the result inputs of subqueries, CTEs and set operations, not storage fragment joins.
   */
  public static boolean containsJoin(Operator operator) {
    if (operator instanceof AbstractJoin) {
      AbstractJoin join = (AbstractJoin) operator;
      return join.getJoinLogicalSchema() != null || containsJoin(join.getSourceA());
    }
    if (operator instanceof UnaryOperator) {
      return containsJoin(((UnaryOperator) operator).getSource());
    }
    if (operator != null && OperatorType.isSetOperator(operator.getType())) {
      BinaryOperator set = (BinaryOperator) operator;
      return containsJoin(set.getSourceA()) || containsJoin(set.getSourceB());
    }
    return false;
  }

  private static boolean containsJoin(Source source) {
    return source instanceof OperatorSource
        && containsJoin(((OperatorSource) source).getOperator());
  }

  public boolean isLeftPath() {
    return leftScan != null;
  }

  public boolean isRightPath() {
    return rightScan != null;
  }

  /** Strip at most one known source prefix, even when the left input is itself a join. */
  public String getLeftRelativePath(String fullName) {
    if (leftMerged.contains(fullName)) {
      return fullName;
    }
    int length = 0;
    for (String prefix : leftPrefixes) {
      if (fullName.startsWith(prefix)) {
        length = Math.max(length, prefix.length());
      }
    }
    return fullName.substring(length);
  }

  /** Final unqualified NATURAL references that still need to bind against the output header. */
  public Set<String> getDeferredColumns() {
    return Collections.unmodifiableSet(deferred);
  }

  /** ON dependencies must remain valid even if the optimizer moves a conjunct to an input. */
  public Set<String> getOnPaths() {
    return onPaths;
  }

  public boolean needsOriginal(String fullName) {
    return references.stream().anyMatch(pattern -> StringUtils.match(fullName, pattern));
  }

  public Set<String> getMergedColumns() {
    return Collections.unmodifiableSet(merged);
  }

  public boolean hasAttribute(String path) {
    return merged.contains(path)
        || downgradedKeys.contains(path)
        || (natural && !path.contains("."))
        || matches(leftPatterns, path)
        || matches(rightPatterns, path);
  }

  private static boolean matches(List<String> patterns, String path) {
    return patterns.stream().anyMatch(pattern -> StringUtils.match(path, pattern));
  }

  /** Only a unique, ordinary input column can move through this JOIN. */
  public Origin originOf(String path) {
    if (merged.contains(path)) {
      return Origin.MERGED;
    }
    if (path.contains("*")) {
      return Origin.UNKNOWN;
    }
    if (downgradedKeys.contains(path)) {
      return Origin.DOWNGRADED_KEY;
    }
    if (natural && !path.contains(".")) {
      return Origin.DEFERRED;
    }
    boolean left = matches(leftPatterns, path);
    boolean right = matches(rightPatterns, path);
    if (left == right) {
      return Origin.UNKNOWN;
    }
    return left ? Origin.LEFT : Origin.RIGHT;
  }
}
