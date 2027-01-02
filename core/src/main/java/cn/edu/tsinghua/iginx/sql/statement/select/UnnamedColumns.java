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
package cn.edu.tsinghua.iginx.sql.statement.select;

import static cn.edu.tsinghua.iginx.sql.SQLConstant.DOT;

import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.sql.statement.frompart.FromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.SubQueryFromPart;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The columns of a subquery without a name. They keep the names that they have in the subquery. The
 * alias s of a column of n may be written as n.s, and it is shown like this if another source has
 * an alias s as well.
 */
public class UnnamedColumns {

  /** The source of the columns, null if there are several. */
  private final String source;

  private final UnarySelectStatement select;

  /** The columns that the subquery shows by an alias. */
  private final Set<String> aliases = new HashSet<>();

  /** The aliases that need the name of the source. */
  private final Set<String> shared = new HashSet<>();

  public UnnamedColumns(SelectStatement subQuery, Set<String> sharedAliases) {
    this.select = subQuery.getFirstUnarySelectStatement();
    Set<String> sources = select.getSourceNames();
    this.source = sources.size() == 1 ? sources.iterator().next() : null;
    initAliases();
    if (source != null) {
      shared.addAll(aliases);
      shared.retainAll(sharedAliases);
    }
  }

  private void initAliases() {
    Set<String> inner = new HashSet<>();
    for (FromPart part : select.getFromParts()) {
      if (isUnnamed(part)) {
        UnnamedColumns columns = ((SubQueryFromPart) part).getUnnamedColumns();
        columns.aliases.stream()
            .filter(alias -> !columns.shared.contains(alias))
            .forEach(inner::add);
      }
    }
    for (Expression expression : select.getExpressions()) {
      if (expression.hasAlias()) {
        // The alias key has the name of its source already.
        if (source == null || !expression.getAlias().startsWith(source + DOT)) {
          aliases.add(expression.getAlias());
        }
      } else if (expression.getColumnName().equals(Constants.ALL_PATH)) {
        aliases.addAll(inner);
      } else if (inner.contains(expression.getColumnName())) {
        aliases.add(expression.getColumnName());
      }
    }
  }

  private static boolean isUnnamed(FromPart part) {
    return part instanceof SubQueryFromPart && !part.hasAlias();
  }

  /** The name of each column inside the subquery and outside it, empty if they are the same. */
  public List<Pair<String, String>> getAliasList() {
    if (shared.isEmpty()) {
      return Collections.emptyList();
    }
    List<Pair<String, String>> names = new ArrayList<>();
    for (Expression expression : select.getExpressions()) {
      String name = expression.hasAlias() ? expression.getAlias() : expression.getColumnName();
      if (name.equals(Constants.ALL_PATH)) {
        for (FromPart part : select.getFromParts()) {
          part.getPatterns().forEach(pattern -> names.add(new Pair<>(pattern, getName(pattern))));
        }
      } else {
        names.add(new Pair<>(name, getName(name)));
      }
    }
    return names;
  }

  /** The names outside the subquery for columns or patterns inside it. */
  public List<String> getNames(List<String> columns) {
    return columns.stream().map(this::getName).distinct().collect(Collectors.toList());
  }

  private String getName(String column) {
    return shared.contains(column) ? source + DOT + column : column;
  }

  /** The source of the columns if some of them are shown with it, or else null. */
  public String getSharedSource() {
    return shared.isEmpty() ? null : source;
  }

  /**
   * Find the aliases that a query means by a path.
   *
   * @return their names, empty if the path is no alias of a subquery without a name
   */
  public static List<String> find(String path, List<FromPart> parts) {
    List<String> names = new ArrayList<>();
    for (FromPart part : parts) {
      if (isColumn(path, part)) {
        return Collections.emptyList();
      }
      if (isUnnamed(part)) {
        String name = ((SubQueryFromPart) part).getUnnamedColumns().find(path);
        if (name != null) {
          names.add(name);
        }
      }
    }
    // The alias of a subquery with several sources has no other name than itself.
    return Collections.frequency(names, path) == 1 ? Collections.singletonList(path) : names;
  }

  private String find(String path) {
    if (aliases.contains(path)) {
      return getName(path);
    }
    if (source == null || !path.startsWith(source + DOT)) {
      return null;
    }
    String alias = path.substring(source.length() + DOT.length());
    return aliases.contains(alias) ? getName(alias) : null;
  }

  /** Whether the source has a column of this name that is no alias. */
  private static boolean isColumn(String path, FromPart part) {
    if (!isUnnamed(part)) {
      return part.getPatterns().stream().anyMatch(pattern -> StringUtils.match(path, pattern));
    }
    UnarySelectStatement select = ((SubQueryFromPart) part).getUnnamedColumns().select;
    return select.getExpressions().stream()
        .filter(expression -> !expression.hasAlias())
        .map(Expression::getColumnName)
        .filter(name -> StringUtils.match(path, name))
        .anyMatch(
            name ->
                StringUtils.isPattern(name)
                    ? select.getFromParts().stream().anyMatch(inner -> isColumn(path, inner))
                    : UnnamedColumns.find(path, select.getFromParts()).isEmpty());
  }
}
