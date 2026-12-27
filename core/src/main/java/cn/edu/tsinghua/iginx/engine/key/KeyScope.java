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
package cn.edu.tsinghua.iginx.engine.key;

import static cn.edu.tsinghua.iginx.engine.key.KeyPlan.*;

import cn.edu.tsinghua.iginx.sql.SqlParser.*;
import cn.edu.tsinghua.iginx.sql.key.KeyNames;
import cn.edu.tsinghua.iginx.thrift.ColumnRole;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.*;
import java.util.regex.Pattern;
import org.antlr.v4.runtime.tree.ParseTree;

/** A lexical scope. Only an explicit qualifier may cross a query boundary. */
final class KeyScope implements KeyExpressions.PathExpansion {
  private final KeyQuery.Execution execution;
  private final KeyScope outer;
  private final List<Slot> slots;
  private final boolean singlePath;
  private final boolean subquery;
  private final Map<SubqueryContext, Plan> plans = new IdentityHashMap<>();
  private Map<String, Expr> aliases = Collections.emptyMap();
  private boolean having;
  private boolean bindingAllKeys;
  private boolean bindingCondition;
  java.util.function.IntConsumer validateCapture = i -> {};
  private int captures;

  int captures() {
    return captures;
  }

  cn.edu.tsinghua.iginx.sql.IginXSqlVisitor visitor() {
    return execution.visitor;
  }

  KeyScope(KeyQuery.Execution execution, KeyScope outer, List<Slot> slots) {
    this(execution, outer, slots, null);
  }

  KeyScope(KeyQuery.Execution execution, KeyScope outer, List<Slot> slots, FromClauseContext from) {
    this.execution = execution;
    this.outer = outer;
    this.slots = slots;
    // Same rule as UnarySelectStatement.isFromSinglePath(): a path or CTE, not a derived table.
    singlePath = from != null && from.joinPart().isEmpty() && from.tableReference().path() != null;
    ParseTree node = from;
    while (node != null && !(node instanceof SubqueryContext)) node = node.getParent();
    subquery = node != null;
  }

  void aliases(Map<String, Expr> aliases, boolean having) {
    this.aliases = aliases;
    this.having = having;
  }

  @Override
  public Expr expr(ExpressionContext ctx) {
    return KeyExpressions.bind(this, ctx);
  }

  @Override
  public Expr condition(OrExpressionContext ctx) {
    boolean nested = bindingCondition;
    bindingCondition = true;
    try {
      return KeyExpressions.condition(this, ctx);
    } finally {
      bindingCondition = nested;
    }
  }

  Expr where(OrExpressionContext ctx, int[] origins) {
    if (origins.length < 2 || !KeyPredicates.localKey(ctx)) return condition(ctx);
    for (int index : origins) {
      if (index < 0) throw error("Every joined source must have a row key for WHERE KEY.");
    }
    // Bind once, including constants, subqueries and correlated references. Only the
    // current block's bare KEY is a parameter; an inner SELECT owns a different scope.
    Expr predicate;
    bindingAllKeys = true;
    try {
      predicate = condition(ctx);
    } finally {
      bindingAllKeys = false;
    }
    return new Expr(
        predicate.name,
        DataType.BOOLEAN,
        predicate.aggregate,
        true,
        -1,
        frame -> {
          boolean unknown = false;
          try {
            for (int index : origins) {
              frame.predicateKey = index;
              Object value = predicate.get(frame);
              if (Boolean.FALSE.equals(value)) return false;
              unknown |= value == null;
            }
            return unknown ? null : Boolean.TRUE;
          } finally {
            frame.predicateKey = -1;
            frame.predicateValues = null;
          }
        });
  }

  @Override
  public Object constant(ConstantContext ctx) {
    return execution.visitor.parseValue(ctx);
  }

  @Override
  public Plan subquery(SubqueryContext ctx) {
    return plans.computeIfAbsent(ctx, q -> execution.subquery(q, this));
  }

  @Override
  public Expr key() {
    if (bindingAllKeys) {
      return new Expr("KEY", DataType.LONG, false, true, -1, f -> f.row[f.predicateKey]);
    }
    return currentKey();
  }

  // An AllKeys parameter is not an independent row key to pass implicitly to a UDF.
  Expr currentKey() {
    for (int i = 0; i < slots.size(); i++) {
      if (slots.get(i).key()) return column(i, 0);
    }
    throw error("The current query does not have a row key.");
  }

  String argumentLabel(Expr expr) {
    return expr.direct < 0 ? expr.name : slots.get(expr.direct).label();
  }

  private Expr column(int index, int depth) {
    Slot slot = slots.get(index);
    if (depth > 0) {
      validateCapture.accept(index);
      captures++;
    }
    boolean key = slot.role != ColumnRole.VALUE;
    return new Expr(
        slot.key() ? "KEY" : slot.field.getName(),
        slot.field.getType(),
        false,
        key,
        depth == 0 ? index : -1,
        frame -> {
          for (int i = 0; i < depth; i++) frame = frame.parent;
          return frame.row[index];
        });
  }

  @Override
  public Expr path(PathContext path) {
    List<Expr> result = expand(path);
    if (result.size() != 1) throw ambiguousColumn(path.getText());
    return result.get(0);
  }

  @Override
  public List<Expr> expand(PathContext path) {
    List<NodeNameContext> nodes = path.nodeName();
    if (KeyNames.isKey(path)) return Collections.singletonList(key());
    String name = KeyNames.path(path);
    boolean wildcard = nodes.stream().anyMatch(n -> n.STAR() != null);
    Expr alias = nodes.size() == 1 ? aliases.get(name) : null;
    if (alias != null && !having) return Collections.singletonList(alias);
    // scanSlots already removed the FROM prefix. In FROM a, a.key is the suffix of
    // a.a.key, not a qualified spelling of `key`. Never retry a missing suffix as a qualifier.
    if (singlePath && outer == null) return local(name, wildcard, alias);
    // Match whole nodes, longest qualifier first in the nearest scope. Never split quoted dots.
    List<String> prefixes = new ArrayList<>();
    StringJoiner prefix = new StringJoiner(".");
    for (int i = 0; i < nodes.size() - 1; i++) {
      prefixes.add(prefix.add(KeyNames.node(nodes.get(i))).toString());
    }
    int depth = 0;
    for (KeyScope scope = this; scope != null; scope = scope.outer, depth++) {
      String source = null;
      for (Slot slot : scope.slots) {
        if (slot.source != null
            && prefixes.contains(slot.source)
            && (source == null || slot.source.length() > source.length())) source = slot.source;
      }
      if (source != null) {
        // A local prefix shadows an identically named outer source. Only an actual
        // outer reference (or a local relation such as a JOIN) consumes its qualifier.
        if (depth == 0 && singlePath) break;
        if (depth > 1) {
          // An indirect capture also parameterizes every intervening subquery.
          for (KeyScope s = outer; s != scope; s = s.outer) s.captures++;
        }
        return scope.lookup(source, name.substring(source.length() + 1), wildcard, depth, null);
      }
    }
    return local(name, wildcard, alias);
  }

  /**
   * Names are relative to a single path. Conditions of a subquery spell it out in queries without
   * KEY, to tell its columns from those of the outer query, so accept that here as well.
   */
  private List<Expr> local(String name, boolean wildcard, Expr alias) {
    if (singlePath && subquery && bindingCondition && alias == null) {
      String prefix = slots.get(0).source + ".";
      if (name.startsWith(prefix)
          && slots.stream().noneMatch(s -> s.role == ColumnRole.VALUE && s.name.equals(name))) {
        return lookup(slots.get(0).source, name.substring(prefix.length()), wildcard, 0, null);
      }
    }
    return lookup(null, name, wildcard, 0, alias);
  }

  private List<Expr> lookup(
      String source, String relative, boolean wildcard, int depth, Expr alias) {
    List<Expr> matches = new ArrayList<>();
    Pattern pattern =
        wildcard ? Pattern.compile(Pattern.quote(relative).replace("*", "\\E.*\\Q")) : null;
    for (int i = 0; i < slots.size(); i++) {
      Slot slot = slots.get(i);
      if (source == null ? slot.hidden : !source.equals(slot.source)) continue;
      if (slot.role != ColumnRole.VALUE) continue;
      if (pattern == null
          ? slot.name.equals(relative)
          : pattern.matcher(slot.name).matches()
              || (source == null
                  && !singlePath
                  && pattern.matcher(slot.field.getName()).matches())) {
        matches.add(column(i, depth));
      }
    }
    if (alias != null) {
      if (!matches.isEmpty() && (matches.size() != 1 || matches.get(0).direct != alias.direct)) {
        throw ambiguousColumn(relative);
      }
      return Collections.singletonList(alias);
    }
    if (matches.isEmpty()) {
      String name = source == null ? relative : source + "." + relative;
      if (wildcard) throw error("No columns match '" + name + "'.");
      throw error("Column '" + name + "' does not exist.");
    }
    return matches;
  }
}
