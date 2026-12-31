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
package cn.edu.tsinghua.iginx.sql.key;

import cn.edu.tsinghua.iginx.engine.shared.function.FunctionUtils;
import cn.edu.tsinghua.iginx.sql.SqlParser.*;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.antlr.v4.runtime.tree.ParseTree;

/**
 * What a comma in FROM means. {@code FROM a, b} lists its sources side by side: they are aligned by
 * the row key, one row per key, as if a and b were parts of one table. The commas of a FROM clause
 * are products, as in a relational database, if a source has no row key of its own or if the query
 * relates the sources itself, in WHERE or in a correlated subquery. {@code CROSS JOIN} is always a
 * product.
 */
public final class CommaSources {

  /** Stands for any source of an enclosing query. */
  private static final int OUTER = -1;

  private CommaSources() {}

  /**
   * One answer holds for all commas of a FROM clause, so the order of its sources is irrelevant.
   */
  public static boolean alignedByKey(SelectContext select) {
    FromClauseContext from = select.fromClause();
    return from != null
        && from.joinPart().stream().anyMatch(part -> part.COMMA() != null)
        && hasRowKey(from)
        && !relatesSources(select);
  }

  private static boolean hasRowKey(FromClauseContext from) {
    return hasRowKey(from.tableReference())
        && from.joinPart().stream()
            .allMatch(
                part ->
                    (part.COMMA() != null || usesKey(part)) && hasRowKey(part.tableReference()));
  }

  private static boolean usesKey(JoinPartContext part) {
    return part.USING() != null
        && (part.KEY() != null
            || (part.colList() != null
                && part.colList().path().stream().anyMatch(KeyNames::isKey)));
  }

  private static boolean hasRowKey(TableReferenceContext source) {
    if (source.path() != null) {
      CommonTableExprContext cte = definition(source);
      return cte == null || hasRowKey(cte.queryClause());
    }
    return source.subquery() != null && hasRowKey(source.subquery().queryClause());
  }

  /** Whether each row of the result keeps a key that no other row has. */
  private static boolean hasRowKey(QueryClauseContext query) {
    while (query.inBracketQuery != null) query = query.inBracketQuery;
    SelectContext select = query.select();
    if (select == null || select.fromClause() == null || select.selectClause().DISTINCT() != null) {
      return false;
    }
    if (select.specialClause() != null) return select.specialClause().downsampleClause() != null;
    FromClauseContext from = select.fromClause();
    boolean comma = from.joinPart().stream().anyMatch(part -> part.COMMA() != null);
    return (comma ? alignedByKey(select) : hasRowKey(from)) && keepsRows(select.selectClause());
  }

  /** Aggregates and set-to-set functions do not return one row per input row. */
  private static boolean keepsRows(ParseTree node) {
    if (node instanceof SubqueryContext) return true;
    if (node instanceof FunctionNameContext && !FunctionUtils.isRowToRowFunction(node.getText())) {
      return false;
    }
    for (int i = 0; i < node.getChildCount(); i++) {
      if (!keepsRows(node.getChild(i))) return false;
    }
    return true;
  }

  /** The CTE a source refers to. Within a CTE only the ones defined before it are visible. */
  static CommonTableExprContext definition(TableReferenceContext source) {
    String name = KeyNames.path(source.path());
    ParseTree within = null;
    for (ParseTree node = source; node != null; node = node.getParent()) {
      CteClauseContext ctes = null;
      if (node instanceof CommonTableExprContext) {
        within = node;
      } else if (node instanceof SelectStatementContext) {
        ctes = ((SelectStatementContext) node).cteClause();
      } else if (node instanceof InsertValuesSpecContext) {
        ctes = ((InsertValuesSpecContext) node).cteClause();
      }
      if (ctes == null) continue;
      for (CommonTableExprContext cte : ctes.commonTableExpr()) {
        if (cte == within) break;
        if (KeyNames.identifier(cte.cteName().identifier()).equals(name)) return cte;
      }
    }
    return null;
  }

  private static boolean relatesSources(SelectContext select) {
    for (TableReferenceContext source : sources(select)) {
      if (source.subquery() != null && !referenced(source.subquery(), select).isEmpty()) {
        return true;
      }
    }
    return (select.whereClause() != null
            && relatesSources(select.whereClause().orExpression(), select))
        || hasRelatingSubquery(select, select);
  }

  /** Conditions on one source each only filter the aligned rows, however they are combined. */
  private static boolean relatesSources(OrExpressionContext condition, SelectContext select) {
    for (AndExpressionContext and : condition.andExpression()) {
      for (PredicateContext predicate : and.predicate()) {
        while (predicate.predicate() != null) predicate = predicate.predicate();
        if (predicate.orExpression() != null
            ? relatesSources(predicate.orExpression(), select)
            : referenced(predicate, select).size() > 1) {
          return true;
        }
      }
    }
    return false;
  }

  private static boolean hasRelatingSubquery(ParseTree node, SelectContext select) {
    if (node instanceof SubqueryContext) return referenced(node, select).size() > 1;
    for (int i = 0; i < node.getChildCount(); i++) {
      if (hasRelatingSubquery(node.getChild(i), select)) return true;
    }
    return false;
  }

  /** The sources of the select, or of a query around it, whose columns occur in the node. */
  private static Set<Integer> referenced(ParseTree node, SelectContext select) {
    Set<Integer> found = new HashSet<>();
    collectReferences(node, select, found);
    return found;
  }

  private static void collectReferences(ParseTree node, SelectContext select, Set<Integer> found) {
    // The name of a source is not a column, and an inner ORDER BY only sees its own query.
    if (node instanceof OrderByClauseContext
        || (node instanceof TableReferenceContext
            && ((TableReferenceContext) node).subquery() == null)) {
      return;
    }
    if (node instanceof PathContext) {
      PathContext path = (PathContext) node;
      Integer source = KeyNames.isKey(path) ? null : resolve(path, select);
      if (source != null) found.add(source);
      return;
    }
    for (int i = 0; i < node.getChildCount(); i++) {
      collectReferences(node.getChild(i), select, found);
    }
  }

  /** The nearest query with a matching source owns the column; null if it is an inner one. */
  private static Integer resolve(PathContext path, SelectContext select) {
    String name = KeyNames.path(path);
    boolean condition = false;
    boolean outside = false;
    for (ParseTree node = path.getParent(); node != null; node = node.getParent()) {
      if (node instanceof WhereClauseContext || node instanceof HavingClauseContext) {
        condition = true;
      }
      if (!(node instanceof SelectContext)) continue;
      SelectContext scope = (SelectContext) node;
      // Outside conditions, names are relative to the only source and never refer to another query.
      if (scope != select && !outside && !condition && isPath(scope)) return null;
      List<TableReferenceContext> sources = sources(scope);
      for (int i = 0; i < sources.size(); i++) {
        if (covers(sources.get(i), name)) {
          return outside ? Integer.valueOf(OUTER) : scope == select ? Integer.valueOf(i) : null;
        }
      }
      outside |= scope == select;
      condition = false;
    }
    return null;
  }

  private static List<TableReferenceContext> sources(SelectContext select) {
    List<TableReferenceContext> sources = new ArrayList<>();
    if (select.fromClause() != null) {
      sources.add(select.fromClause().tableReference());
      select.fromClause().joinPart().forEach(part -> sources.add(part.tableReference()));
    }
    return sources;
  }

  private static boolean isPath(SelectContext select) {
    List<TableReferenceContext> sources = sources(select);
    return sources.size() == 1 && sources.get(0).path() != null;
  }

  private static String prefix(TableReferenceContext source) {
    if (source.asClause() != null) return KeyNames.identifier(source.asClause().identifier());
    return source.path() == null ? null : KeyNames.path(source.path());
  }

  private static boolean covers(TableReferenceContext source, String name) {
    String prefix = prefix(source);
    if (prefix != null) return name.startsWith(prefix + ".");
    return source.subquery() != null && exports(source.subquery().queryClause(), name);
  }

  private static SelectContext firstSelect(QueryClauseContext query) {
    while (query.select() == null) {
      query = query.inBracketQuery != null ? query.inBracketQuery : query.leftQuery;
    }
    return query.select();
  }

  /** The name of the source that all columns of the select come from, null if there are several. */
  private static String singleSource(SelectContext select) {
    List<TableReferenceContext> sources = sources(select);
    if (sources.size() != 1) return null;
    TableReferenceContext source = sources.get(0);
    String prefix = prefix(source);
    return prefix != null || source.subquery() == null
        ? prefix
        : singleSource(firstSelect(source.subquery().queryClause()));
  }

  /**
   * An unnamed subquery exports its columns under the names they have inside it, an alias also with
   * the name of its source.
   */
  private static boolean exports(QueryClauseContext query, String name) {
    SelectContext select = firstSelect(query);
    for (SelectSublistContext item : select.selectClause().selectSublist()) {
      if (item.asClause() != null) {
        String alias = KeyNames.identifier(item.asClause().identifier());
        if (alias.equals(name) || (singleSource(select) + "." + alias).equals(name)) return true;
        continue;
      }
      if (item.expression() == null || item.expression().path() == null) continue;
      String column = KeyNames.path(item.expression().path());
      if (isPath(select)) {
        if (StringUtils.match(name, prefix(sources(select).get(0)) + "." + column)) return true;
      } else if (column.equals("*")) {
        if (sources(select).stream().anyMatch(source -> covers(source, name))) return true;
      } else if (StringUtils.match(name, column)) {
        return true;
      }
    }
    return false;
  }
}
