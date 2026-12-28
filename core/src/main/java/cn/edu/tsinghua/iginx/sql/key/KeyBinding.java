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

import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.SqlParser.*;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.TerminalNode;

/** Tells from the syntax alone which queries have to be bound by the role of the row key. */
public final class KeyBinding {
  private KeyBinding() {}

  /**
   * Simple bounds on the key of a stored path stay with the ordinary planner wherever they occur in
   * a query, so that it can push them down to the storage engine and optimise the rest.
   */
  public static boolean requiresBinding(ParseTree node) {
    if (node instanceof TableReferenceContext && ((TableReferenceContext) node).path() != null)
      return false;
    if (node instanceof PredicateContext) {
      PredicateContext p = (PredicateContext) node;
      if (p.KEY() != null
          && p.constant() != null
          && p.constant().INT() != null
          && p.comparisonOperator() != null
          && p.comparisonOperator().getText().matches("==?|<=?|>=?")
          && p.constant().getText().length() < 19
          && simpleRange(p)) return false;
      if (p.predicate() != null
          || ((p.inOperator() != null || p.stringLikeOperator() != null)
              && !p.expression().isEmpty())) return true;
    }
    if (node instanceof OrderByClauseContext
        && node.getParent() instanceof SelectStatementContext) {
      SelectStatementContext top = (SelectStatementContext) node.getParent();
      SelectContext s = top.queryClause().select();
      OrderByClauseContext sort = (OrderByClauseContext) node;
      if (sort.KEY() != null
          && sort.orderItem().isEmpty()
          && s != null
          && s.fromClause() != null
          && s.fromClause().joinPart().isEmpty()
          && passesThroughRowKey(s.fromClause().tableReference())
          && s.specialClause() == null
          && s.selectClause().DISTINCT() == null
          && s.selectClause().selectSublist().stream()
              .allMatch(i -> i.expression() != null && i.expression().path() != null)) return false;
    }
    if (node instanceof JoinPartContext && ((JoinPartContext) node).LR_BRACKET() != null)
      return true;
    if (node instanceof TerminalNode) {
      int type = ((TerminalNode) node).getSymbol().getType();
      return type == SqlParser.KEY
          || (type == SqlParser.BACK_QUOTE_STRING_LITERAL_NOT_EMPTY
              && node.getText().equalsIgnoreCase("`key`"));
    }
    for (int i = 0; i < node.getChildCount(); i++)
      if (requiresBinding(node.getChild(i))) return true;
    return false;
  }

  private static boolean simpleRange(PredicateContext ctx) {
    ParseTree p = ctx.getParent();
    while (p instanceof AndExpressionContext
        || p instanceof OrExpressionContext
        || isPlainGroup(p)) {
      p = p.getParent();
    }
    if (!(p instanceof WhereClauseContext) || !(p.getParent() instanceof SelectContext))
      return false;
    SelectContext select = (SelectContext) p.getParent();
    FromClauseContext from = select.fromClause();
    // A plain JOIN has no row key. Even a single bound must use AllKeys.
    if (from == null || !from.joinPart().isEmpty()) return false;
    return passesThroughRowKey(from.tableReference()) && independent(select);
  }

  /** Parentheses without a NOT in front of them. */
  private static boolean isPlainGroup(ParseTree node) {
    return node instanceof PredicateContext
        && ((PredicateContext) node).orExpression() != null
        && ((PredicateContext) node).NOT() == null
        && ((PredicateContext) node).EXCLAMATION() == null;
  }

  /**
   * The planner turns the conditions of a correlated subquery into those of a join, whose rows have
   * no key. INSERT maps the row keys of its query itself, and the streaming executor cannot plan a
   * VALUE2META whose subquery has a filter.
   */
  private static boolean independent(SelectContext select) {
    for (ParseTree node = select; node != null; node = node.getParent()) {
      if (node instanceof SelectStatementContext) return true;
      if (node instanceof SelectClauseContext
          && ((SelectClauseContext) node).VALUE2META() != null) {
        return false;
      }
      if (node instanceof SelectContext && CommaSources.isCorrelated((SelectContext) node)) {
        return false;
      }
    }
    return false;
  }

  // The legacy range filter silently drops rows without a key. Only bypass binding for
  // a physical source or a chain of ordinary projections known to preserve its row key.
  private static boolean passesThroughRowKey(TableReferenceContext source) {
    while (true) {
      QueryClauseContext query;
      if (source.subquery() != null) {
        query = source.subquery().queryClause();
      } else {
        CommonTableExprContext cte = source.path() == null ? null : CommaSources.definition(source);
        if (cte == null) return source.path() != null;
        query = cte.queryClause();
      }
      SelectContext inner = query.select();
      if (inner == null
          || inner.fromClause() == null
          || !inner.fromClause().joinPart().isEmpty()
          || inner.specialClause() != null
          || inner.selectClause().DISTINCT() != null
          || inner.selectClause().selectSublist().isEmpty()) return false;
      for (SelectSublistContext item : inner.selectClause().selectSublist()) {
        if (item.asKeyClause() != null
            || item.expression() == null
            || item.expression().path() == null
            || KeyNames.isKey(item.expression().path())) return false;
      }
      source = inner.fromClause().tableReference();
    }
  }
}
