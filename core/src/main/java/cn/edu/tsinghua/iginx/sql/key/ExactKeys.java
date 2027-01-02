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

import cn.edu.tsinghua.iginx.engine.logical.utils.LogicalFilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.expr.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ExprFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.sql.statement.frompart.CteFromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.FromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.SubQueryFromPart;
import cn.edu.tsinghua.iginx.sql.statement.select.BinarySelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.CommonTableExpression;
import cn.edu.tsinghua.iginx.sql.statement.select.SelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.UnarySelectStatement;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Consumer;

/**
 * Makes an integer overflow an error where a query computes the row keys that INSERT writes: a key
 * that wraps around would put the row in the place of another one.
 */
public final class ExactKeys {

  private ExactKeys() {}

  public static void apply(SelectStatement statement) {
    if (statement instanceof BinarySelectStatement) {
      apply(((BinarySelectStatement) statement).getLeftQuery());
      apply(((BinarySelectStatement) statement).getRightQuery());
      return;
    }
    UnarySelectStatement select = (UnarySelectStatement) statement;
    String key = select.getKeyClause().getReplacementColumn();
    if (key != null) {
      applyToColumn(select, key);
      return;
    }
    for (FromPart part : select.getFromParts()) {
      if (part instanceof SubQueryFromPart) {
        apply(((SubQueryFromPart) part).getSubQuery());
      } else if (part instanceof CteFromPart) {
        apply(((CteFromPart) part).getCte().getStatement());
      }
    }
  }

  private static void applyToColumn(SelectStatement statement, String column) {
    List<Expression> expressions = statement.getExpressions();
    for (int i = 0; i < expressions.size(); i++) {
      Expression expression = expressions.get(i);
      String name = expression.hasAlias() ? expression.getAlias() : expression.getColumnName();
      if (name.equals(column)) {
        applyToPosition(statement, i);
      } else if (StringUtils.isPattern(name) && StringUtils.match(column, name)) {
        for (UnarySelectStatement select : getUnaryStatements(statement)) {
          applyToSources(select, column);
        }
      }
    }
  }

  /** A set operator matches the columns of its sides by position. */
  private static void applyToPosition(SelectStatement statement, int index) {
    for (UnarySelectStatement select : getUnaryStatements(statement)) {
      if (index < select.getExpressions().size()) {
        apply(select, select.getExpressions().get(index));
      }
    }
  }

  private static List<UnarySelectStatement> getUnaryStatements(SelectStatement statement) {
    if (statement instanceof UnarySelectStatement) {
      return Collections.singletonList((UnarySelectStatement) statement);
    }
    List<UnarySelectStatement> statements =
        new ArrayList<>(getUnaryStatements(((BinarySelectStatement) statement).getLeftQuery()));
    statements.addAll(getUnaryStatements(((BinarySelectStatement) statement).getRightQuery()));
    return statements;
  }

  private static void applyToSources(UnarySelectStatement select, String path) {
    for (FromPart part : select.getFromParts()) {
      if (part instanceof SubQueryFromPart) {
        applyToSource(((SubQueryFromPart) part).getSubQuery(), part.getAliasList(), path);
      } else if (part instanceof CteFromPart && path.startsWith(part.getPrefix() + ".")) {
        CommonTableExpression cte = ((CteFromPart) part).getCte();
        String name = cte.getName() + path.substring(part.getPrefix().length());
        applyToSource(cte.getStatement(), cte.getAliasList(), name);
      }
    }
    for (SubQueryFromPart part : select.getSelectSubQueryParts()) {
      applyToSource(part.getSubQuery(), part.getAliasList(), path);
    }
  }

  private static void applyToSource(
      SelectStatement source, List<Pair<String, String>> names, String path) {
    if (names.isEmpty()) {
      applyToColumn(source, path);
    }
    for (Pair<String, String> name : names) {
      if (name.v.equals(path)) {
        applyToColumn(source, name.k);
      } else if (name.k.endsWith("*") && name.v.endsWith("*") && StringUtils.match(path, name.v)) {
        String suffix = path.substring(name.v.length() - 1);
        applyToColumn(source, name.k.substring(0, name.k.length() - 1) + suffix);
      }
    }
  }

  private static void apply(UnarySelectStatement select, Expression expression) {
    List<Expression> exact = new ArrayList<>();
    visit(
        expression,
        e -> {
          if (e instanceof BaseExpression) {
            applyToSources(select, ((BaseExpression) e).getPathName());
          } else {
            setExact(e);
            exact.add(e);
          }
        });
    // A query calculates equal expressions once.
    List<Expression> others = new ArrayList<>(select.getExpressions());
    others.addAll(select.getGroupByExpressions());
    for (Expression other : others) {
      visit(
          other,
          e -> {
            if (exact.stream().anyMatch(e::equalExceptAlias)) {
              setExact(e);
            }
          });
    }
  }

  private static void setExact(Expression expression) {
    if (expression instanceof BinaryExpression) {
      ((BinaryExpression) expression).setExact(true);
    } else if (expression instanceof UnaryExpression) {
      ((UnaryExpression) expression).setExact(true);
    } else {
      ((FuncExpression) expression).setExact(true);
    }
  }

  /** Visit the columns, calculations and functions of an expression. */
  private static void visit(Expression expression, Consumer<Expression> consumer) {
    expression.accept(
        new ExpressionVisitor() {
          @Override
          public void visit(BaseExpression expression) {
            consumer.accept(expression);
          }

          @Override
          public void visit(BinaryExpression expression) {
            consumer.accept(expression);
          }

          @Override
          public void visit(BracketExpression expression) {}

          @Override
          public void visit(ConstantExpression expression) {}

          @Override
          public void visit(FromValueExpression expression) {}

          @Override
          public void visit(FuncExpression expression) {
            consumer.accept(expression);
          }

          @Override
          public void visit(MultipleExpression expression) {}

          @Override
          public void visit(UnaryExpression expression) {
            consumer.accept(expression);
          }

          @Override
          public void visit(CaseWhenExpression expression) {
            for (Filter condition : expression.getConditions()) {
              for (ExprFilter filter : LogicalFilterUtils.getExprFilters(condition)) {
                filter.getExpressionA().accept(this);
                filter.getExpressionB().accept(this);
              }
            }
          }

          @Override
          public void visit(KeyExpression expression) {}

          @Override
          public void visit(SequenceExpression expression) {}
        });
  }
}
