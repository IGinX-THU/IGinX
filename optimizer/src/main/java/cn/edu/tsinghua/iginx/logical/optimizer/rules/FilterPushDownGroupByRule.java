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
package cn.edu.tsinghua.iginx.logical.optimizer.rules;

import cn.edu.tsinghua.iginx.engine.logical.utils.LogicalFilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.expr.BinaryExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.BracketExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.CaseWhenExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.expr.FuncExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.MultipleExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.UnaryExpression;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionUtils;
import cn.edu.tsinghua.iginx.engine.shared.operator.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.logical.optimizer.core.RuleCall;
import com.google.auto.service.AutoService;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;

@AutoService(Rule.class)
public class FilterPushDownGroupByRule extends Rule {
  private static List<OperatorType> validOps =
      Arrays.asList(OperatorType.GroupBy, OperatorType.Distinct);

  public FilterPushDownGroupByRule() {
    /*
     * we want to match the topology like:
     *         Select
     *           |
     *     GroupBy/Distinct
     */
    super(
        "FilterPushDownGroupByRule",
        "FilterPushDownRule",
        operand(Select.class, operand(AbstractUnaryOperator.class, any())));
  }

  @Override
  public boolean matches(RuleCall call) {
    Select select = (Select) call.getMatchedRoot();
    AbstractUnaryOperator operator =
        (AbstractUnaryOperator) call.getChildrenIndex().get(select).get(0);
    if (!validOps.contains(operator.getType())) {
      return false;
    }

    // 如果没有GroupBy Key，不能下推
    List<String> groupByCols = getGroupByCols(operator);
    if (groupByCols.isEmpty()) {
      return false;
    }

    // 分解Filter为一系列AND连接的子条件
    List<Filter> splitFilters = LogicalFilterUtils.splitFilter(select.getFilter());
    List<Filter> pushFilters = new ArrayList<>(), remainFilters = new ArrayList<>();
    for (Filter filter : splitFilters) {
      // 如果Filter中的列仅包含GroupBy Key，且不含聚合函数，可以下推，否则不行
      if (new HashSet<>(groupByCols).containsAll(LogicalFilterUtils.getPathsFromFilter(filter))
          && !hasNonRowFunction(filter)) {
        pushFilters.add(filter);
      } else {
        remainFilters.add(filter);
      }
    }

    if (pushFilters.isEmpty()) {
      return false;
    }

    call.setContext(new Object[] {pushFilters, remainFilters});
    return true;
  }

  @Override
  public void onMatch(RuleCall call) {
    List<Filter> pushFilters = (List<Filter>) ((Object[]) call.getContext())[0];
    List<Filter> remainFilters = (List<Filter>) ((Object[]) call.getContext())[1];

    Select select = (Select) call.getMatchedRoot();
    AbstractUnaryOperator operator =
        (AbstractUnaryOperator) call.getChildrenIndex().get(select).get(0);
    Select newSelect =
        new Select(operator.getSource(), new AndFilter(pushFilters), select.getTagFilter());
    operator.setSource(new OperatorSource(newSelect));

    if (remainFilters.isEmpty()) {
      call.transformTo(operator);
    } else {
      select.setFilter(new AndFilter(remainFilters));
      call.transformTo(select);
    }
  }

  private List<String> getGroupByCols(AbstractUnaryOperator operator) {
    if (operator.getType() == OperatorType.GroupBy) {
      return ((GroupBy) operator).getGroupByCols();
    } else if (operator.getType() == OperatorType.Distinct) {
      return ((Distinct) operator).getPatterns();
    }
    throw new IllegalArgumentException("OperatorType is not GroupBy or Distinct");
  }

  /** 判断Filter中是否含有行函数以外的函数，例如聚合函数。它们的结果由GroupBy算出，在GroupBy下方无法得到 */
  private static boolean hasNonRowFunction(Filter filter) {
    return LogicalFilterUtils.getExprFilters(filter).stream()
        .anyMatch(
            exprFilter ->
                hasNonRowFunction(exprFilter.getExpressionA())
                    || hasNonRowFunction(exprFilter.getExpressionB()));
  }

  private static boolean hasNonRowFunction(Expression expression) {
    switch (expression.getType()) {
      case Function:
        FuncExpression function = (FuncExpression) expression;
        return !FunctionUtils.isRowToRowFunction(function.getFuncName())
            || hasNonRowFunction(function.getExpressions());
      case Bracket:
        return hasNonRowFunction(((BracketExpression) expression).getExpression());
      case Unary:
        return hasNonRowFunction(((UnaryExpression) expression).getExpression());
      case Binary:
        BinaryExpression binary = (BinaryExpression) expression;
        return hasNonRowFunction(binary.getLeftExpression())
            || hasNonRowFunction(binary.getRightExpression());
      case Multiple:
        return hasNonRowFunction(((MultipleExpression) expression).getChildren());
      case CaseWhen:
        CaseWhenExpression caseWhen = (CaseWhenExpression) expression;
        return caseWhen.getConditions().stream()
                .anyMatch(FilterPushDownGroupByRule::hasNonRowFunction)
            || hasNonRowFunction(caseWhen.getResults())
            || (caseWhen.getResultElse() != null && hasNonRowFunction(caseWhen.getResultElse()));
      default:
        return false;
    }
  }

  private static boolean hasNonRowFunction(List<Expression> expressions) {
    return expressions.stream().anyMatch(FilterPushDownGroupByRule::hasNonRowFunction);
  }
}
