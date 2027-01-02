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
import cn.edu.tsinghua.iginx.engine.logical.utils.PathUtils;
import cn.edu.tsinghua.iginx.engine.shared.expr.*;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionUtils;
import cn.edu.tsinghua.iginx.engine.shared.operator.Rename;
import cn.edu.tsinghua.iginx.engine.shared.operator.Select;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.logical.optimizer.core.RuleCall;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import com.google.auto.service.AutoService;
import java.util.List;

@AutoService(Rule.class)
public class FilterPushDownRenameRule extends Rule {

  public FilterPushDownRenameRule() {
    /*
     * we want to match the topology like:
     *         Select
     *           |
     *         Rename
     */
    super(
        "FilterPushDownRenameRule",
        "FilterPushDownRule",
        operand(Select.class, operand(Rename.class, any())));
  }

  @Override
  public boolean matches(RuleCall call) {
    if (!super.matches(call)) {
      return false;
    }
    Select select = (Select) call.getMatchedRoot();
    Rename rename = (Rename) ((OperatorSource) select.getSource()).getOperator();
    // A new name may stand for a column of one of several sources, known only at execution.
    if (LogicalFilterUtils.getPathsFromFilter(select.getFilter()).stream()
        .anyMatch(
            path -> PathUtils.recoverRenamedPattern(rename.getAliasList(), path).size() != 1)) {
      return false;
    }
    Filter filter = replacePathByRenameMap(select.getFilter(), rename.getAliasList());
    if (filter == null) {
      return false;
    }
    call.setContext(filter);
    return true;
  }

  @Override
  public void onMatch(RuleCall call) {
    Select select = (Select) call.getMatchedRoot();
    Rename rename = (Rename) ((OperatorSource) select.getSource()).getOperator();
    select.setFilter((Filter) call.getContext());
    select.setSource(rename.getSource());
    rename.setSource(new OperatorSource(select));
    call.transformTo(rename);
  }

  /**
   * 将Filter中的列名替换为Rename之前的列名
   *
   * @return 替换后的Filter；如果有列无法确定原来的列名，返回null，此时Filter不能下推
   */
  private Filter replacePathByRenameMap(Filter filter, List<Pair<String, String>> renameMap) {
    Filter newFilter = filter.copy();
    boolean[] replaceable = {true};
    newFilter.accept(
        new FilterVisitor() {
          @Override
          public void visit(AndFilter filter) {}

          @Override
          public void visit(OrFilter filter) {}

          @Override
          public void visit(NotFilter filter) {}

          @Override
          public void visit(KeyFilter filter) {}

          @Override
          public void visit(ValueFilter filter) {
            filter.setPath(PathUtils.recoverRenamedPattern(renameMap, filter.getPath()).get(0));
          }

          @Override
          public void visit(PathFilter filter) {
            filter.setPathA(PathUtils.recoverRenamedPattern(renameMap, filter.getPathA()).get(0));
            filter.setPathB(PathUtils.recoverRenamedPattern(renameMap, filter.getPathB()).get(0));
          }

          @Override
          public void visit(BoolFilter filter) {}

          @Override
          public void visit(ExprFilter filter) {
            Expression expressionA =
                replaceExpressionByRenameMap(filter.getExpressionA(), renameMap);
            Expression expressionB =
                replaceExpressionByRenameMap(filter.getExpressionB(), renameMap);
            if (expressionA == null || expressionB == null) {
              replaceable[0] = false;
              return;
            }
            filter.setExpressionA(expressionA);
            filter.setExpressionB(expressionB);
          }

          @Override
          public void visit(InFilter inFilter) {
            inFilter.setPath(PathUtils.recoverRenamedPattern(renameMap, inFilter.getPath()).get(0));
          }
        });

    return replaceable[0] ? newFilter : null;
  }

  /**
   * 将表达式中的列名替换为Rename之前的列名，会修改传入的表达式
   *
   * @return 替换后的表达式；如果有列无法确定原来的列名，返回null
   */
  private Expression replaceExpressionByRenameMap(
      Expression expression, List<Pair<String, String>> renameMap) {
    switch (expression.getType()) {
      case Base:
        BaseExpression base = (BaseExpression) expression;
        base.setPathName(PathUtils.recoverRenamedPattern(renameMap, base.getPathName()).get(0));
        return base;
      case Function:
        return replaceFunctionByRenameMap((FuncExpression) expression, renameMap);
      case Bracket:
        BracketExpression bracket = (BracketExpression) expression;
        bracket.setExpression(replaceExpressionByRenameMap(bracket.getExpression(), renameMap));
        return bracket.getExpression() == null ? null : bracket;
      case Unary:
        UnaryExpression unary = (UnaryExpression) expression;
        unary.setExpression(replaceExpressionByRenameMap(unary.getExpression(), renameMap));
        return unary.getExpression() == null ? null : unary;
      case Binary:
        BinaryExpression binary = (BinaryExpression) expression;
        binary.setLeftExpression(
            replaceExpressionByRenameMap(binary.getLeftExpression(), renameMap));
        binary.setRightExpression(
            replaceExpressionByRenameMap(binary.getRightExpression(), renameMap));
        return binary.getLeftExpression() == null || binary.getRightExpression() == null
            ? null
            : binary;
      case Multiple:
        List<Expression> children = ((MultipleExpression) expression).getChildren();
        children.replaceAll(child -> replaceExpressionByRenameMap(child, renameMap));
        return children.contains(null) ? null : expression;
      case CaseWhen:
        CaseWhenExpression caseWhen = (CaseWhenExpression) expression;
        List<Filter> conditions = caseWhen.getConditions();
        conditions.replaceAll(condition -> replacePathByRenameMap(condition, renameMap));
        List<Expression> results = caseWhen.getResults();
        results.replaceAll(result -> replaceExpressionByRenameMap(result, renameMap));
        if (conditions.contains(null) || results.contains(null)) {
          return null;
        }
        if (caseWhen.getResultElse() != null) {
          caseWhen.setResultElse(replaceExpressionByRenameMap(caseWhen.getResultElse(), renameMap));
          return caseWhen.getResultElse() == null ? null : caseWhen;
        }
        return caseWhen;
      default:
        return expression;
    }
  }

  private Expression replaceFunctionByRenameMap(
      FuncExpression function, List<Pair<String, String>> renameMap) {
    // 函数的结果可能是下方算子算好的一列，以函数的列名命名，例如HAVING中的聚合函数
    String columnName = function.getColumnName();
    for (Pair<String, String> pair : renameMap) {
      if (pair.v.equals(columnName)) {
        return pair.k.contains("*") ? null : new BaseExpression(pair.k);
      }
    }

    // 行函数可以根据参数重新计算，只需要替换参数
    if (FunctionUtils.isRowToRowFunction(function.getFuncName())) {
      List<Expression> params = function.getExpressions();
      params.replaceAll(param -> replaceExpressionByRenameMap(param, renameMap));
      return params.contains(null) ? null : function;
    }

    // 其他函数只能取自下方的列。没有被重命名时列名不变；可能被通配符匹配时无法确定原来的列名
    boolean mayBeRenamed =
        renameMap.stream()
            .anyMatch(pair -> pair.v.contains("*") && StringUtils.match(columnName, pair.v));
    return mayBeRenamed ? null : function;
  }
}
