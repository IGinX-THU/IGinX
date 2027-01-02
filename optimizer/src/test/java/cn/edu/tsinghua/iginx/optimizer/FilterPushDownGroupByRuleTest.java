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
package cn.edu.tsinghua.iginx.optimizer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.BinaryExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.BracketExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.CaseWhenExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.ConstantExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.expr.FuncExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Operator;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionCall;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionParams;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Sum;
import cn.edu.tsinghua.iginx.engine.shared.operator.GroupBy;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Reorder;
import cn.edu.tsinghua.iginx.engine.shared.operator.Select;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ExprFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.OrFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.visitor.IndexVisitor;
import cn.edu.tsinghua.iginx.engine.shared.source.EmptySource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.logical.optimizer.core.RuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.rbo.RBORuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.FilterPushDownGroupByRule;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import org.junit.jupiter.api.Test;

public class FilterPushDownGroupByRuleTest {

  private static final String GROUP_BY =
      "[GroupBy] GroupByCols: a.k, FuncList(Name, FuncType): (sum, System),"
          + " MappingType: SetMapping isDistinct: false\n";

  private final FilterPushDownGroupByRule rule = new FilterPushDownGroupByRule();

  @Test
  public void testAggregateOnGroupByKeyNotPushedDown() {
    assertNotPushedDown(greaterThan(function("sum", new BaseExpression("a.k")), 2L));
    assertNotPushedDown(greaterThan(function("max", new BaseExpression("a.k")), 2L));
    // 参数中没有列
    assertNotPushedDown(greaterThan(function("count", new ConstantExpression(1L)), 2L));
  }

  @Test
  public void testAggregateNestedInExpressionNotPushedDown() {
    Expression sum = function("sum", new BaseExpression("a.k"));
    Expression sumPlusOne =
        new BracketExpression(new BinaryExpression(sum, new ConstantExpression(1L), Operator.PLUS));
    assertNotPushedDown(
        greaterThan(
            new BinaryExpression(new ConstantExpression(2L), sumPlusOne, Operator.STAR), 6L));
    // 行函数的参数中有聚合函数
    assertNotPushedDown(greaterThan(function("ratio", sum, new BaseExpression("a.k")), 1L));
    // 聚合函数在比较符右侧
    assertNotPushedDown(new ExprFilter(new BaseExpression("a.k"), Op.L, sum));
  }

  @Test
  public void testAggregateInCaseWhenNotPushedDown() {
    Expression sum = function("sum", new BaseExpression("a.k"));
    Filter keyFilter = new ValueFilter("a.k", Op.G, new Value(1L));
    Expression one = new ConstantExpression(1L);

    assertNotPushedDown(greaterThan(caseWhen(greaterThan(sum, 2L), one, one), 0L));
    assertNotPushedDown(
        greaterThan(
            caseWhen(new AndFilter(Arrays.asList(greaterThan(sum, 2L), keyFilter)), one, one), 0L));
    assertNotPushedDown(greaterThan(caseWhen(keyFilter, sum, one), 0L));
    assertNotPushedDown(greaterThan(caseWhen(keyFilter, one, sum), 0L));
    assertNotPushedDown(greaterThan(caseWhen(keyFilter, sum, null), 0L));
  }

  @Test
  public void testAggregateOrGroupByKeyNotPushedDown() {
    assertNotPushedDown(
        new OrFilter(
            Arrays.asList(
                greaterThan(function("sum", new BaseExpression("a.k")), 2L),
                new ValueFilter("a.k", Op.E, new Value(2L)))));
  }

  @Test
  public void testOnlyGroupByKeyConditionPushedDown() {
    Filter filter =
        new AndFilter(
            Arrays.asList(
                greaterThan(function("sum", new BaseExpression("a.k")), 2L),
                new ValueFilter("a.k", Op.L, new Value(3L))));
    Reorder root = buildTree(filter);

    assertTrue(applyRule(root));
    String expected =
        "[Reorder] Order: *\n"
            + "  [Select] Filter: (sum(a.k) > 2)\n"
            + ("    " + GROUP_BY)
            + "      [Select] Filter: (a.k < 3)\n"
            + "        [Project] Patterns: *\n";
    assertEquals(expected, TreePrinter.getTreeInfo(root));

    // 留在上方的条件不能再次匹配，否则规则会一直执行
    assertFalse(applyRule(root));
    assertEquals(expected, TreePrinter.getTreeInfo(root));
  }

  @Test
  public void testRowFunctionOnGroupByKeyPushedDown() {
    Expression ratio = function("ratio", new BaseExpression("a.k"), new ConstantExpression(2L));
    Reorder root = buildTree(greaterThan(ratio, 1L));

    assertTrue(applyRule(root));
    assertEquals(
        "[Reorder] Order: *\n"
            + ("  " + GROUP_BY)
            + "    [Select] Filter: (ratio(a.k, 2) > 1)\n"
            + "      [Project] Patterns: *\n",
        TreePrinter.getTreeInfo(root));
  }

  private static Expression function(String name, Expression... params) {
    return new FuncExpression(name, new ArrayList<>(Arrays.asList(params)));
  }

  private static Expression caseWhen(Filter condition, Expression result, Expression resultElse) {
    return new CaseWhenExpression(
        Collections.singletonList(condition),
        Collections.singletonList(result),
        resultElse,
        "&case0");
  }

  private static Filter greaterThan(Expression expression, long value) {
    return new ExprFilter(expression, Op.G, new ConstantExpression(value));
  }

  /** 构造 select k, sum(k) from a group by k having ... 的查询树 */
  private static Reorder buildTree(Filter having) {
    Project project = new Project(EmptySource.EMPTY_SOURCE, Collections.singletonList("*"), null);
    FunctionCall sum =
        new FunctionCall(
            Sum.getInstance(),
            new FunctionParams(
                new ArrayList<>(Collections.singletonList(new BaseExpression("a.k"))),
                new ArrayList<>(),
                new HashMap<>(),
                false));
    GroupBy groupBy =
        new GroupBy(
            new OperatorSource(project),
            new ArrayList<>(Collections.singletonList(new BaseExpression("a.k"))),
            new ArrayList<>(Collections.singletonList(sum)));
    Select select = new Select(new OperatorSource(groupBy), having, null);
    return new Reorder(new OperatorSource(select), Collections.singletonList("*"));
  }

  /** 直接对Select应用规则。RuleCollection会加载所有规则，其中有的依赖元数据服务，单元测试中不可用 */
  private boolean applyRule(Reorder root) {
    IndexVisitor visitor = new IndexVisitor();
    root.accept(visitor);
    RuleCall call =
        new RBORuleCall(
            ((OperatorSource) root.getSource()).getOperator(),
            visitor.getParentMap(),
            visitor.getChildrenMap(),
            null);
    if (!rule.matches(call)) {
      return false;
    }
    rule.onMatch(call);
    return true;
  }

  private void assertNotPushedDown(Filter having) {
    Reorder root = buildTree(having);
    String expected = TreePrinter.getTreeInfo(root);

    assertFalse(applyRule(root), having.toString());
    assertEquals(expected, TreePrinter.getTreeInfo(root));
  }
}
