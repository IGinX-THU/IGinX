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
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Rename;
import cn.edu.tsinghua.iginx.engine.shared.operator.Reorder;
import cn.edu.tsinghua.iginx.engine.shared.operator.Select;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ExprFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.visitor.IndexVisitor;
import cn.edu.tsinghua.iginx.engine.shared.source.EmptySource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.logical.optimizer.core.RuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.rbo.RBORuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.FilterPushDownRenameRule;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import org.junit.jupiter.api.Test;

public class FilterPushDownRenameRuleTest {

  private final FilterPushDownRenameRule rule = new FilterPushDownRenameRule();

  @Test
  public void testFunctionReplacedByOriginalColumn() {
    // max(distinct b.w)只是Rename给出的名字，下方的列名是max(b.w)
    Filter filter =
        new AndFilter(
            Arrays.asList(
                greaterThan(function("max", true, "b.w"), 10L),
                new ValueFilter("k", Op.E, new Value(1L))));

    assertPushedDown(
        "(max(b.w) > 10 && a.k == 1)",
        filter,
        new Pair<>("a.k", "k"),
        new Pair<>("max(b.w)", "max(distinct b.w)"));
  }

  @Test
  public void testFunctionNestedInExpression() {
    Expression sum = function("sum", false, "b.w");
    Expression nested =
        new BinaryExpression(
            new BracketExpression(
                new BinaryExpression(
                    sum,
                    new ConstantExpression(1L),
                    cn.edu.tsinghua.iginx.engine.shared.expr.Operator.PLUS)),
            new ConstantExpression(2L),
            cn.edu.tsinghua.iginx.engine.shared.expr.Operator.STAR);

    assertPushedDown(
        "(total + 1) × 2 > 10", greaterThan(nested, 10L), new Pair<>("total", "sum(b.w)"));
  }

  @Test
  public void testFunctionInCaseWhen() {
    Expression caseWhen =
        new CaseWhenExpression(
            new ArrayList<>(
                Collections.singletonList(greaterThan(function("sum", false, "b.w"), 10L))),
            new ArrayList<>(Collections.singletonList(function("sum", false, "b.w"))),
            null,
            "case");
    Reorder root =
        buildTree(
            greaterThan(caseWhen, 0L), Collections.singletonList(new Pair<>("total", "sum(b.w)")));

    assertTrue(applyRule(root));
    Rename rename = (Rename) ((OperatorSource) root.getSource()).getOperator();
    Select select = (Select) ((OperatorSource) rename.getSource()).getOperator();
    CaseWhenExpression actual =
        (CaseWhenExpression) ((ExprFilter) select.getFilter()).getExpressionA();
    assertEquals("total > 10", actual.getConditions().get(0).toString());
    assertEquals("total", actual.getResults().get(0).getColumnName());
  }

  @Test
  public void testColumnInCaseWhen() {
    // case when u.k >= 1 then u.v else 0 end > 0
    Expression caseWhen =
        new CaseWhenExpression(
            new ArrayList<>(
                Collections.singletonList(new ValueFilter("u.k", Op.GE, new Value(1L)))),
            new ArrayList<>(Collections.singletonList(new BaseExpression("u.v"))),
            new ConstantExpression(0L),
            "case");
    Reorder root =
        buildTree(greaterThan(caseWhen, 0L), Collections.singletonList(new Pair<>("a.*", "u.*")));

    assertTrue(applyRule(root));
    Rename rename = (Rename) ((OperatorSource) root.getSource()).getOperator();
    Select select = (Select) ((OperatorSource) rename.getSource()).getOperator();
    CaseWhenExpression actual =
        (CaseWhenExpression) ((ExprFilter) select.getFilter()).getExpressionA();
    assertEquals("a.k >= 1", actual.getConditions().get(0).toString());
    assertEquals("a.v", actual.getResults().get(0).getColumnName());
  }

  @Test
  public void testRowFunctionArgumentsReplaced() {
    // 行函数的结果不是下方的列，下推后根据参数重新计算
    Expression extract =
        new FuncExpression(
            "extract",
            new ArrayList<>(Collections.singletonList(new BaseExpression("t.d"))),
            new ArrayList<>(Collections.singletonList("year".getBytes())),
            new HashMap<>(),
            false);

    assertPushedDown(
        "extract(b.d, year) > 1990", greaterThan(extract, 1990L), new Pair<>("b.*", "t.*"));
  }

  @Test
  public void testFunctionNotRenamed() {
    // sum(b.w)没有被重命名，下方的列名仍然是sum(b.w)，不能改成sum(c)
    assertPushedDown(
        "sum(b.w) > 10",
        greaterThan(function("sum", false, "b.w"), 10L),
        new Pair<>("c", "b.w"),
        new Pair<>("a.k", "k"));
  }

  @Test
  public void testNotPushedDownWhenOriginalColumnUnknown() {
    Filter filter = greaterThan(function("sum", false, "b.w"), 10L);

    // 别名对应多个列
    assertNotPushedDown(filter, new Pair<>("sum(*)", "sum(b.w)"));
    // 别名中的通配符可能匹配该列
    assertNotPushedDown(filter, new Pair<>("t.*", "*"));
  }

  private static Expression function(String name, boolean isDistinct, String path) {
    return new FuncExpression(
        name,
        new ArrayList<>(Collections.singletonList(new BaseExpression(path))),
        new ArrayList<>(),
        new HashMap<>(),
        isDistinct);
  }

  private static Filter greaterThan(Expression expression, long value) {
    return new ExprFilter(expression, Op.G, new ConstantExpression(value));
  }

  private static Reorder buildTree(Filter filter, List<Pair<String, String>> aliasList) {
    Project project = new Project(EmptySource.EMPTY_SOURCE, Collections.singletonList("*"), null);
    Rename rename = new Rename(new OperatorSource(project), new ArrayList<>(aliasList));
    Select select = new Select(new OperatorSource(rename), filter, null);
    return new Reorder(new OperatorSource(select), Collections.singletonList("*"));
  }

  /** 直接对Select应用规则。RuleCollection会加载所有规则，其中有的依赖元数据服务，单元测试中不可用 */
  private boolean applyRule(Reorder root) {
    IndexVisitor visitor = new IndexVisitor();
    root.accept(visitor);
    Operator select = ((OperatorSource) root.getSource()).getOperator();
    RuleCall call = new RBORuleCall(select, visitor.getParentMap(), visitor.getChildrenMap(), null);
    if (!rule.matches(call)) {
      return false;
    }
    rule.onMatch(call);
    return true;
  }

  @SafeVarargs
  private final void assertPushedDown(
      String expectedFilter, Filter filter, Pair<String, String>... aliasList) {
    Reorder root = buildTree(filter, Arrays.asList(aliasList));
    String rename = TreePrinter.getTreeInfo(root).split("\n")[2].trim();

    assertTrue(applyRule(root));
    assertEquals(
        "[Reorder] Order: *\n"
            + ("  " + rename + "\n")
            + ("    [Select] Filter: " + expectedFilter + "\n")
            + "      [Project] Patterns: *\n",
        TreePrinter.getTreeInfo(root));
  }

  @SafeVarargs
  private final void assertNotPushedDown(Filter filter, Pair<String, String>... aliasList) {
    Reorder root = buildTree(filter, Arrays.asList(aliasList));
    String expected = TreePrinter.getTreeInfo(root);

    assertFalse(applyRule(root));
    assertEquals(expected, TreePrinter.getTreeInfo(root));
  }
}
