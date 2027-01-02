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
import cn.edu.tsinghua.iginx.engine.shared.expr.CaseWhenExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.ConstantExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionCall;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionParams;
import cn.edu.tsinghua.iginx.engine.shared.function.system.ArithmeticExpr;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Sum;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Reorder;
import cn.edu.tsinghua.iginx.engine.shared.operator.RowTransform;
import cn.edu.tsinghua.iginx.engine.shared.operator.Select;
import cn.edu.tsinghua.iginx.engine.shared.operator.SetTransform;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ExprFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.InFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.NotFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.OrFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.visitor.IndexVisitor;
import cn.edu.tsinghua.iginx.engine.shared.source.EmptySource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.logical.optimizer.core.RuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.rbo.RBORuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.FilterPushDownTransformRule;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import org.junit.jupiter.api.Test;

public class FilterPushDownTransformRuleTest {

  private static final String SUM = "sum(t.v)";

  private static final String PLUS = "t.k + 1";

  private static final Expression ZERO = new ConstantExpression(0L);

  private final FilterPushDownTransformRule rule = new FilterPushDownTransformRule();

  @Test
  public void testComparisonInCaseWhen() {
    assertNotPushedDown(caseWhen(ZERO, sumGreaterThan(9L)));
    assertNotPushedDown(caseWhen(ZERO, new PathFilter("t.k", Op.L, SUM)));
    assertNotPushedDown(
        caseWhen(
            ZERO,
            new InFilter(
                SUM,
                InFilter.InOp.IN_OR,
                new HashSet<>(Collections.singletonList(new Value(73L))))));
    // 只有后面的条件用到函数
    assertNotPushedDown(caseWhen(ZERO, new KeyFilter(Op.L, 4L), sumGreaterThan(9L)));
  }

  @Test
  public void testNestedConditionInCaseWhen() {
    assertNotPushedDown(
        caseWhen(
            ZERO,
            new AndFilter(
                Arrays.asList(
                    new KeyFilter(Op.L, 4L),
                    new OrFilter(
                        Arrays.asList(
                            new KeyFilter(Op.G, 1L), new NotFilter(sumGreaterThan(9L))))))));
    // 条件中还有CASE WHEN
    assertNotPushedDown(caseWhen(ZERO, caseWhen(ZERO, sumGreaterThan(9L))));
  }

  @Test
  public void testCaseWhenWithoutElse() {
    assertNotPushedDown(caseWhen(null, sumGreaterThan(9L)));
  }

  @Test
  public void testCaseWhenWithoutFunctionPushedDown() {
    Reorder root = buildTree(caseWhen(null, new KeyFilter(Op.L, 4L)), false);

    assertTrue(applyRule(root));
    assertEquals(
        "[Reorder] Order: *\n"
            + "  [SetTransform] FuncList(Name, FuncType): (sum, System), MappingType: SetMapping, isDistinct: false\n"
            + "    [Select] Filter: (case == 1)\n"
            + "      [Project] Patterns: *\n",
        TreePrinter.getTreeInfo(root));
  }

  @Test
  public void testRemainingFilterKept() {
    KeyFilter keyFilter = new KeyFilter(Op.L, 4L);
    ValueFilter valueFilter = new ValueFilter(PLUS, Op.G, new Value(2L));

    assertPartlyPushedDown("t.k + 1 > 2", valueFilter, keyFilter);
    assertPartlyPushedDown("case == 1", caseWhen(ZERO, valueFilter), keyFilter);
  }

  private static Filter sumGreaterThan(long value) {
    return new ValueFilter(SUM, Op.G, new Value(value));
  }

  /** CASE WHEN ... THEN 1 [ELSE resultElse] END == 1 */
  private static Filter caseWhen(Expression resultElse, Filter... conditions) {
    List<Expression> results = new ArrayList<>();
    for (int i = 0; i < conditions.length; i++) {
      results.add(new ConstantExpression(1L));
    }
    return new ExprFilter(
        new CaseWhenExpression(
            new ArrayList<>(Arrays.asList(conditions)), results, resultElse, "case"),
        Op.E,
        new ConstantExpression(1L));
  }

  private static Reorder buildTree(Filter filter, boolean isRowTransform) {
    OperatorSource source =
        new OperatorSource(
            new Project(EmptySource.EMPTY_SOURCE, Collections.singletonList("*"), null));
    Operator transform;
    if (isRowTransform) {
      Expression plus =
          new BinaryExpression(
              new BaseExpression("t.k"),
              new ConstantExpression(1L),
              cn.edu.tsinghua.iginx.engine.shared.expr.Operator.PLUS);
      assertEquals(PLUS, plus.getColumnName());
      transform =
          new RowTransform(
              source,
              Collections.singletonList(
                  new FunctionCall(ArithmeticExpr.getInstance(), new FunctionParams(plus))));
    } else {
      transform =
          new SetTransform(
              source,
              Collections.singletonList(
                  new FunctionCall(
                      Sum.getInstance(), new FunctionParams(new BaseExpression("t.v")))));
    }
    return new Reorder(
        new OperatorSource(new Select(new OperatorSource(transform), filter, null)),
        Collections.singletonList("*"));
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

  private void assertNotPushedDown(Filter filter) {
    Reorder root = buildTree(filter, false);
    String expected = TreePrinter.getTreeInfo(root);

    assertFalse(applyRule(root));
    assertEquals(expected, TreePrinter.getTreeInfo(root));
  }

  /** 用到函数的条件留在上方，其他条件下推 */
  private void assertPartlyPushedDown(String expectedRemain, Filter remain, Filter pushDown) {
    Reorder root = buildTree(new AndFilter(Arrays.asList(remain, pushDown)), true);

    assertTrue(applyRule(root));
    assertEquals(
        "[Reorder] Order: *\n"
            + ("  [Select] Filter: (" + expectedRemain + ")\n")
            + "    [RowTransform] FuncList(Name, FuncType): (arithmetic_expr, System), MappingType: RowMapping\n"
            + ("      [Select] Filter: (" + pushDown + ")\n")
            + "        [Project] Patterns: *\n",
        TreePrinter.getTreeInfo(root));
    // 留下的条件都用到函数，不会再次匹配
    assertFalse(applyRule(root));
  }
}
