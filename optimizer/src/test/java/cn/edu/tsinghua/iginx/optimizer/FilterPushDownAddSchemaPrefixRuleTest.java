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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.ExprUtils;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.BinaryExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.CaseWhenExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.ConstantExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.operator.AddSchemaPrefix;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Reorder;
import cn.edu.tsinghua.iginx.engine.shared.operator.Select;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ExprFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.InFilter;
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
import cn.edu.tsinghua.iginx.logical.optimizer.rules.FilterPushDownAddSchemaPrefixRule;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import org.junit.jupiter.api.Test;

public class FilterPushDownAddSchemaPrefixRuleTest {

  private static final String PREFIX = "p";

  private final FilterPushDownAddSchemaPrefixRule rule = new FilterPushDownAddSchemaPrefixRule();

  @Test
  public void testComparisonInCaseWhen() {
    CaseWhenExpression caseWhen =
        pushDown(
            caseWhen(
                new BaseExpression("p.a.x"),
                new BaseExpression("p.a.y"),
                new ValueFilter("p.a.v", Op.G, new Value(9L)),
                new PathFilter("p.a.v", Op.L, "p.a.k"),
                in("p.a.v", 1L)));

    assertEquals("a.v > 9", caseWhen.getConditions().get(0).toString());
    assertEquals("a.v < a.k", caseWhen.getConditions().get(1).toString());
    assertEquals(in("a.v", 1L).toString(), caseWhen.getConditions().get(2).toString());
    for (Expression result : caseWhen.getResults()) {
      assertEquals("a.x", result.getColumnName());
    }
    assertEquals("a.y", caseWhen.getResultElse().getColumnName());
  }

  @Test
  public void testNestedConditionInCaseWhen() {
    CaseWhenExpression caseWhen =
        pushDown(
            caseWhen(
                new ConstantExpression(1L),
                new ConstantExpression(0L),
                new AndFilter(
                    Arrays.asList(
                        new ValueFilter("p.a.v", Op.G, new Value(9L)),
                        new OrFilter(
                            Arrays.asList(
                                new PathFilter("p.a.v", Op.L, "p.a.k"),
                                new NotFilter(new ValueFilter("p.a.x", Op.E, new Value(1L))))),
                        greaterThan("p.a.v", "p.a.k", 9L)))));

    assertEquals(
        new AndFilter(
                Arrays.asList(
                    new ValueFilter("a.v", Op.G, new Value(9L)),
                    new OrFilter(
                        Arrays.asList(
                            new PathFilter("a.v", Op.L, "a.k"),
                            new NotFilter(new ValueFilter("a.x", Op.E, new Value(1L))))),
                    greaterThan("a.v", "a.k", 9L)))
            .toString(),
        caseWhen.getConditions().get(0).toString());
  }

  @Test
  public void testCaseWhenWithoutElse() {
    CaseWhenExpression caseWhen =
        pushDown(
            caseWhen(
                new BaseExpression("p.a.x"),
                null,
                new ValueFilter("p.a.v", Op.G, new Value(9L)),
                greaterThan("p.a.v", "p.a.k", 9L)));

    assertEquals("a.v > 9", caseWhen.getConditions().get(0).toString());
    assertEquals("a.v > a.k × 9", caseWhen.getConditions().get(1).toString());
    assertEquals("a.x", caseWhen.getResults().get(0).getColumnName());
    assertNull(caseWhen.getResultElse());
  }

  @Test
  public void testCaseWhenNestedInCondition() {
    CaseWhenExpression inner =
        caseWhen(new ConstantExpression(1L), null, new ValueFilter("p.a.v", Op.G, new Value(9L)));
    CaseWhenExpression caseWhen =
        pushDown(
            caseWhen(
                new ConstantExpression(1L),
                new ConstantExpression(0L),
                new AndFilter(
                    Arrays.asList(
                        new ExprFilter(inner, Op.E, new ConstantExpression(1L)),
                        new ValueFilter("p.a.k", Op.E, new Value(1L))))));

    AndFilter condition = (AndFilter) caseWhen.getConditions().get(0);
    inner = (CaseWhenExpression) ((ExprFilter) condition.getChildren().get(0)).getExpressionA();
    assertEquals("a.v > 9", inner.getConditions().get(0).toString());
    assertEquals("a.k == 1", condition.getChildren().get(1).toString());
  }

  @Test
  public void testPrefixRemovedOnlyOnce() {
    // 去掉前缀后的列名仍以同样的名字开头，不能再去一次
    CaseWhenExpression caseWhen =
        pushDown(
            caseWhen(
                new BaseExpression("p.p.x"),
                new BaseExpression("p.p.y"),
                new ValueFilter("p.p.v", Op.G, new Value(9L)),
                greaterThan("p.p.v", "p.p.k", 9L),
                new AndFilter(
                    Arrays.asList(
                        new ValueFilter("p.p.v", Op.G, new Value(9L)),
                        greaterThan("p.p.v", "p.p.k", 9L)))));

    assertEquals("p.v > 9", caseWhen.getConditions().get(0).toString());
    assertEquals("p.v > p.k × 9", caseWhen.getConditions().get(1).toString());
    assertEquals("(p.v > 9 && p.v > p.k × 9)", caseWhen.getConditions().get(2).toString());
    assertEquals("p.x", caseWhen.getResults().get(0).getColumnName());
    assertEquals("p.y", caseWhen.getResultElse().getColumnName());
  }

  /** 所有条件使用相同的结果 */
  private static CaseWhenExpression caseWhen(
      Expression result, Expression resultElse, Filter... conditions) {
    List<Expression> results = new ArrayList<>();
    for (int i = 0; i < conditions.length; i++) {
      results.add(ExprUtils.copy(result));
    }
    return new CaseWhenExpression(
        new ArrayList<>(Arrays.asList(conditions)), results, resultElse, "case");
  }

  private static Filter in(String path, long value) {
    return new InFilter(
        path, InFilter.InOp.IN_OR, new HashSet<>(Collections.singletonList(new Value(value))));
  }

  /** path > factor * times */
  private static Filter greaterThan(String path, String factor, long times) {
    return new ExprFilter(
        new BaseExpression(path),
        Op.G,
        new BinaryExpression(
            new BaseExpression(factor),
            new ConstantExpression(times),
            cn.edu.tsinghua.iginx.engine.shared.expr.Operator.STAR));
  }

  /**
   * 将条件 caseWhen == 1 下推到AddSchemaPrefix下方，返回下推后的CASE WHEN表达式
   *
   * <p>直接对Select应用规则。RuleCollection会加载所有规则，其中有的依赖元数据服务，单元测试中不可用
   */
  private CaseWhenExpression pushDown(CaseWhenExpression caseWhen) {
    Project project = new Project(EmptySource.EMPTY_SOURCE, Collections.singletonList("*"), null);
    AddSchemaPrefix addSchemaPrefix = new AddSchemaPrefix(new OperatorSource(project), PREFIX);
    Filter filter = new ExprFilter(caseWhen, Op.E, new ConstantExpression(1L));
    Reorder root =
        new Reorder(
            new OperatorSource(new Select(new OperatorSource(addSchemaPrefix), filter, null)),
            Collections.singletonList("*"));

    IndexVisitor visitor = new IndexVisitor();
    root.accept(visitor);
    Operator select = ((OperatorSource) root.getSource()).getOperator();
    RuleCall call = new RBORuleCall(select, visitor.getParentMap(), visitor.getChildrenMap(), null);
    assertTrue(rule.matches(call));
    rule.onMatch(call);

    assertEquals(
        "[Reorder] Order: *\n"
            + "  [AddSchemaPrefix] SchemaPrefix: p\n"
            + "    [Select] Filter: case == 1\n"
            + "      [Project] Patterns: *\n",
        TreePrinter.getTreeInfo(root));
    Operator prefix = ((OperatorSource) root.getSource()).getOperator();
    Select pushed =
        (Select) ((OperatorSource) ((AddSchemaPrefix) prefix).getSource()).getOperator();
    return (CaseWhenExpression) ((ExprFilter) pushed.getFilter()).getExpressionA();
  }
}
