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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.CaseWhenExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.ConstantExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.expr.MultipleExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Select;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.BoolFilter;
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
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.logical.optimizer.rbo.RBORuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.ConstantPropagationRule;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import org.junit.Test;

public class ConstantPropagationRuleTest {

  private static final Filter FALSE = new BoolFilter(false);

  @Test
  public void testValueInsideNot() {
    // v = 6 and not (v < 2)
    assertEquals(v(Op.E, 6), propagate(and(v(Op.E, 6), not(v(Op.L, 2)))));
    // v = 6 and not (v > 2)
    assertEquals(FALSE, propagate(and(v(Op.E, 6), not(v(Op.G, 2)))));
    // v = 6 and not (not (v > 2))
    assertEquals(v(Op.E, 6), propagate(and(v(Op.E, 6), not(not(v(Op.G, 2))))));
    // v = 6 and not (v > 2 and k < 9)
    assertEquals(
        and(v(Op.E, 6), k(Op.GE, 9)), propagate(and(v(Op.E, 6), not(and(v(Op.G, 2), k(Op.L, 9))))));
    // v = 6 and not (v < 2 or k < 9)
    assertEquals(
        and(v(Op.E, 6), k(Op.GE, 9)), propagate(and(v(Op.E, 6), not(or(v(Op.L, 2), k(Op.L, 9))))));
  }

  @Test
  public void testOtherFiltersInsideNot() {
    // key = 2 and not (key > 5)
    assertEquals(
        new KeyFilter(Op.E, 2),
        propagate(and(new KeyFilter(Op.E, 2), not(new KeyFilter(Op.G, 5)))));
    // v = 6 and not (v in (1, 2))
    assertEquals(v(Op.E, 6), propagate(and(v(Op.E, 6), not(in(1, 2)))));
    // v = 6 and not (v in (6, 2))
    assertEquals(FALSE, propagate(and(v(Op.E, 6), not(in(6, 2)))));
    // v = 6 and not (k < v)
    assertEquals(
        and(v(Op.E, 6), k(Op.GE, 6)),
        propagate(and(v(Op.E, 6), not(new PathFilter("k", Op.L, "v")))));
  }

  @Test
  public void testConstantInsideNot() {
    // k > 1 and not (v = 1 and v in (1, 6) and k < 9)，NOT内不能留下布尔常量，
    // 否则去掉NOT后得到False or v != 1 or k >= 9，FilterPushOutJoinConditionRule会无限下推
    Filter filter = and(k(Op.G, 1), not(and(v(Op.E, 1), in(1, 6), k(Op.L, 9))));
    assertEquals(and(k(Op.G, 1), not(and(v(Op.E, 1), k(Op.L, 9)))), propagate(filter));
    // k > 1 and not (v = 1 and v in (6, 7))，NOT内为False，整个NOT为True
    filter = and(k(Op.G, 1), not(and(v(Op.E, 1), in(6, 7))));
    assertEquals(k(Op.G, 1), propagate(filter));
    // k > 1 and not (k < 0 or not (v = 1 and v in (6, 7)))，嵌套的NOT
    filter = and(k(Op.G, 1), not(or(k(Op.L, 0), not(and(v(Op.E, 1), in(6, 7))))));
    assertEquals(new BoolFilter(false), propagate(filter));
  }

  @Test
  public void testExpressions() {
    // v = 4 and 2 + v < k，2 + v是常量折叠后的表达式
    Expression sum =
        new MultipleExpression(
            new ArrayList<>(Arrays.asList(new ConstantExpression(2L), new BaseExpression("v"))),
            new ArrayList<>(Arrays.asList(Operator.PLUS, Operator.PLUS)));
    Filter filter = and(v(Op.E, 4), new ExprFilter(sum, Op.L, new BaseExpression("k")));
    assertEquals("(v == 4 && 2 + 4 < k)", propagate(filter).toString());

    // v = 4 and case when v = 4 then 1 end < k，CASE WHEN中的v不能替换，规则不能一直匹配
    Expression caseWhen =
        new CaseWhenExpression(
            new ArrayList<>(Arrays.asList(v(Op.E, 4))),
            new ArrayList<>(Arrays.asList(new BaseExpression("v"))),
            null,
            "c");
    filter = and(v(Op.E, 4), new ExprFilter(caseWhen, Op.L, new BaseExpression("k")));
    String expected = filter.toString();
    assertEquals(expected, propagate(filter).toString());
  }

  @Test
  public void testIncomparableValueInsideNot() {
    // v = 6 and not (v = 'a')，不同类型的值无法比较，结果为空，与不经过常量传播时一致
    Filter filter = and(v(Op.E, 6), not(new ValueFilter("v", Op.E, new Value("a"))));
    assertEquals(FALSE, propagate(filter));
  }

  @Test
  public void testConstantsInsideAndOutsideNot() {
    // k = 2 and not (v = 6 and (v < 7 or k > 3))，两个常量的父节点一个在Not内，一个在Not外
    Filter filter = and(k(Op.E, 2), not(and(v(Op.E, 6), or(v(Op.L, 7), k(Op.G, 3)))));
    assertEquals(and(k(Op.E, 2), or(v(Op.NE, 6), v(Op.GE, 7))), propagate(filter));
  }

  @Test
  public void testSamePathOnBothSides() {
    assertEquals(FALSE, propagate(and(v(Op.E, 6), new PathFilter("v", Op.NE, "v"))));
    assertEquals(v(Op.E, 6), propagate(and(v(Op.E, 6), new PathFilter("v", Op.E, "v"))));
    assertEquals(v(Op.E, 6), propagate(and(v(Op.E, 6), new PathFilter("v", Op.GE, "v"))));
    assertEquals(FALSE, propagate(and(v(Op.E, 6), new PathFilter("v", Op.L, "v"))));
  }

  @Test
  public void testConstantsDoNotReplaceEachOther() {
    // v = 6 and v = 6.0，不能互相替换成恒真
    Filter filter = and(v(Op.E, 6), new ValueFilter("v", Op.E, new Value(6.0)));
    assertEquals(v(Op.E, 6), propagate(filter));
    assertEquals(
        new KeyFilter(Op.E, 2), propagate(and(new KeyFilter(Op.E, 2), new KeyFilter(Op.E, 2))));
    assertEquals(FALSE, propagate(and(v(Op.E, 6), v(Op.E, 7))));
  }

  /** 反复应用规则，直到不再匹配 */
  private static Filter propagate(Filter filter) {
    FragmentMeta fragment = new FragmentMeta(null, null, 0, Long.MAX_VALUE);
    Project project = new Project(new FragmentSource(fragment), Arrays.asList("k", "v"), null);
    Select select = new Select(new OperatorSource(project), filter, null);
    ConstantPropagationRule rule = new ConstantPropagationRule();
    int count = 0;
    while (true) {
      IndexVisitor visitor = new IndexVisitor();
      select.accept(visitor);
      RBORuleCall call =
          new RBORuleCall(select, visitor.getParentMap(), visitor.getChildrenMap(), null);
      if (!rule.matches(call)) {
        return select.getFilter();
      }
      rule.onMatch(call);
      count++;
      assertFalse("rule keeps matching: " + select.getFilter(), count > 10);
    }
  }

  private static Filter v(Op op, long value) {
    return new ValueFilter("v", op, new Value(value));
  }

  private static Filter k(Op op, long value) {
    return new ValueFilter("k", op, new Value(value));
  }

  private static Filter in(long... values) {
    HashSet<Value> set = new HashSet<>();
    Arrays.stream(values).forEach(value -> set.add(new Value(value)));
    return new InFilter("v", InFilter.InOp.IN_OR, set);
  }

  private static Filter not(Filter child) {
    return new NotFilter(child);
  }

  private static Filter and(Filter... children) {
    return new AndFilter(new ArrayList<>(Arrays.asList(children)));
  }

  private static Filter or(Filter... children) {
    return new OrFilter(new ArrayList<>(Arrays.asList(children)));
  }
}
