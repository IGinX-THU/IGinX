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
import static org.junit.Assert.assertTrue;

import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.operator.AbstractJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.MarkJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Reorder;
import cn.edu.tsinghua.iginx.engine.shared.operator.Select;
import cn.edu.tsinghua.iginx.engine.shared.operator.SingleJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.BoolFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.JoinAlgType;
import cn.edu.tsinghua.iginx.engine.shared.operator.visitor.IndexVisitor;
import cn.edu.tsinghua.iginx.engine.shared.source.EmptySource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import cn.edu.tsinghua.iginx.logical.optimizer.core.RuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.rbo.RBORuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.FilterPushDownPathUnionJoinRule;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.FilterPushOutJoinConditionRule;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.Test;

/** SingleJoin和MarkJoin会输出左表的所有行，只过滤右表不能代替上方的条件 */
public class FilterPushDownSubQueryJoinTest {

  private static final Filter COMPARE_WITH_SUB_QUERY = new PathFilter("ta.k", Op.L, "sum(tb.w)");

  private static final Filter ON_CORRELATED_COLUMN = new ValueFilter("ta.k", Op.G, new Value(1L));

  private final FilterPushDownPathUnionJoinRule rule = new FilterPushDownPathUnionJoinRule();

  @Test
  public void testConditionOnSubQueryResultIsKept() {
    // 子查询的结果为NULL时，由上方的条件过滤
    assertNotPushedDown(singleJoin(project("ta.k", "ta.v")), COMPARE_WITH_SUB_QUERY);
    assertNotPushedDown(
        singleJoin(project("ta.k", "ta.v")), new ValueFilter("sum(tb.w)", Op.G, new Value(1L)));
  }

  @Test
  public void testConditionOnCorrelatedColumn() {
    for (boolean mark : Arrays.asList(false, true)) {
      // 左右两侧都能过滤
      Source left = project("ta.k", "ta.v");
      assertPushedDown(mark ? markJoin(left) : singleJoin(left), ON_CORRELATED_COLUMN, 0, 1, 1);
      // 左侧的列名无法识别，右侧仍能过滤，但是要保留上方的条件
      left = project("a.k", "a.v");
      assertPushedDown(mark ? markJoin(left) : singleJoin(left), ON_CORRELATED_COLUMN, 1, 0, 1);
    }
  }

  @Test
  public void testConditionOnOtherColumnsIsPushedToLeftOnly() {
    for (boolean mark : Arrays.asList(false, true)) {
      Source left = project("ta.k", "ta.v");
      assertPushedDown(
          mark ? markJoin(left) : singleJoin(left),
          new ValueFilter("ta.v", Op.G, new Value(1L)),
          0,
          1,
          0);
      // 子查询中的表有自己的key
      assertPushedDown(mark ? markJoin(left) : singleJoin(left), new KeyFilter(Op.G, 2), 0, 1, 0);
    }
  }

  @Test
  public void testUncorrelatedColumnWithTheSameNameIsNotFiltered() {
    // 对应 select v from ta where v < 15 and v > some (select v from ta)
    AbstractJoin join =
        new MarkJoin(
            project("ta.v"),
            project("ta.v"),
            new PathFilter("ta.v", Op.G, "ta.v"),
            "&mark",
            false,
            JoinAlgType.NestedLoopJoin);
    assertPushedDown(join, new ValueFilter("ta.v", Op.L, new Value(15L)), 0, 1, 0);
  }

  @Test
  public void testConditionOfAntiJoinIsNotPushedOut() {
    // 对应 where v [not] in (select w from tb where tb.k = ta.k)，右侧带有关联变量ta.k、ta.v
    Filter compare = new PathFilter("ta.v", Op.E, "tb.w");
    FilterPushOutJoinConditionRule pushOut = new FilterPushOutJoinConditionRule();
    for (boolean anti : Arrays.asList(false, true)) {
      MarkJoin join =
          new MarkJoin(
              project("ta.k", "ta.v"),
              project("ta.k", "ta.v", "tb.w"),
              compare,
              "&mark",
              anti,
              JoinAlgType.HashJoin);
      join.setExtraJoinPrefix(Arrays.asList("ta.k", "ta.v"));
      Reorder root = new Reorder(new OperatorSource(join), Collections.singletonList("*"));
      IndexVisitor visitor = new IndexVisitor();
      root.accept(visitor);
      RuleCall call = new RBORuleCall(join, visitor.getParentMap(), visitor.getChildrenMap(), null);
      // IN只需要找到相等的行，可以先过滤右侧。NOT IN在ta.v为NULL且子查询有结果时结果未知，过滤之后无法区分子查询有没有结果
      assertEquals(!anti, pushOut.matches(call));
      if (anti) {
        assertEquals(compare, join.getFilter());
        assertFalse(((OperatorSource) join.getSourceB()).getOperator() instanceof Select);
      }
    }
  }

  private static Source project(String... patterns) {
    return new OperatorSource(new Project(EmptySource.EMPTY_SOURCE, Arrays.asList(patterns), null));
  }

  private static AbstractJoin singleJoin(Source left) {
    SingleJoin join =
        new SingleJoin(
            left, project("ta.k", "sum(tb.w)"), new BoolFilter(true), JoinAlgType.HashJoin);
    join.setExtraJoinPrefix(Collections.singletonList("ta.k"));
    return join;
  }

  private static AbstractJoin markJoin(Source left) {
    MarkJoin join =
        new MarkJoin(
            left,
            project("ta.k", "tb.w"),
            new BoolFilter(true),
            "&mark",
            true,
            JoinAlgType.HashJoin);
    join.setExtraJoinPrefix(Collections.singletonList("ta.k"));
    return join;
  }

  private static Reorder buildTree(AbstractJoin join, Filter filter) {
    Select select = new Select(new OperatorSource((Operator) join), filter, null);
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

  private void assertNotPushedDown(AbstractJoin join, Filter filter) {
    Reorder root = buildTree(join, filter);
    String expected = TreePrinter.getTreeInfo(root);
    assertFalse(applyRule(root));
    assertEquals(expected, TreePrinter.getTreeInfo(root));
  }

  /** remain、left、right分别表示条件在连接上方、左侧、右侧的个数 */
  private void assertPushedDown(AbstractJoin join, Filter filter, int remain, int left, int right) {
    Reorder root = buildTree(join, filter);
    assertTrue(applyRule(root));

    Operator operator = ((OperatorSource) root.getSource()).getOperator();
    List<Integer> actual = Arrays.asList(0, 0, 0);
    if (operator instanceof Select) {
      actual.set(0, 1);
      operator = ((OperatorSource) ((Select) operator).getSource()).getOperator();
    }
    AbstractJoin result = (AbstractJoin) operator;
    if (((OperatorSource) result.getSourceA()).getOperator() instanceof Select) {
      actual.set(1, 1);
    }
    if (((OperatorSource) result.getSourceB()).getOperator() instanceof Select) {
      actual.set(2, 1);
    }
    assertEquals(filter.toString(), Arrays.asList(remain, left, right), actual);
  }
}
