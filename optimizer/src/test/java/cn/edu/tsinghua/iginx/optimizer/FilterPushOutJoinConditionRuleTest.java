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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.operator.AbstractJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.InnerJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Rename;
import cn.edu.tsinghua.iginx.engine.shared.operator.Select;
import cn.edu.tsinghua.iginx.engine.shared.operator.Union;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.visitor.IndexVisitor;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import cn.edu.tsinghua.iginx.logical.optimizer.core.RuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.rbo.RBORuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.FilterPushOutJoinConditionRule;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Join条件只能下推到包含对应列的一侧，子查询中已经改名的列不能再用原来的列名判断 */
public class FilterPushOutJoinConditionRuleTest {

  private final FilterPushOutJoinConditionRule rule = new FilterPushOutJoinConditionRule();

  private final Source scan = scan("a.k", "a.v");

  @Test
  public void testPushToOwnSide() {
    Source other = scan("b.k", "b.w");
    AbstractJoin join = push(join(other, "b.k", scan));
    assertSame(other, join.getSourceA());
    assertPushed(join.getSourceB(), scan);
  }

  @Test
  public void testRenamedSubQueryOfSameTable() {
    // (select k as c1, v as c2 from a) as t join a on t.c1 = a.k and a.v > 1
    Source subQuery = rename(rename(scan("a.k", "a.v"), "a.k", "c1", "a.v", "c2"), "*", "t.*");
    AbstractJoin join = push(join(subQuery, "t.c1", scan));
    assertSame(subQuery, join.getSourceA());
    assertPushed(join.getSourceB(), scan);
  }

  @Test
  public void testTableAlias() {
    // a as t join a on t.k = a.k and a.v > 1
    Source alias = rename(scan("a.k", "a.v"), "a.*", "t.*");
    AbstractJoin join = push(join(alias, "t.k", scan));
    assertSame(alias, join.getSourceA());
    assertPushed(join.getSourceB(), scan);
  }

  @Test
  public void testSetOperatorSubQuery() {
    // 右侧的列名在Union之后不可见
    Source subQuery = union(scan("b.k", "b.w"), scan("a.k", "a.v"));
    AbstractJoin join = push(join(subQuery, "b.k", scan));
    assertSame(subQuery, join.getSourceA());
    assertPushed(join.getSourceB(), scan);
  }

  @Test
  public void testRenamedSubQueryUnderAnotherJoin() {
    Source subQuery = rename(scan("a.k", "a.v"), "a.k", "t.c1", "a.v", "t.c2");
    Source inner =
        new OperatorSource(
            innerJoin(scan("b.k"), subQuery, new PathFilter("b.k", Op.E, "t.c1"), "b", "t"));
    AbstractJoin join = push(join(inner, "b.k", scan));
    assertSame(inner, join.getSourceA());
    assertPushed(join.getSourceB(), scan);
  }

  @Test
  public void testColumnsNotRenamedAreStillPushed() {
    // 只改名了a.k，a.v仍然可以下推
    Source partial = rename(scan, "a.k", "c1");
    AbstractJoin join = push(join(scan("b.k"), "b.k", partial));
    assertPushed(join.getSourceB(), partial);

    Source ignored =
        new OperatorSource(
            new Rename(
                scan, aliasList("a.*", "t.*"), new ArrayList<>(Collections.singletonList("a.v"))));
    join = push(join(scan("b.k"), "b.k", ignored));
    assertPushed(join.getSourceB(), ignored);
  }

  @Test
  public void testNothingToPush() {
    Source left = rename(scan("a.k", "a.v"), "a.*", "t.*");
    Source right = rename(scan("a.k", "a.v"), "a.*", "u.*");
    assertFalse(rule.matches(call(join(left, "t.k", right))));
  }

  /** 连接条件为leftKey = a.k and a.v > 1 */
  private static InnerJoin join(Source left, String leftKey, Source right) {
    Filter filter =
        new AndFilter(
            Arrays.asList(
                new PathFilter(leftKey, Op.E, "a.k"), new ValueFilter("a.v", Op.G, new Value(1L))));
    return innerJoin(left, right, filter, "l", "r");
  }

  private static InnerJoin innerJoin(
      Source left, Source right, Filter filter, String prefixA, String prefixB) {
    return new InnerJoin(left, right, prefixA, prefixB, filter, new ArrayList<>());
  }

  private AbstractJoin push(AbstractJoin join) {
    RuleCall call = call(join);
    assertTrue(rule.matches(call));
    rule.onMatch(call);
    return (AbstractJoin) child(((Project) root(call)).getSource());
  }

  private static Operator root(RuleCall call) {
    return call.getParentIndexMap().get(call.getMatchedRoot());
  }

  private static RuleCall call(AbstractJoin join) {
    Project root = new Project(new OperatorSource(join), Collections.singletonList("*"), null);
    IndexVisitor visitor = new IndexVisitor();
    root.accept(visitor);
    return new RBORuleCall(join, visitor.getParentMap(), visitor.getChildrenMap(), null);
  }

  private static void assertPushed(Source actual, Source source) {
    Select select = (Select) child(actual);
    assertEquals("(a.v > 1)", select.getFilter().toString());
    assertSame(source, select.getSource());
  }

  private static Operator child(Source source) {
    return ((OperatorSource) source).getOperator();
  }

  private static Source union(Source left, Source right) {
    return new OperatorSource(
        new Union(left, right, Arrays.asList("b.k", "b.w"), Arrays.asList("a.k", "a.v"), false));
  }

  private static Source rename(Source source, String... aliases) {
    return new OperatorSource(new Rename(source, aliasList(aliases)));
  }

  private static List<Pair<String, String>> aliasList(String... aliases) {
    List<Pair<String, String>> aliasList = new ArrayList<>();
    for (int i = 0; i < aliases.length; i += 2) {
      aliasList.add(new Pair<>(aliases[i], aliases[i + 1]));
    }
    return aliasList;
  }

  private static Source scan(String... columns) {
    FragmentMeta fragment = new FragmentMeta(null, null, 0, Long.MAX_VALUE);
    return new OperatorSource(
        new Project(new FragmentSource(fragment), Arrays.asList(columns), null));
  }
}
