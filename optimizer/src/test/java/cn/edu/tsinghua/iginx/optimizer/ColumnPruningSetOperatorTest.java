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

import cn.edu.tsinghua.iginx.engine.shared.operator.Distinct;
import cn.edu.tsinghua.iginx.engine.shared.operator.Except;
import cn.edu.tsinghua.iginx.engine.shared.operator.Intersect;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Union;
import cn.edu.tsinghua.iginx.engine.shared.operator.visitor.IndexVisitor;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.logical.optimizer.rbo.RBORuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.ColumnPruningRule;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

/** SetOperator按位置对应左右两侧的列，裁剪后两侧保留的列必须仍然对应，并且不能改变去重和匹配的结果 */
public class ColumnPruningSetOperatorTest {

  private final Project scanA = scan("a.k", "a.v", "a.x");

  private final Project scanB = scan("b.k", "b.w", "b.y");

  @Test
  public void testUnionAllKeepsMatchingColumns() {
    // select v from (select k, v, x from a union all select k, w, y from b)
    Union union = unionAll(columns("a.k", "a.v", "a.x"), columns("b.k", "b.w", "b.y"));
    prune(union, "a.v");
    assertOrders(union, columns("a.v"), columns("b.w"));
    assertScans(columns("a.v"), columns("b.w"));
  }

  @Test
  public void testUnionAllKeepsSeveralColumns() {
    Union union = unionAll(columns("a.k", "a.v", "a.x"), columns("b.y", "b.k", "b.w"));
    prune(union, "a.x", "a.k");
    assertOrders(union, columns("a.k", "a.x"), columns("b.y", "b.w"));
    assertScans(columns("a.k", "a.x"), columns("b.w", "b.y"));
  }

  @Test
  public void testUnionAllWithRepeatedColumn() {
    // select v from (select k, v from a union all select w, w from b)
    Union union = unionAll(columns("a.k", "a.v"), columns("b.w", "b.w"));
    prune(union, "a.v");
    assertOrders(union, columns("a.v"), columns("b.w"));
    assertScans(columns("a.v"), columns("b.w"));
  }

  @Test
  public void testNestedUnionAll() {
    Project scanC = scan("c.k", "c.z");
    Union inner = unionAll(columns("a.k", "a.v"), columns("b.k", "b.w"));
    Union outer =
        new Union(
            new OperatorSource(inner),
            new OperatorSource(scanC),
            columns("a.k", "a.v"),
            columns("c.k", "c.z"),
            false);
    prune(outer, "a.v");
    assertOrders(outer, columns("a.v"), columns("c.z"));
    assertOrders(inner, columns("a.v"), columns("b.w"));
    assertEquals(columns("c.z"), scanC.getPatterns());
    assertScans(columns("a.v"), columns("b.w"));
  }

  @Test
  public void testUnionAllInsideDistinctUnionIsNotPruned() {
    Project scanC = scan("c.k", "c.z");
    Union inner = unionAll(columns("a.k", "a.v"), columns("b.k", "b.w"));
    Union outer =
        new Union(
            new OperatorSource(inner),
            new OperatorSource(scanC),
            columns("a.k", "a.v"),
            columns("c.k", "c.z"),
            true);
    prune(outer, "a.v");
    assertOrders(outer, columns("a.k", "a.v"), columns("c.k", "c.z"));
    assertOrders(inner, columns("a.k", "a.v"), columns("b.k", "b.w"));
    assertEquals(columns("c.k", "c.z"), scanC.getPatterns());
  }

  @Test
  public void testDistinctUnionIsNotPruned() {
    // 去重比较的是(k, v)，只保留v会多去掉行
    Union union =
        new Union(sourceA(), sourceB(), columns("a.k", "a.v"), columns("b.k", "b.w"), true);
    prune(union, "a.v");
    assertOrders(union, columns("a.k", "a.v"), columns("b.k", "b.w"));
    // SetOperator用不到的列仍然不读取
    assertScans(columns("a.k", "a.v"), columns("b.k", "b.w"));
  }

  @Test
  public void testColumnsOfDistinctAreNotPruned() {
    // select v from (select distinct k, v from a)，去重比较的是(k, v)
    prune(new Distinct(sourceA(), columns("a.k", "a.v")), "a.v");
    assertEquals(columns("a.k", "a.v"), scanA.getPatterns());
  }

  @Test
  public void testUnionAllOfDistinctKeepsColumnsOfDistinct() {
    // select v from (select distinct k, v from a union all select distinct k, w from b)
    Union union =
        new Union(
            new OperatorSource(new Distinct(sourceA(), columns("a.k", "a.v"))),
            new OperatorSource(new Distinct(sourceB(), columns("b.k", "b.w"))),
            columns("a.k", "a.v"),
            columns("b.k", "b.w"),
            false);
    prune(union, "a.v");
    assertOrders(union, columns("a.v"), columns("b.w"));
    assertScans(columns("a.k", "a.v"), columns("b.k", "b.w"));
  }

  @Test
  public void testIntersectIsNotPruned() {
    for (boolean isDistinct : new boolean[] {true, false}) {
      Intersect intersect =
          new Intersect(
              sourceA(), sourceB(), columns("a.k", "a.v"), columns("b.k", "b.w"), isDistinct);
      prune(intersect, "a.v");
      assertEquals(columns("a.k", "a.v"), intersect.getLeftOrder());
      assertEquals(columns("b.k", "b.w"), intersect.getRightOrder());
      assertScans(columns("a.k", "a.v"), columns("b.k", "b.w"));
    }
  }

  @Test
  public void testExceptIsNotPruned() {
    for (boolean isDistinct : new boolean[] {true, false}) {
      Except except =
          new Except(
              sourceA(), sourceB(), columns("a.k", "a.v"), columns("b.k", "b.w"), isDistinct);
      prune(except, "a.v");
      assertEquals(columns("a.k", "a.v"), except.getLeftOrder());
      assertEquals(columns("b.k", "b.w"), except.getRightOrder());
      assertScans(columns("a.k", "a.v"), columns("b.k", "b.w"));
    }
  }

  @Test
  public void testWildcardIsNotPruned() {
    // select v from (select * from a union all select k, w, y from b)，无法确定v是第几列
    Project wildcardScan = scan("a.*");
    Union union =
        new Union(
            new OperatorSource(wildcardScan),
            sourceB(),
            columns("a.*"),
            columns("b.k", "b.w", "b.y"),
            false);
    prune(union, "a.v");
    assertOrders(union, columns("a.*"), columns("b.k", "b.w", "b.y"));
    assertEquals(columns("a.*"), wildcardScan.getPatterns());
    assertEquals(columns("b.k", "b.w", "b.y"), scanB.getPatterns());
  }

  @Test
  public void testColumnOutsideUnionIsNotPruned() {
    // 上层需要的列不在UNION中时，不能裁剪成没有列的UNION
    Union union = unionAll(columns("a.k", "a.v"), columns("b.k", "b.w"));
    prune(union, "c.z");
    assertOrders(union, columns("a.k", "a.v"), columns("b.k", "b.w"));
  }

  private Union unionAll(List<String> leftOrder, List<String> rightOrder) {
    return new Union(sourceA(), sourceB(), leftOrder, rightOrder, false);
  }

  private OperatorSource sourceA() {
    return new OperatorSource(scanA);
  }

  private OperatorSource sourceB() {
    return new OperatorSource(scanB);
  }

  private static void assertOrders(Union union, List<String> left, List<String> right) {
    assertEquals(left, union.getLeftOrder());
    assertEquals(right, union.getRightOrder());
  }

  private void assertScans(List<String> left, List<String> right) {
    assertEquals(left, scanA.getPatterns());
    assertEquals(right, scanB.getPatterns());
  }

  private static Project scan(String... columns) {
    FragmentMeta fragment = new FragmentMeta(null, null, 0, Long.MAX_VALUE);
    return new Project(new FragmentSource(fragment), columns(columns), null);
  }

  private static List<String> columns(String... columns) {
    return new ArrayList<>(Arrays.asList(columns));
  }

  /** 上层只需要columns中的列 */
  private static void prune(Operator setOperator, String... columns) {
    Operator root = new Project(new OperatorSource(setOperator), columns(columns), null);
    IndexVisitor visitor = new IndexVisitor();
    root.accept(visitor);
    new ColumnPruningRule()
        .onMatch(new RBORuleCall(root, visitor.getParentMap(), visitor.getChildrenMap(), null));
  }
}
