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
import static org.junit.jupiter.api.Assertions.assertSame;

import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.operator.CrossJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Distinct;
import cn.edu.tsinghua.iginx.engine.shared.operator.InnerJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.MarkJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Rename;
import cn.edu.tsinghua.iginx.engine.shared.operator.Select;
import cn.edu.tsinghua.iginx.engine.shared.operator.SetTransform;
import cn.edu.tsinghua.iginx.engine.shared.operator.SingleJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.BoolFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.NotFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.BaseTagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.JoinAlgType;
import cn.edu.tsinghua.iginx.engine.shared.operator.visitor.IndexVisitor;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.logical.optimizer.rbo.RBORuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.ColumnPruningRule;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

/** 条件中用到的列即使没有被上层选出，也不能裁剪掉 */
public class ColumnPruningConditionTest {

  @Test
  public void testColumnsInsideNotAreKept() {
    // select k from a where not (v = 10)
    Project scan = scan("a.k", "a.v", "a.x");
    prune(
        project(select(scan, new NotFilter(new ValueFilter("a.v", Op.E, new Value(10L)))), "a.k"));
    assertEquals(columns("a.k", "a.v"), scan.getPatterns());
  }

  @Test
  public void testColumnsInsideNotOfJoinAreKept() {
    // select a.x from a join b on not (a.k = b.k)
    Project scanA = scan("a.k", "a.v", "a.x");
    Project scanB = scan("b.k", "b.w");
    prune(
        project(
            join(scanA, "a", scanB, "b", new NotFilter(new PathFilter("a.k", Op.E, "b.k"))),
            "a.x"));
    assertEquals(columns("a.k", "a.x"), scanA.getPatterns());
    assertEquals(columns("b.k"), scanB.getPatterns());
  }

  @Test
  public void testTableNameContainingAnotherTableName() {
    // select t.v from mt join t on mt.k = t.k where mt.v < t.v，不能把mt.v当成t.v
    Project scanMt = scan("mt.k", "mt.v", "mt.x");
    Project scanT = scan("t.k", "t.v", "t.x");
    Operator join = join(scanMt, "mt", scanT, "t", new PathFilter("mt.k", Op.E, "t.k"));
    prune(project(select(join, new PathFilter("mt.v", Op.L, "t.v")), "t.v"));
    assertEquals(columns("mt.k", "mt.v"), scanMt.getPatterns());
    assertEquals(columns("t.k", "t.v"), scanT.getPatterns());
  }

  @Test
  public void testLeftTableNameInsideRightTableName() {
    // select mt.v from t join mt on t.k = mt.k，mt的列不属于t
    Project scanT = scan("t.k", "t.v");
    Project scanMt = scan("mt.k", "mt.v", "mt.x");
    Operator join = join(scanT, "t", scanMt, "mt", new PathFilter("t.k", Op.E, "mt.k"));
    prune(project(join, "mt.v"));
    assertEquals(columns("t.k"), scanT.getPatterns());
    assertEquals(columns("mt.k", "mt.v"), scanMt.getPatterns());
  }

  @Test
  public void testTagFilterOfOuterQuery() {
    // select c1 from (select s as c1, v as c2 from a [with t1=v2]) with t1=v1
    TagFilter outer = new BaseTagFilter("t1", "v1");
    for (TagFilter inner : Arrays.asList(null, new BaseTagFilter("t1", "v2"))) {
      Project scan = scan("a.s", "a.v");
      Project subQuery = new Project(new OperatorSource(scan), columns("a.s", "a.v"), inner);
      Rename rename =
          new Rename(
              new OperatorSource(subQuery),
              Arrays.asList(new Pair<>("a.s", "c1"), new Pair<>("a.v", "c2")));
      Project root = new Project(new OperatorSource(rename), columns("c1"), outer);
      prune(root);
      assertEquals(Collections.singletonList("a.s"), scan.getPatterns());
      assertEquals(outer, root.getTagFilter());
      assertEquals(inner, subQuery.getTagFilter());
    }
  }

  @Test
  public void testFunctionResultColumnIsKept() {
    // select k, sum(v) * 2 from a group by k having k < (select max(v) from b)
    // 上层收集到的是a.v而不是sum(a.v)，不能在HAVING上方加入丢掉sum(a.v)的Project
    Operator aggregate =
        new SetTransform(new OperatorSource(scan("a.k", "a.v")), Collections.emptyList());
    Operator subQuery = scan("max(b.v)");
    Operator having =
        select(
            new SingleJoin(
                new OperatorSource(aggregate),
                new OperatorSource(subQuery),
                new BoolFilter(true),
                JoinAlgType.HashJoin),
            new PathFilter("a.k", Op.L, "max(b.v)"));
    Distinct parent = new Distinct(new OperatorSource(having), columns("a.k"));
    prune(project(parent, "a.k", "a.v"));
    assertSame(having, ((OperatorSource) parent.getSource()).getOperator());
  }

  @Test
  public void testSubQueryOnSameTableKeepsOuterColumns() {
    // select v from a where exists (select k, v from a)，MarkJoin不输出右侧的列
    Project outer = scan("a.k", "a.v");
    Project inner = scan("a.k", "a.v");
    MarkJoin exists =
        new MarkJoin(
            new OperatorSource(outer),
            new OperatorSource(inner),
            new BoolFilter(true),
            "&mark",
            false,
            JoinAlgType.HashJoin);
    prune(project(select(exists, new ValueFilter("&mark", Op.E, new Value(true))), "a.v"));
    assertEquals(columns("a.v"), outer.getPatterns());
    assertEquals(columns("a.k", "a.v"), inner.getPatterns());
  }

  @Test
  public void testSubQueryWithJoinKeepsOuterColumns() {
    // select * / s from k where [not] exists (select * from n cross join m where n.v = k.v)
    // 右侧输出k.v和*，*会覆盖k的所有列，但k的列仍然来自左侧
    for (boolean isAntiJoin : new boolean[] {false, true}) {
      assertEquals(columns("k.*"), outerColumnsOfExistsWithJoin("k.*", isAntiJoin));
      assertEquals(columns("k.s", "k.v"), outerColumnsOfExistsWithJoin("k.s", isAntiJoin));
    }
  }

  private static List<String> outerColumnsOfExistsWithJoin(String selected, boolean isAntiJoin) {
    Project outer = scan("k.*");
    Project scanN = scan("n.*");
    Project scanM = scan("m.*");
    Operator subQuery =
        new InnerJoin(
            new OperatorSource(project(scan("k.*"), "k.v")),
            new OperatorSource(
                new CrossJoin(new OperatorSource(scanN), new OperatorSource(scanM), "n", "m")),
            null,
            null,
            new PathFilter("n.v", Op.E, "k.v"),
            new ArrayList<>());
    MarkJoin exists =
        new MarkJoin(
            new OperatorSource(outer),
            new OperatorSource(project(subQuery, "k.v", "*")),
            new BoolFilter(true),
            "&mark",
            isAntiJoin,
            JoinAlgType.HashJoin,
            columns("k.v"));
    prune(project(select(exists, new ValueFilter("&mark", Op.E, new Value(true))), selected));
    assertEquals(columns("n.*"), scanN.getPatterns());
    assertEquals(columns("m.*"), scanM.getPatterns());
    return outer.getPatterns();
  }

  private static Operator select(Operator child, Filter filter) {
    return new Select(new OperatorSource(child), filter, null);
  }

  private static Operator project(Operator child, String... columns) {
    return new Project(new OperatorSource(child), columns(columns), null);
  }

  private static Operator join(
      Operator left, String prefixA, Operator right, String prefixB, Filter filter) {
    return new InnerJoin(
        new OperatorSource(left),
        new OperatorSource(right),
        prefixA,
        prefixB,
        filter,
        new ArrayList<>());
  }

  private static Project scan(String... columns) {
    FragmentMeta fragment = new FragmentMeta(null, null, 0, Long.MAX_VALUE);
    return new Project(new FragmentSource(fragment), columns(columns), null);
  }

  private static List<String> columns(String... columns) {
    return new ArrayList<>(Arrays.asList(columns));
  }

  private static void prune(Operator root) {
    IndexVisitor visitor = new IndexVisitor();
    root.accept(visitor);
    new ColumnPruningRule()
        .onMatch(new RBORuleCall(root, visitor.getParentMap(), visitor.getChildrenMap(), null));
  }
}
