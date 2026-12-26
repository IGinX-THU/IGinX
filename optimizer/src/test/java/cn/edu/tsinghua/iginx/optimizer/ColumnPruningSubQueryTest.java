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

import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.operator.Distinct;
import cn.edu.tsinghua.iginx.engine.shared.operator.InnerJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.MarkJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.OuterJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Select;
import cn.edu.tsinghua.iginx.engine.shared.operator.SingleJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.BoolFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.JoinAlgType;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OuterJoinType;
import cn.edu.tsinghua.iginx.engine.shared.operator.visitor.IndexVisitor;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.logical.optimizer.rbo.RBORuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.ColumnPruningRule;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.Test;

/** 关联子查询去关联时生成的Join没有Prefix，它下方的节点不能只保留自己用到的列 */
public class ColumnPruningSubQueryTest {

  private final Project scanI = scan("i.k", "i.v");

  private final Project scanJ = scan("j.k", "j.w");

  @Test
  public void testJoinInCorrelatedSubQuery() {
    // select k, (select i.v, j.w from i join j on i.k = j.k where i.k = o.k) from o
    prune(subQueryOf(join(scanI, scanJ)));
    assertEquals(Arrays.asList("i.k", "i.v"), scanI.getPatterns());
    assertEquals(Arrays.asList("j.k", "j.w"), scanJ.getPatterns());
  }

  @Test
  public void testNestedSubQueryInCorrelatedSubQuery() {
    // select k, (select v from i where i.k = o.k and exists (select w from j where j.k = i.k)) from
    // o
    MarkJoin exists =
        new MarkJoin(
            new OperatorSource(scanI),
            new OperatorSource(scanJ),
            new BoolFilter(true),
            "&mark",
            false,
            JoinAlgType.HashJoin);
    exists.setExtraJoinPrefix(columns("i.k"));
    prune(subQueryOf(exists));
    assertEquals(Arrays.asList("i.k", "i.v"), scanI.getPatterns());
    assertEquals(Arrays.asList("j.k", "j.w"), scanJ.getPatterns());
  }

  @Test
  public void testFilterInCorrelatedSubQuery() {
    prune(
        subQueryOf(
            new Select(
                new OperatorSource(scanI), new ValueFilter("i.k", Op.G, new Value(1L)), null)));
    assertEquals(Arrays.asList("i.k", "i.v"), scanI.getPatterns());
  }

  @Test
  public void testUnusedColumnsAreStillPruned() {
    // select i.v from i join j on i.k = j.k，不需要j.w
    prune(new Project(new OperatorSource(join(scanI, scanJ)), columns("i.v"), null));
    assertEquals(Arrays.asList("i.k", "i.v"), scanI.getPatterns());
    assertEquals(Collections.singletonList("j.k"), scanJ.getPatterns());
  }

  @Test
  public void testDistinctOuterRowsAreNotPruned() {
    // select v, (select count(w) from i where i.k = o.k) from o
    // 左外连接的左侧对o的行去重。如果只读取o.k，o.k为NULL的行不存在，count不会得到0
    Project scanO = scan("o.k", "o.v");
    OuterJoin correlated =
        new OuterJoin(
            new OperatorSource(new Distinct(new OperatorSource(scanO), columns("o.k"))),
            new OperatorSource(scanI),
            null,
            null,
            OuterJoinType.LEFT,
            new PathFilter("i.k", Op.E, "o.k"),
            new ArrayList<>());
    prune(new Project(new OperatorSource(correlated), columns("o.k", "i.v"), null));
    assertEquals(Arrays.asList("o.k", "o.v"), scanO.getPatterns());
  }

  @Test
  public void testSubQueryOnSameTableKeepsOuterColumns() {
    // select v from i where exists (select k, v from i where k > 5)，MarkJoin不输出右侧的列
    Project inner = scan("i.k", "i.v");
    MarkJoin exists =
        new MarkJoin(
            new OperatorSource(scanI),
            new OperatorSource(inner),
            new BoolFilter(true),
            "&mark",
            false,
            JoinAlgType.HashJoin);
    Select select =
        new Select(
            new OperatorSource(exists), new ValueFilter("&mark", Op.E, new Value(true)), null);
    prune(new Project(new OperatorSource(select), columns("i.v"), null));
    assertEquals(Collections.singletonList("i.v"), scanI.getPatterns());
    assertEquals(Arrays.asList("i.k", "i.v"), inner.getPatterns());
  }

  /** 左侧是外层查询的关联变量o.k，与子查询连接后作为SingleJoin的右侧 */
  private static Operator subQueryOf(Operator subQuery) {
    OuterJoin correlated =
        new OuterJoin(
            new OperatorSource(scan("o.k")),
            new OperatorSource(subQuery),
            null,
            null,
            OuterJoinType.LEFT,
            new PathFilter("i.k", Op.E, "o.k"),
            new ArrayList<>());
    SingleJoin root =
        new SingleJoin(
            new OperatorSource(scan("o.k")),
            new OperatorSource(correlated),
            new BoolFilter(true),
            JoinAlgType.HashJoin);
    root.setExtraJoinPrefix(columns("o.k"));
    return new Project(new OperatorSource(root), columns("o.k", "i.v"), null);
  }

  private static Operator join(Operator left, Operator right) {
    return new InnerJoin(
        new OperatorSource(left),
        new OperatorSource(right),
        "i",
        "j",
        new PathFilter("i.k", Op.E, "j.k"),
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
