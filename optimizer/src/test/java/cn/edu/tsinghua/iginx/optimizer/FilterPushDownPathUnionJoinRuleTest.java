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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.PathUnion;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Reorder;
import cn.edu.tsinghua.iginx.engine.shared.operator.Select;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.visitor.IndexVisitor;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.logical.optimizer.rbo.RBORuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.FilterPushDownPathUnionJoinRule;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.FilterPushDownSetOpRule;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

public class FilterPushDownPathUnionJoinRuleTest {

  /** Reorder - Select - PathUnion of the columns before and after "m". */
  private static Reorder plan(Filter filter) {
    PathUnion union =
        new PathUnion(
            new OperatorSource(fragment(null, "m", "a.x")),
            new OperatorSource(fragment("m", null, "n.y")));
    Select select = new Select(new OperatorSource(union), filter, null);
    return new Reorder(new OperatorSource(select), Collections.singletonList("*"));
  }

  private static Operator fragment(String start, String end, String column) {
    FragmentMeta meta = new FragmentMeta(start, end, 0, Long.MAX_VALUE);
    return new Project(new FragmentSource(meta), Collections.singletonList(column), null);
  }

  private static Operator child(Operator operator) {
    return ((OperatorSource) ((Reorder) operator).getSource()).getOperator();
  }

  private static boolean apply(Reorder root) {
    IndexVisitor index = new IndexVisitor();
    root.accept(index);
    RBORuleCall call =
        new RBORuleCall(child(root), index.getParentMap(), index.getChildrenMap(), null);
    FilterPushDownPathUnionJoinRule rule = new FilterPushDownPathUnionJoinRule();
    if (!rule.matches(call)) return false;
    rule.onMatch(call);
    return true;
  }

  @Test
  public void keyRangesArePushedDownUnchanged() {
    List<Filter> ranges = new ArrayList<>();
    for (int i = 0; i < 12; i++)
      ranges.add(
          new AndFilter(
              Arrays.asList(new KeyFilter(Op.GE, i * 10L), new KeyFilter(Op.L, i * 10L + 5))));
    Filter filter = new OrFilter(ranges);
    String written = filter.toString();

    Reorder root = plan(filter);
    assertTrue(apply(root));
    // The whole condition goes to both sides, and nothing is left above the union.
    PathUnion union = (PathUnion) child(root);
    for (OperatorSource side :
        Arrays.asList((OperatorSource) union.getSourceA(), (OperatorSource) union.getSourceB())) {
      String pushed = ((Select) side.getOperator()).getFilter().toString();
      assertEquals(written.length() + 2, pushed.length(), "length of the condition pushed down");
      assertEquals("(" + written + ")", pushed);
    }
  }

  @Test
  public void finishedPlansAreNotKept() throws Exception {
    WeakReference<Operator> select = optimizeAndForget();
    for (int i = 0; i < 20 && select.get() != null; i++) {
      System.gc();
      Thread.sleep(20);
    }
    assertNull(select.get(), "the rule still holds the plan of a finished query");
  }

  private static WeakReference<Operator> optimizeAndForget() {
    Filter both =
        new OrFilter(
            Arrays.asList(
                new ValueFilter("a.x", Op.E, new Value(1L)),
                new ValueFilter("n.y", Op.E, new Value(2L))));
    // One side can use a part of it, and the rest has to stay above the union.
    Reorder root =
        plan(
            new AndFilter(
                new ArrayList<>(Arrays.asList(both, new ValueFilter("a.x", Op.G, new Value(0L))))));
    assertTrue(apply(root));
    return new WeakReference<>(child(root));
  }

  /** The rule for UNION looks at every operator with two inputs, also at those it never changes. */
  @Test
  public void plansWithoutSetOperatorsAreNotKept() throws Exception {
    WeakReference<Operator> union = lookAtPathUnion();
    for (int i = 0; i < 20 && union.get() != null; i++) {
      System.gc();
      Thread.sleep(20);
    }
    assertNull(union.get(), "the rule still holds the plan of a finished query");
  }

  private static WeakReference<Operator> lookAtPathUnion() {
    Reorder root = plan(new KeyFilter(Op.G, 5));
    IndexVisitor index = new IndexVisitor();
    root.accept(index);
    RBORuleCall call =
        new RBORuleCall(child(root), index.getParentMap(), index.getChildrenMap(), null);
    assertFalse(new FilterPushDownSetOpRule().matches(call));
    return new WeakReference<>(((OperatorSource) ((Select) child(root)).getSource()).getOperator());
  }
}
