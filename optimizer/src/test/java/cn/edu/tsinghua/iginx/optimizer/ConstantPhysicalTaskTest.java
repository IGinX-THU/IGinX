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

import static cn.edu.tsinghua.iginx.engine.physical.task.utils.TaskUtils.getBottomTasks;
import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.physical.task.PhysicalTask;
import cn.edu.tsinghua.iginx.engine.physical.task.UnaryMemoryPhysicalTask;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.expr.ConstantExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionCall;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionParams;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Ratio;
import cn.edu.tsinghua.iginx.engine.shared.operator.CrossJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Rename;
import cn.edu.tsinghua.iginx.engine.shared.operator.RowTransform;
import cn.edu.tsinghua.iginx.engine.shared.source.ConstantSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.physical.optimizer.naive.NaivePhysicalOptimizer;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.utils.SnowFlakeUtils;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.BeforeClass;
import org.junit.Test;

public class ConstantPhysicalTaskTest {
  @BeforeClass
  public static void initializeIds() {
    SnowFlakeUtils.init(0);
  }

  @Test
  public void constantRootIsAnExplicitSubmissionRoot() {
    assertGraph(project(new ConstantExpression(20L)), 1, 0);
  }

  @Test
  public void constantFunctionAndAliasAreConnectedBeforeSubmission() {
    List<Expression> arguments =
        Arrays.asList(new ConstantExpression(20L), new ConstantExpression(5L));
    RowTransform ratio =
        new RowTransform(
            new OperatorSource(project(arguments.toArray(new Expression[0]))),
            Collections.singletonList(
                new FunctionCall(Ratio.getInstance(), new FunctionParams(arguments))));
    Rename alias =
        new Rename(
            new OperatorSource(ratio),
            Collections.singletonList(new Pair<>("ratio(20, 5)", "rate")));
    assertGraph(alias, 1, 2);
  }

  @Test
  public void bothConstantBranchesHaveTheirSharedFollowerBeforeSubmission() {
    CrossJoin join =
        new CrossJoin(
            new OperatorSource(project(new ConstantExpression(20L))),
            new OperatorSource(project(new ConstantExpression(5L))),
            "a",
            "b");
    assertGraph(join, 2, 1);
  }

  private void assertGraph(Operator operator, int leafCount, int followersPerLeaf) {
    RequestContext context = new RequestContext();
    try {
      PhysicalTask root = NaivePhysicalOptimizer.getInstance().optimize(operator, context);
      List<PhysicalTask> leaves = new ArrayList<>();
      getBottomTasks(leaves, root);
      assertEquals(
          "Every constant branch must be submitted by the execution owner",
          leafCount,
          leaves.size());
      for (PhysicalTask leaf : leaves) {
        assertTrue(leaf instanceof UnaryMemoryPhysicalTask);
        assertNull(((UnaryMemoryPhysicalTask) leaf).getParentTask());
        PhysicalTask current = leaf;
        for (int i = 0; i < followersPerLeaf; i++) {
          current = current.getFollowerTask();
          assertNotNull("A fast leaf must already have its successor", current);
        }
        assertSame(root, current);
        assertNull(root.getFollowerTask());
      }
    } finally {
      context.getExecution().finish();
    }
  }

  private Project project(Expression... expressions) {
    return new Project(
        new ConstantSource(Arrays.asList(expressions)), Collections.emptyList(), null);
  }
}
