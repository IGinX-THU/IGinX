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
package cn.edu.tsinghua.iginx.physical.optimizer.naive;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.engine.physical.task.CompletedFoldedPhysicalTask;
import cn.edu.tsinghua.iginx.engine.physical.task.MemoryPhysicalTask;
import cn.edu.tsinghua.iginx.engine.physical.task.PhysicalTask;
import cn.edu.tsinghua.iginx.engine.physical.task.TaskExecuteResult;
import cn.edu.tsinghua.iginx.engine.physical.task.UnaryMemoryPhysicalTask;
import cn.edu.tsinghua.iginx.engine.physical.task.utils.TaskUtils;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.expr.ConstantExpression;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Reorder;
import cn.edu.tsinghua.iginx.engine.shared.operator.Union;
import cn.edu.tsinghua.iginx.engine.shared.source.ConstantSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.utils.SnowFlakeUtils;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

public class ConstantTaskSchedulingTest {
  private RequestContext context;

  @BeforeEach
  public void setUp() {
    SnowFlakeUtils.init(0);
    context = new RequestContext();
  }

  @Test
  @Timeout(value = 5, threadMode = SEPARATE_THREAD)
  public void planningBuildsTheChainWithoutStartingServices() {
    UnaryMemoryPhysicalTask root = (UnaryMemoryPhysicalTask) plan(reorder(constant(7), "7"));
    PhysicalTask leaf = root.getParentTask();
    assertSame(root, leaf.getFollowerTask());
    assertSame(context, ((MemoryPhysicalTask) leaf).getContext());
    assertNull(root.getFollowerTask());
  }

  @Test
  @Timeout(value = 5, threadMode = SEPARATE_THREAD)
  public void rootConstantIsCollectedAndExecuted() throws Exception {
    PhysicalTask root = plan(constant(7));
    executeReadyLeaves(root, 1);
    assertValues(root, 7L);
  }

  @Test
  @Timeout(value = 5, threadMode = SEPARATE_THREAD)
  public void constantChainCompletesWithAnImmediateConsumer() throws Exception {
    PhysicalTask root = plan(reorder(reorder(constant(7), "7"), "7"));
    executeReadyLeaves(root, 1);
    assertValues(root, 7L);
  }

  @Test
  @Timeout(value = 5, threadMode = SEPARATE_THREAD)
  public void bothConstantBranchesReachTheirSharedFollower() throws Exception {
    Operator union =
        new Union(
            new OperatorSource(constant(7)),
            new OperatorSource(constant(8)),
            Collections.singletonList("7"),
            Collections.singletonList("8"),
            false);
    PhysicalTask root = plan(union);
    executeReadyLeaves(root, 2);
    assertValues(root, 7L, 8L);
  }

  @Test
  @Timeout(value = 5, threadMode = SEPARATE_THREAD)
  public void rewiredConstantPlanReachesItsFoldedContinuation() throws Exception {
    PhysicalTask root = plan(reorder(constant(7), "7"));
    CompletedFoldedPhysicalTask continuation = new CompletedFoldedPhysicalTask(root, context);
    root.setFollowerTask(continuation);
    executeReadyLeaves(root, 1);
    assertValues(continuation, 7L);
  }

  private PhysicalTask plan(Operator root) {
    return NaivePhysicalOptimizer.getInstance().optimize(root, context);
  }

  private Project constant(long value) {
    return new Project(
        new ConstantSource(Collections.singletonList(new ConstantExpression(value))),
        Collections.singletonList(Long.toString(value)),
        null);
  }

  private Reorder reorder(Operator child, String column) {
    return new Reorder(new OperatorSource(child), Collections.singletonList(column));
  }

  private void executeReadyLeaves(PhysicalTask root, int count) {
    List<PhysicalTask> leaves = new ArrayList<>();
    TaskUtils.getBottomTasks(leaves, root);
    assertEquals(
        count, leaves.size(), "Constant leaves must be submitted with the completed task graph");
    // Model the fastest possible worker: it finishes each leaf immediately upon submission.
    for (PhysicalTask leaf : leaves) {
      MemoryPhysicalTask current = (MemoryPhysicalTask) leaf;
      while (current != null) {
        TaskExecuteResult result = current.execute();
        assertNull(result.getException());
        current.setResult(result);
        MemoryPhysicalTask follower = (MemoryPhysicalTask) current.getFollowerTask();
        current = follower != null && follower.notifyParentReady() ? follower : null;
      }
    }
  }

  private void assertValues(PhysicalTask root, Long... expected) throws Exception {
    TaskExecuteResult result = root.getResult();
    assertNull(result.getException());
    RowStream stream = result.getRowStream();
    try {
      List<Long> actual = new ArrayList<>();
      while (stream.hasNext()) actual.add((Long) stream.next().getValue(0));
      assertEquals(Arrays.asList(expected), actual);
    } finally {
      stream.close();
    }
  }
}
