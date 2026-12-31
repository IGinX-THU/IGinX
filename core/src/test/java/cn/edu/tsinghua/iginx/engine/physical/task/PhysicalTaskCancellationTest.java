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
package cn.edu.tsinghua.iginx.engine.physical.task;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream.EmptyRowStream;
import cn.edu.tsinghua.iginx.engine.physical.task.visitor.TaskVisitor;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.SqlControl;
import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import java.util.Collections;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

public class PhysicalTaskCancellationTest {
  /** Starting log4j takes seconds on a busy Windows machine and is not part of any time limit. */
  @BeforeAll
  public static void startLogging() {
    task();
  }

  static AbstractPhysicalTask task() {
    cn.edu.tsinghua.iginx.utils.SnowFlakeUtils.init(0);
    return new AbstractPhysicalTask(
        TaskType.Storage, Collections.emptyList(), new RequestContext()) {
      public void accept(TaskVisitor visitor) {}
    };
  }

  @Test
  @Timeout(value = 5, threadMode = SEPARATE_THREAD)
  public void interruptedWaitClosesLateStreamAndPreservesCancellation() throws Exception {
    AbstractPhysicalTask task = task();
    AtomicReference<TaskExecuteResult> observed = new AtomicReference<>();
    AtomicBoolean interrupted = new AtomicBoolean();
    CountDownLatch entered = new CountDownLatch(1);
    Thread waiter =
        new Thread(
            () -> {
              entered.countDown();
              observed.set(task.getResult());
              interrupted.set(Thread.currentThread().isInterrupted());
            });
    waiter.start();
    assertTrue(entered.await(1, TimeUnit.SECONDS));
    waiter.interrupt();
    waiter.join(2000);
    assertFalse(waiter.isAlive());
    assertTrue(interrupted.get());
    assertNotNull(observed.get().getException());
    AtomicInteger closed = new AtomicInteger();
    RowStream stream =
        new RowStream() {
          public Header getHeader() {
            return null;
          }

          public boolean hasNext() {
            return false;
          }

          public Row next() {
            return null;
          }

          public void close() {
            closed.incrementAndGet();
          }
        };
    task.setResult(new TaskExecuteResult(stream));
    assertEquals(1, closed.get());
    assertSame(observed.get(), task.getResult());
  }

  @Test
  @Timeout(value = 5, threadMode = SEPARATE_THREAD)
  public void revokedSessionAbortsBothTimedAndUntimedPublicReads() {
    for (SqlControl control : new SqlControl[] {null, new SqlControl(60000)}) {
      AbstractPhysicalTask task = task();
      task.getContext().setSqlControl(control);
      TaskExecuteResult failure = task.awaitResult(() -> true);
      assertEquals("Session has been closed", failure.getException().getMessage());
      if (control != null) assertEquals("Session has been closed", control.getCancellation());
      task.setResult(new TaskExecuteResult());
      assertEquals("Session has been closed", task.getResult().getException().getMessage());
    }
  }

  @Test
  @Timeout(value = 5, threadMode = SEPARATE_THREAD)
  public void cancellationRacingWithRevocationPreservesFirstReasonAndClosesLateStream() {
    AbstractPhysicalTask task = task();
    SqlControl control = new SqlControl(60000);
    task.getContext().setSqlControl(control);
    TaskExecuteResult failure =
        task.awaitResult(
            () -> {
              control.cancel("SQL request timed out.");
              return true;
            });
    assertEquals("SQL request timed out.", failure.getException().getMessage());
    AtomicInteger closed = new AtomicInteger();
    task.setResult(
        new TaskExecuteResult(
            new EmptyRowStream() {
              @Override
              public void close() {
                closed.incrementAndGet();
              }
            }));
    assertEquals(1, closed.get());
  }

  @Test
  @Timeout(value = 5, threadMode = SEPARATE_THREAD)
  public void completedResultIsDeliveredToItsConsumer() throws Exception {
    AbstractPhysicalTask task = task();
    TaskExecuteResult result = new TaskExecuteResult();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<TaskExecuteResult> waiting = executor.submit(task::getResult);
      task.setResult(result);
      assertSame(result, waiting.get(2, TimeUnit.SECONDS));
    } finally {
      executor.shutdownNow();
    }
  }
}
