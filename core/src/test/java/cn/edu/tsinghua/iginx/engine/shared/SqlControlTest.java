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
package cn.edu.tsinghua.iginx.engine.shared;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.engine.ContextBuilder;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.task.AbstractPhysicalTask;
import cn.edu.tsinghua.iginx.engine.physical.task.TaskType;
import cn.edu.tsinghua.iginx.engine.physical.task.visitor.TaskVisitor;
import cn.edu.tsinghua.iginx.engine.shared.data.read.DeadlineRowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.thrift.ExecuteStatementReq;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

public class SqlControlTest {
  @org.junit.jupiter.api.BeforeAll
  public static void initializeIds() {
    cn.edu.tsinghua.iginx.utils.SnowFlakeUtils.init(0);
  }

  @Test
  public void cancellationFailuresRemainValidThriftResponses() throws Exception {
    Result failure =
        new Result(
            cn.edu.tsinghua.iginx.utils.RpcUtils.status(
                cn.edu.tsinghua.iginx.exception.StatusCode.STATEMENT_EXECUTION_ERROR,
                "SQL request timed out."));
    org.apache.thrift.TSerializer serializer = new org.apache.thrift.TSerializer();
    cn.edu.tsinghua.iginx.thrift.ExecuteStatementResp statement =
        failure.getExecuteStatementResp(10);
    cn.edu.tsinghua.iginx.thrift.ExecuteStatementResp decoded =
        new cn.edu.tsinghua.iginx.thrift.ExecuteStatementResp();
    new org.apache.thrift.TDeserializer().deserialize(decoded, serializer.serialize(statement));
    assertEquals(cn.edu.tsinghua.iginx.thrift.SqlType.Unknown, decoded.getType());
    assertEquals("SQL request timed out.", decoded.getStatus().getMessage());
    serializer.serialize(failure.getExecuteSqlResp());
  }

  @Test
  @Timeout(value = 5, threadMode = SEPARATE_THREAD)
  public void derivedContextsShareTheOriginalDeadlineAndOmittedTimeoutIsUnlimited()
      throws Exception {
    RequestContext root =
        ContextBuilder.getInstance().build(new ExecuteStatementReq(0, "SELECT 1;").setTimeout(250));
    RequestContext child = new RequestContext(0, "SELECT 2;");
    Thread.sleep(80);
    child.inheritControl(root);
    assertSame(root.getSqlControl(), child.getSqlControl());
    assertTrue(child.getSqlControl().remainingMillis() < 220);
    Thread.sleep(200);
    assertTrue(child.getSqlControl().getCancellation().contains("timed out"));
    for (long timeout : new long[] {0, -1, Long.MAX_VALUE}) {
      RequestContext unlimited =
          ContextBuilder.getInstance()
              .build(new ExecuteStatementReq(0, "SELECT 1;").setTimeout(timeout));
      assertNull(unlimited.getSqlControl());
    }
    assertNull(
        ContextBuilder.getInstance()
            .build(new ExecuteStatementReq(0, "SELECT 1;"))
            .getSqlControl());
  }

  @Test
  @Timeout(value = 3, threadMode = SEPARATE_THREAD)
  public void deadlineWakesPhysicalWaitWithoutPolling() throws Exception {
    RequestContext ctx = new RequestContext();
    ctx.setSqlControl(new SqlControl(100));
    AbstractPhysicalTask task =
        new AbstractPhysicalTask(TaskType.Memory, Collections.emptyList(), ctx) {
          public void accept(TaskVisitor visitor) {}
        };
    assertTrue(task.getResult().getException().getMessage().contains("timed out"));
  }

  @Test
  @Timeout(value = 3, threadMode = SEPARATE_THREAD)
  public void cancellationSignalsTheLatchEvenWhenWatchingASession() throws Exception {
    SqlControl control = new SqlControl(60000);
    // Cancel at the exact point where the wait begins, without relying on thread scheduling.
    CountDownLatch latch =
        new CountDownLatch(1) {
          @Override
          public boolean await(long timeout, TimeUnit unit) {
            control.cancel("cancelled during wait");
            assertEquals(0, getCount(), "Cancellation must release the registered wait");
            return true;
          }
        };
    PhysicalException failure =
        assertThrows(PhysicalException.class, () -> control.await(latch, () -> false));
    assertEquals("cancelled during wait", failure.getMessage());
  }

  @Test
  @Timeout(value = 3, threadMode = SEPARATE_THREAD)
  public void sessionChecksCannotResetTheOriginalDeadline() {
    SqlControl control = new SqlControl(250);
    PhysicalException failure =
        assertThrows(
            PhysicalException.class, () -> control.await(new CountDownLatch(1), () -> false));
    assertTrue(failure.getMessage().contains("timed out"));
  }

  @Test
  public void ordinaryRowsAreNotWrapped() {
    RowStream rows = stream(new AtomicInteger(), null, null);
    assertSame(rows, DeadlineRowStream.wrap(rows, new RequestContext()));
  }

  @Test
  @Timeout(value = 5, threadMode = SEPARATE_THREAD)
  public void cancellationRejectsQueuedWorkWithoutCallingTheDriver() throws Exception {
    SqlControl execution = new SqlControl();
    ExecutorService pool = Executors.newSingleThreadExecutor();
    CountDownLatch release = new CountDownLatch(1);
    AtomicInteger calls = new AtomicInteger();
    try {
      pool.submit(
          () -> {
            try {
              release.await();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          });
      Future<?> queued =
          pool.submit(
              () -> {
                try (SqlControl.Scope ignored = execution.enter()) {
                  calls.incrementAndGet();
                } catch (PhysicalException expected) {
                  assertTrue(expected.getMessage().contains("cancel"));
                }
              });
      execution.cancel("Request cancelled.");
      release.countDown();
      queued.get(2, TimeUnit.SECONDS);
      assertEquals(0, calls.get());
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  @Timeout(value = 5, threadMode = SEPARATE_THREAD)
  public void lazyStreamCloseWaitsForTheReadAndRunsExactlyOnce() throws Exception {
    RequestContext context = new RequestContext();
    context.setSqlControl(new SqlControl());
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicInteger closes = new AtomicInteger();
    RowStream stream = DeadlineRowStream.wrap(stream(closes, entered, release), context);
    ExecutorService pool = Executors.newCachedThreadPool();
    try {
      Future<?> read =
          pool.submit(
              () -> {
                try {
                  stream.hasNext();
                  fail("Late read must fail");
                } catch (PhysicalException expected) {
                  assertEquals("cancelled", expected.getMessage());
                }
              });
      assertTrue(entered.await(2, TimeUnit.SECONDS));
      context.getSqlControl().cancel("cancelled");
      assertTrue(context.getSqlControl().hasPendingWork());
      assertEquals(0, closes.get());
      release.countDown();
      read.get(2, TimeUnit.SECONDS);
      assertTrue(context.getSqlControl().awaitCleanup(2000));
      stream.close();
      assertEquals(1, closes.get());
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
  }

  private static RowStream stream(
      AtomicInteger closes, CountDownLatch entered, CountDownLatch release) {
    return new RowStream() {
      public Header getHeader() {
        return null;
      }

      public Row next() {
        return null;
      }

      public void close() {
        closes.incrementAndGet();
      }

      public boolean hasNext() throws PhysicalException {
        if (entered != null) {
          entered.countDown();
          try {
            release.await();
          } catch (InterruptedException error) {
            throw new PhysicalException(error);
          }
        }
        return true;
      }
    };
  }
}
