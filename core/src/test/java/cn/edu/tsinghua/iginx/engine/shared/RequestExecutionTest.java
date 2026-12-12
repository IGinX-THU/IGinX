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

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.ContextBuilder;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.task.StoragePhysicalTask;
import cn.edu.tsinghua.iginx.engine.physical.task.TaskExecuteResult;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RequestRowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.thrift.ExecuteStatementReq;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;

public class RequestExecutionTest {
  @org.junit.BeforeClass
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

  @Test(timeout = 5000)
  public void derivedContextsShareTheOriginalDeadlineAndOmittedTimeoutIsUnlimited()
      throws Exception {
    RequestContext root =
        ContextBuilder.getInstance().build(new ExecuteStatementReq(0, "SELECT 1;").setTimeout(250));
    RequestContext child = new RequestContext(0, "SELECT 2;");
    Thread.sleep(80);
    child.inheritExecution(root);
    assertSame(root.getExecution(), child.getExecution());
    assertTrue(child.getExecution().remainingMillis() < 220);
    Thread.sleep(200);
    assertTrue(child.getExecution().getCancellation().contains("timed out"));
    for (long timeout : new long[] {0, -1, Long.MAX_VALUE}) {
      RequestContext unlimited =
          ContextBuilder.getInstance()
              .build(new ExecuteStatementReq(0, "SELECT 1;").setTimeout(timeout));
      unlimited.getExecution().check();
      assertEquals(0, unlimited.getExecution().remainingMillis());
    }
    assertEquals(
        0,
        ContextBuilder.getInstance()
            .build(new ExecuteStatementReq(0, "SELECT 1;"))
            .getExecution()
            .remainingMillis());
  }

  @Test(timeout = 5000)
  public void interruptedPhysicalWaitReturnsFailureAndClosesLateResult() throws Exception {
    RequestContext context = new RequestContext();
    StoragePhysicalTask task =
        new StoragePhysicalTask(Collections.emptyList(), null, false, false, context);
    Thread.currentThread().interrupt();
    try {
      TaskExecuteResult result = task.getResult();
      assertNotNull(result);
      assertNotNull(result.getException());
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
    AtomicInteger closes = new AtomicInteger();
    task.setResult(new TaskExecuteResult(stream(closes, null, null)));
    context.getExecution().awaitDrained();
    assertEquals(1, closes.get());
    assertNotNull(task.getResult().getException());
  }

  @Test(timeout = 5000)
  public void cancellationRejectsQueuedWorkWithoutCallingTheDriver() throws Exception {
    RequestExecution execution = new RequestExecution();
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
                try (RequestExecution.Scope ignored = execution.enter()) {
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

  @Test(timeout = 5000)
  public void activeJdbcCancellationClosesTheConnectionAfterExecuteExits() throws Exception {
    exerciseJdbc(false, false);
  }

  @Test(timeout = 5000)
  public void unsupportedJdbcCancellationRetainsPendingOwnershipAndPoolLease() throws Exception {
    exerciseJdbc(true, false);
  }

  @Test(timeout = 5000)
  public void deadlineCancelsLazyJdbcReadsAndDiscardsTheLateRow() throws Exception {
    exerciseJdbc(false, true);
  }

  @Test(timeout = 5000)
  public void batchedJdbcReadsRetainOwnershipAndDiscardLateFields() throws Exception {
    exerciseJdbc(false, true, true);
    exerciseJdbc(true, true, true);
  }

  private void exerciseJdbc(boolean unsupported, boolean lazy) throws Exception {
    exerciseJdbc(unsupported, lazy, false);
  }

  private void exerciseJdbc(boolean unsupported, boolean lazy, boolean batched) throws Exception {
    RequestExecution execution = new RequestExecution(200);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch cancelled = new CountDownLatch(1);
    AtomicBoolean exited = new AtomicBoolean(false);
    AtomicBoolean closedEarly = new AtomicBoolean(false);
    AtomicInteger closes = new AtomicInteger();
    AtomicInteger timeoutSeconds = new AtomicInteger();
    ResultSet resultSet =
        (ResultSet)
            Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[] {ResultSet.class},
                (p, m, a) -> {
                  if (m.getName().equals(batched ? "getObject" : "next")) {
                    entered.countDown();
                    release.await();
                    exited.set(true);
                    return batched ? "late value" : true;
                  }
                  return null;
                });
    Statement statement =
        (Statement)
            Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[] {Statement.class},
                (p, m, a) -> {
                  if (m.getName().equals("setQueryTimeout")) timeoutSeconds.set((Integer) a[0]);
                  if (m.getName().equals("executeQuery")) {
                    if (!lazy) {
                      entered.countDown();
                      release.await();
                      exited.set(true);
                    }
                    return resultSet;
                  }
                  if (m.getName().equals("cancel")) {
                    cancelled.countDown();
                    if (unsupported) throw new SQLFeatureNotSupportedException();
                    release.countDown();
                  }
                  if (m.getName().equals("hashCode")) return System.identityHashCode(p);
                  if (m.getName().equals("equals")) return p == a[0];
                  return null;
                });
    Connection connection =
        (Connection)
            Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[] {Connection.class},
                (p, m, a) -> {
                  if (m.getName().equals("createStatement")) return statement;
                  if (m.getName().equals("close")) {
                    closedEarly.set(!exited.get());
                    closes.incrementAndGet();
                  }
                  return null;
                });
    ExecutorService pool = Executors.newCachedThreadPool();
    try {
      Future<?> work =
          pool.submit(
              () -> {
                try (RequestExecution.Scope ignored = execution.enter()) {
                  Connection wrapped = RequestJdbc.wrap(connection);
                  ResultSet rows = wrapped.createStatement().executeQuery("SELECT blocked");
                  if (batched) RequestJdbc.readRow(rows, row -> row.getObject(1));
                  else if (lazy) rows.next();
                  fail("A result after the deadline must not escape");
                } catch (PhysicalException | SQLException expected) {
                  assertTrue(expected.getMessage(), expected.getMessage().contains("timed out"));
                }
              });
      assertTrue(entered.await(2, TimeUnit.SECONDS));
      assertTrue(cancelled.await(2, TimeUnit.SECONDS));
      Future<?> drained = pool.submit(execution::awaitDrained);
      if (unsupported) {
        Thread.sleep(80);
        assertFalse(drained.isDone());
        assertFalse(work.isDone());
        assertEquals(0, closes.get());
        release.countDown();
      }
      work.get(2, TimeUnit.SECONDS);
      drained.get(2, TimeUnit.SECONDS);
      assertEquals(1, timeoutSeconds.get());
      assertEquals(1, closes.get());
      assertFalse(closedEarly.get());
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
  }

  @Test(timeout = 5000)
  public void lazyStreamCloseWaitsForTheReadAndRunsExactlyOnce() throws Exception {
    RequestContext context = new RequestContext();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicInteger closes = new AtomicInteger();
    RowStream stream = RequestRowStream.wrap(stream(closes, entered, release), context);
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
      context.getExecution().cancel("cancelled");
      Future<?> drained = pool.submit(context.getExecution()::awaitDrained);
      Thread.sleep(80);
      assertFalse(drained.isDone());
      assertEquals(0, closes.get());
      release.countDown();
      read.get(2, TimeUnit.SECONDS);
      drained.get(2, TimeUnit.SECONDS);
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

  @Test(timeout = 5000)
  public void nestedScopesRetainOuterAdmissionAndRestoreThePreviousRequest() throws Exception {
    RequestExecution previous = new RequestExecution();
    RequestExecution execution = new RequestExecution();
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try (RequestExecution.Scope prior = previous.enter()) {
      Future<?> drained;
      try (RequestExecution.Scope outer = execution.enter()) {
        try (RequestExecution.Scope nested = execution.enter()) {
          assertSame(execution, RequestExecution.current());
        }
        assertSame(execution, RequestExecution.current());
        execution.finish();
        CountDownLatch waiting = new CountDownLatch(1);
        drained =
            pool.submit(
                () -> {
                  waiting.countDown();
                  execution.awaitDrained();
                });
        assertTrue(waiting.await(1, TimeUnit.SECONDS));
        try {
          drained.get(80, TimeUnit.MILLISECONDS);
          fail("Closing a nested scope must not release the outer work");
        } catch (TimeoutException expected) {
          // The enclosing scope still owns the work.
        }
        execution.cancel("manual cancellation");
        try {
          execution.enter();
          fail("Nested work must observe cancellation");
        } catch (PhysicalException expected) {
          assertTrue(expected.getMessage().contains("manual cancellation"));
        }
      }
      assertSame(previous, RequestExecution.current());
      drained.get(1, TimeUnit.SECONDS);
    } finally {
      previous.finish();
      pool.shutdownNow();
    }
    assertNull(RequestExecution.current());
  }

  @Test(timeout = 5000)
  public void completedSqlDoesNotExpireWhileFollowingStagesRun() throws Exception {
    RequestExecution completed = new RequestExecution(80);
    try (RequestExecution.Scope ignored = completed.enter()) {
      completed.check();
    }
    completed.finish();
    Thread.sleep(150);
    completed.check();
    assertNull(completed.getCancellation());
  }
}
