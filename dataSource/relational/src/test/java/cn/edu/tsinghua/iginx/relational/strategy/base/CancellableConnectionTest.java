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
package cn.edu.tsinghua.iginx.relational.strategy.base;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.SqlControl;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

public class CancellableConnectionTest {
  @Test
  public void ordinaryConnectionsBypassCancellation() {
    Connection connection =
        (Connection)
            Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[] {Connection.class},
                (self, method, arguments) -> null);
    assertSame(connection, CancellableConnection.wrap(connection));
  }

  @Test
  @Timeout(value = 5, threadMode = SEPARATE_THREAD)
  public void activeJdbcCancellationClosesTheConnectionAfterExecuteExits() throws Exception {
    exerciseJdbc(false, false);
  }

  @Test
  @Timeout(value = 5, threadMode = SEPARATE_THREAD)
  public void unsupportedJdbcCancellationRetainsPendingOwnershipAndPoolLease() throws Exception {
    exerciseJdbc(true, false);
  }

  @Test
  @Timeout(value = 5, threadMode = SEPARATE_THREAD)
  public void deadlineCancelsLazyJdbcReadsAndDiscardsTheLateRow() throws Exception {
    exerciseJdbc(false, true);
  }

  private void exerciseJdbc(boolean unsupported, boolean lazy) throws Exception {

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
                  if (m.getName().equals("next")) {
                    entered.countDown();
                    release.await();
                    exited.set(true);
                    return true;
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
    SqlControl execution = new SqlControl(700);
    ExecutorService pool = Executors.newCachedThreadPool();
    try {
      Future<?> work =
          pool.submit(
              () -> {
                try (SqlControl.Scope ignored = execution.enter()) {
                  Connection wrapped = CancellableConnection.wrap(connection);
                  ResultSet rows = wrapped.createStatement().executeQuery("SELECT blocked");
                  if (lazy) rows.next();
                  fail("A result after the deadline must not escape");
                } catch (PhysicalException | SQLException expected) {
                  assertTrue(expected.getMessage().contains("timed out"), expected.getMessage());
                }
              });
      assertTrue(entered.await(2, TimeUnit.SECONDS));
      assertTrue(cancelled.await(2, TimeUnit.SECONDS));

      if (unsupported) {
        assertTrue(execution.hasPendingWork());
        assertFalse(work.isDone());
        assertEquals(0, closes.get());
        release.countDown();
      }
      work.get(2, TimeUnit.SECONDS);
      assertTrue(execution.awaitCleanup(2000));
      assertEquals(1, timeoutSeconds.get());
      assertEquals(1, closes.get());
      assertFalse(closedEarly.get());
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
  }
}
