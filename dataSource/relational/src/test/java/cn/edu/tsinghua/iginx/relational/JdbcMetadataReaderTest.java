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
package cn.edu.tsinghua.iginx.relational;

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.relational.strategy.DatabaseStrategy;
import java.io.EOFException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

public class JdbcMetadataReaderTest {
  private final AtomicInteger opened = new AtomicInteger();
  private final AtomicInteger closed = new AtomicInteger();
  private final AtomicInteger evicted = new AtomicInteger();

  private DatabaseStrategy strategy() {
    return (DatabaseStrategy)
        Proxy.newProxyInstance(
            DatabaseStrategy.class.getClassLoader(),
            new Class<?>[] {DatabaseStrategy.class},
            (proxy, method, args) -> {
              if (method.getName().equals("getConnection")) {
                opened.incrementAndGet();
                return Proxy.newProxyInstance(
                    Connection.class.getClassLoader(),
                    new Class<?>[] {Connection.class},
                    (connection, operation, parameters) -> {
                      if (operation.getName().equals("close")) {
                        closed.incrementAndGet();
                        return null;
                      }
                      throw new AssertionError(
                          "Unexpected connection operation " + operation.getName());
                    });
              }
              if (method.getName().equals("evictConnection")) {
                assertEquals(
                    opened.get() - 1, closed.get(), "Evict before returning the connection");
                evicted.incrementAndGet();
                return null;
              }
              throw new AssertionError("Unexpected strategy operation " + method.getName());
            });
  }

  @Test
  public void jdbcConnectionFailureIsRetriedOnANewConnection() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    assertEquals(
        Collections.singletonList("status2"),
        JdbcMetadataReader.read(
            strategy(),
            "db",
            c -> {
              if (calls.incrementAndGet() == 1) throw new SQLException("connection lost", "08006");
              return Collections.singletonList("status2");
            }));
    assertEquals(2, opened.get());
    assertEquals(2, closed.get());
    assertEquals(1, evicted.get());
  }

  @Test
  public void driverEofWithoutSqlStateIsRetried() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    assertEquals(
        "fresh metadata",
        JdbcMetadataReader.read(
            strategy(),
            "db",
            c -> {
              if (calls.incrementAndGet() == 1)
                throw new SQLException("Communication error", new EOFException());
              return "fresh metadata";
            }));
    assertEquals(2, calls.get());
    assertEquals(1, evicted.get());
  }

  @Test
  public void sessionTerminatedByPostgresqlIsRetriedOnANewConnection() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    assertEquals(
        "fresh metadata",
        JdbcMetadataReader.read(
            strategy(),
            "db",
            c -> {
              if (calls.incrementAndGet() == 1)
                throw new SQLException(
                    "FATAL: terminating connection due to administrator command", "57P01");
              return "fresh metadata";
            }));
    assertEquals(2, calls.get());
    assertEquals(2, closed.get());
    assertEquals(1, evicted.get());
  }

  @Test
  public void cancelledQueryIsNotTreatedAsABrokenConnection() {
    SQLException original =
        new SQLException("ERROR: canceling statement due to user request", "57014");
    assertSame(
        original,
        assertThrows(
            SQLException.class,
            () ->
                JdbcMetadataReader.read(
                    strategy(),
                    "db",
                    c -> {
                      throw original;
                    })));
    assertEquals(1, opened.get());
    assertEquals(0, evicted.get());
  }

  @Test
  public void persistentFailureIsReportedWithBothCauses() {
    SQLException error =
        assertThrows(
            SQLException.class,
            () ->
                JdbcMetadataReader.read(
                    strategy(),
                    "db",
                    c -> {
                      throw new SQLException("connection lost", "08006");
                    }));
    assertEquals(2, opened.get());
    assertEquals(2, closed.get());
    assertEquals(2, evicted.get());
    assertEquals(1, error.getSuppressed().length);
  }

  @Test
  public void nonConnectionErrorsAreNeverRetriedOrHidden() {
    SQLException original = new SQLException("permission denied", "42501");
    assertSame(
        original,
        assertThrows(
            SQLException.class,
            () ->
                JdbcMetadataReader.read(
                    strategy(),
                    "db",
                    c -> {
                      throw original;
                    })));
    assertEquals(1, opened.get());
    assertEquals(1, closed.get());
    assertEquals(0, evicted.get());
  }

  @Test
  public void genuinelyEmptyMetadataIsNotTreatedAsAFailure() throws Exception {
    assertEquals(
        Collections.emptyList(),
        JdbcMetadataReader.read(strategy(), "db", c -> Collections.emptyList()));
    assertEquals(1, opened.get());
    assertEquals(1, closed.get());
    assertEquals(0, evicted.get());
  }

  @Test
  public void failedPartialReadDoesNotLeakRowsIntoRetry() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    assertEquals(
        Collections.singletonList("complete"),
        JdbcMetadataReader.read(
            strategy(),
            "db",
            c -> {
              java.util.List<String> rows = new java.util.ArrayList<>();
              if (calls.incrementAndGet() == 1) {
                rows.add("partial");
                throw new SQLException("Communication error", new EOFException());
              }
              rows.add("complete");
              return rows;
            }));
  }
}
