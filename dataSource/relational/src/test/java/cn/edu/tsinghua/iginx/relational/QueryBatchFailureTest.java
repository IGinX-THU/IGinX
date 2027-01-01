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

import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.relational.RelationalStorage.QueryBatch;
import cn.edu.tsinghua.iginx.relational.strategy.DatabaseStrategy;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

public class QueryBatchFailureTest {
  private final AtomicInteger closed = new AtomicInteger();
  private final SQLException failure = new SQLException("read failed");

  private static <T> T stub(Class<T> type, InvocationHandler handler) {
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
  }

  private QueryBatch batch() {
    DatabaseStrategy strategy =
        stub(
            DatabaseStrategy.class,
            (target, method, args) -> {
              assertEquals("getConnection", method.getName());
              return "offline".equals(args[0]) ? null : connection();
            });
    return new QueryBatch(strategy, null);
  }

  private Connection connection() {
    return stub(
        Connection.class,
        (target, method, args) -> {
          if ("close".equals(method.getName())) {
            closed.incrementAndGet();
            return null;
          }
          assertEquals("createStatement", method.getName());
          return stub(
              Statement.class,
              (statement, operation, parameters) -> {
                assertEquals("executeQuery", operation.getName());
                if ("fail".equals(parameters[0])) {
                  throw failure;
                }
                if ("missing".equals(parameters[0])) {
                  return null;
                }
                return stub(
                    ResultSet.class,
                    (rs, op, params) -> {
                      throw new AssertionError("Unexpected partial result access: " + op);
                    });
              });
        });
  }

  @Test
  public void laterFailureAbortsAllDatabases() {
    SQLException error =
        assertThrows(
            SQLException.class,
            () -> {
              try (QueryBatch batch = batch()) {
                batch.execute(batch.connect("a"), "a", "ok");
                batch.execute(batch.connect("b"), "b", "fail");
              }
            });
    assertSame(failure, error);
    assertEquals(2, closed.get());
  }

  @Test
  public void missingConnectionOrCursorIsNotAnEmptyResult() throws Exception {
    try (QueryBatch batch = batch()) {
      assertThrows(SQLException.class, () -> batch.connect("offline"));
    }
    try (QueryBatch batch = batch()) {
      Connection connection = batch.connect("a");
      assertThrows(SQLException.class, () -> batch.execute(connection, "a", "missing"));
    }
    assertEquals(1, closed.get());
  }

  @Test
  public void noMatchingTablesCanStillReturnAnEmptyStream() throws Exception {
    RowStream rows;
    try (QueryBatch batch = batch()) {
      batch.connect("a");
      rows = batch.finish(false, null, null, null, null, false).getRowStream();
    }
    try (RowStream stream = rows) {
      assertEquals(0, closed.get());
      assertFalse(stream.hasNext());
    }
    assertEquals(1, closed.get());
  }
}
