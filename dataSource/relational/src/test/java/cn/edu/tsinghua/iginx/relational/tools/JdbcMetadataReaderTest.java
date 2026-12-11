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
package cn.edu.tsinghua.iginx.relational.tools;

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.shared.RequestExecution;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.relational.meta.JDBCMeta;
import cn.edu.tsinghua.iginx.relational.strategy.base.AbstractDatabaseStrategy;
import cn.edu.tsinghua.iginx.relational.strategy.impl.MySQLPGDatabaseStrategy;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.io.EOFException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import java.sql.SQLTimeoutException;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.Test;

public class JdbcMetadataReaderTest {
  @Test
  public void replacesDriverOwnedMetadataConnectionWithoutClosingAnotherLease() throws Exception {
    RequestExecution execution = new RequestExecution();
    try (Fixture fixture = new Fixture();
        RequestExecution.Scope ignored = execution.enter();
        Connection healthy = fixture.strategy.getConnection("app")) {
      fixture.failNext.set(true);
      String column =
          JdbcMetadataReader.read(fixture.strategy, "app", JdbcMetadataReaderTest::column);
      assertNotEquals("column-" + fixture.failedConnection.get(), column);
      assertEquals(3, fixture.borrows.get()); // Healthy lease, failed metadata lease, replacement.
      assertEquals(1, fixture.evictions.get());
      assertFalse(healthy.isClosed());
      assertTrue(healthy.isValid(1));
    } finally {
      execution.finish();
    }
    execution.awaitDrained();
  }

  @Test
  public void doesNotRetryQueryErrorsOrQueryTimeouts() throws Exception {
    for (SQLException failure :
        new SQLException[] {
          new SQLSyntaxErrorException("invalid metadata query", "42000"),
          new SQLTimeoutException("query budget expired", "57014")
        }) {
      try (Fixture fixture = new Fixture()) {
        try {
          JdbcMetadataReader.read(
              fixture.strategy,
              "app",
              connection -> {
                throw failure;
              });
          fail("Expected the original SQL failure");
        } catch (SQLException actual) {
          assertSame(failure, actual);
        }
        assertEquals(1, fixture.borrows.get());
        assertEquals(0, fixture.evictions.get());
      }
    }
  }

  @Test
  public void stopsAfterOneReplacementWhenTransportRemainsUnavailable() throws Exception {
    try (Fixture fixture = new Fixture()) {
      SQLException failure = new SQLException("connection lost", "08006", new EOFException());
      try {
        JdbcMetadataReader.read(
            fixture.strategy,
            "app",
            connection -> {
              throw failure;
            });
        fail("Expected the second connection failure");
      } catch (SQLException actual) {
        assertSame(failure, actual);
      }
      assertEquals(2, fixture.borrows.get());
      assertEquals(2, fixture.evictions.get());
    }
  }

  @Test
  public void cancelledRequestDoesNotBorrowAReplacement() throws Exception {
    RequestExecution execution = new RequestExecution();
    try (Fixture fixture = new Fixture();
        RequestExecution.Scope ignored = execution.enter()) {
      try {
        JdbcMetadataReader.read(
            fixture.strategy,
            "app",
            connection -> {
              execution.cancel("cancelled during metadata read");
              throw new SQLException("transport closed", "08006", new EOFException());
            });
        fail("Expected cancellation before the replacement lease");
      } catch (SQLTimeoutException expected) {
        assertTrue(expected.getMessage().contains("cancelled during metadata read"));
      }
      assertEquals(1, fixture.borrows.get());
    } finally {
      execution.finish();
    }
    execution.awaitDrained();
  }

  private static String column(Connection connection) throws SQLException {
    try (ResultSet result = connection.getMetaData().getColumns(null, "app", "t", "c")) {
      assertTrue(result.next());
      return result.getString("COLUMN_NAME");
    }
  }

  @Test
  public void returnedLeaseCannotEvictTheNextBorrower() throws Exception {
    RequestExecution execution = new RequestExecution();
    try (Fixture fixture = new Fixture();
        RequestExecution.Scope ignored = execution.enter()) {
      Connection oldLease = fixture.strategy.getConnection("app");
      oldLease.close();
      try (Connection nextLease = fixture.strategy.getConnection("app")) {
        fixture.strategy.evictConnection("app", oldLease);
        assertEquals(0, fixture.evictions.get());
        assertTrue(nextLease.isValid(1));
        assertNotNull(column(nextLease));
      }
    } finally {
      execution.finish();
    }
    execution.awaitDrained();
  }

  private static final class Fixture implements AutoCloseable {
    private final AtomicInteger borrows = new AtomicInteger();
    private final AtomicInteger evictions = new AtomicInteger();
    private final AtomicInteger physicalConnections = new AtomicInteger();
    private final AtomicInteger failedConnection = new AtomicInteger();
    private final AtomicBoolean failNext = new AtomicBoolean();
    private final HikariDataSource pool;
    private final MySQLPGDatabaseStrategy strategy;

    private Fixture() throws Exception {
      HikariConfig config = new HikariConfig();
      config.setMinimumIdle(1);
      config.setMaximumPoolSize(2);
      config.setConnectionTimeout(2000);
      config.setDataSource(
          (DataSource)
              Proxy.newProxyInstance(
                  getClass().getClassLoader(),
                  new Class<?>[] {DataSource.class},
                  (self, method, args) ->
                      method.getName().equals("getConnection")
                          ? connection()
                          : defaultValue(method.getReturnType())));
      pool =
          new HikariDataSource(config) {
            @Override
            public void evictConnection(Connection connection) {
              evictions.incrementAndGet();
              super.evictConnection(connection);
            }
          };

      Properties properties = new Properties();
      for (String resource :
          new String[] {"default-meta.properties", "postgresql-meta.properties"}) {
        try (InputStream stream = getClass().getClassLoader().getResourceAsStream(resource)) {
          assertNotNull(resource, stream);
          properties.load(stream);
        }
      }
      StorageEngineMeta meta =
          new StorageEngineMeta(
              0,
              "127.0.0.1",
              1,
              Collections.singletonMap("engine", "postgresql"),
              StorageEngineType.relational,
              0);
      JDBCMeta relationalMeta = new JDBCMeta(meta, properties);
      relationalMeta.setSupportCreateDatabase(false);
      strategy =
          new MySQLPGDatabaseStrategy(relationalMeta, meta) {
            @Override
            public Connection getConnection(String database) {
              borrows.incrementAndGet();
              return super.getConnection(database);
            }
          };
      Field pools = AbstractDatabaseStrategy.class.getDeclaredField("connectionPoolMap");
      pools.setAccessible(true);
      @SuppressWarnings("unchecked")
      Map<String, HikariDataSource> connections =
          (Map<String, HikariDataSource>) pools.get(strategy);
      connections.put("app", pool);
    }

    private Connection connection() {
      int id = physicalConnections.incrementAndGet();
      AtomicBoolean closed = new AtomicBoolean();
      AtomicBoolean broken = new AtomicBoolean();
      DatabaseMetaData metadata =
          (DatabaseMetaData)
              Proxy.newProxyInstance(
                  getClass().getClassLoader(),
                  new Class<?>[] {DatabaseMetaData.class},
                  (self, method, args) -> {
                    if (!method.getName().equals("getColumns"))
                      return defaultValue(method.getReturnType());
                    if (failNext.getAndSet(false)) {
                      failedConnection.set(id);
                      broken.set(true);
                    }
                    if (broken.get())
                      throw new SQLException("metadata transport lost", null, new EOFException());
                    AtomicBoolean first = new AtomicBoolean(true);
                    return Proxy.newProxyInstance(
                        getClass().getClassLoader(),
                        new Class<?>[] {ResultSet.class},
                        (result, operation, values) -> {
                          if (operation.getName().equals("next")) return first.getAndSet(false);
                          if (operation.getName().equals("getString")) return "column-" + id;
                          return defaultValue(operation.getReturnType());
                        });
                  });
      return (Connection)
          Proxy.newProxyInstance(
              getClass().getClassLoader(),
              new Class<?>[] {Connection.class},
              (self, method, args) -> {
                switch (method.getName()) {
                  case "getMetaData":
                    return metadata;
                  case "getAutoCommit":
                    return true;
                  case "getTransactionIsolation":
                    return Connection.TRANSACTION_READ_COMMITTED;
                  case "getCatalog":
                  case "getSchema":
                    return "app";
                  case "isValid":
                    return !closed.get();
                  case "isClosed":
                    return closed.get();
                  case "close":
                    closed.set(true);
                    return null;
                  case "toString":
                    return "metadata-connection-" + id;
                  case "equals":
                    return self == args[0];
                  case "hashCode":
                    return System.identityHashCode(self);
                  default:
                    return defaultValue(method.getReturnType());
                }
              });
    }

    @Override
    public void close() {
      pool.close();
    }
  }

  private static Object defaultValue(Class<?> type) {
    if (type == boolean.class) return false;
    if (type == int.class) return 0;
    if (type == long.class) return 0L;
    return null;
  }
}
