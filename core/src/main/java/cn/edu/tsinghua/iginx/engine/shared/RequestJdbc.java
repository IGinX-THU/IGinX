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

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLTimeoutException;
import java.sql.Statement;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Request-owned JDBC handles; a connection is never returned to its pool during an active call. */
public final class RequestJdbc {
  private static final Logger LOGGER = LoggerFactory.getLogger(RequestJdbc.class);
  private final Connection connection;
  private final RequestExecution execution;
  private final Object operationLock = new Object();
  private final Object cancellationLock = new Object();
  private final Set<Statement> statements =
      Collections.newSetFromMap(new ConcurrentHashMap<Statement, Boolean>());
  private final RequestExecution.Registration registration;
  private final Connection proxy;
  private volatile boolean closed;

  private RequestJdbc(Connection connection, RequestExecution execution) {
    this.connection = connection;
    this.execution = execution;
    proxy = (Connection) proxy(connection, Connection.class);
    synchronized (cancellationLock) {
      registration = execution.register(this::cancelAndClose);
    }
  }

  public static Connection wrap(Connection connection) {
    RequestExecution execution = RequestExecution.current();
    return connection == null || execution == null
        ? connection
        : new RequestJdbc(connection, execution).proxy;
  }

  private interface LeaseControl {
    void discard(Consumer<Connection> discard) throws SQLException;
  }

  @FunctionalInterface
  public interface RowReader<T> {
    T read(ResultSet rows) throws SQLException;
  }

  private interface RowReadControl {
    Object read(RowReader<?> reader) throws SQLException;
  }

  /** Read one row under its lease; the reader must not retain the raw ResultSet. */
  public static <T> T readRow(ResultSet rows, RowReader<T> reader) throws SQLException {
    if (rows instanceof RowReadControl) {
      @SuppressWarnings("unchecked")
      T value = (T) ((RowReadControl) rows).read(reader);
      return value;
    }
    return reader.read(rows);
  }

  /** Retire this lease while serializing with cancellation and return to its pool. */
  public static void discard(Connection connection, Consumer<Connection> discard)
      throws SQLException {
    if (connection instanceof LeaseControl) {
      ((LeaseControl) connection).discard(discard);
    } else {
      discard.accept(connection);
    }
  }

  private Object proxy(Object target, Class<?> type) {
    return Proxy.newProxyInstance(
        RequestJdbc.class.getClassLoader(),
        type == Connection.class
            ? new Class<?>[] {type, LeaseControl.class}
            : type == ResultSet.class
                ? new Class<?>[] {type, RowReadControl.class}
                : new Class<?>[] {type},
        (self, method, args) -> invoke(self, target, method, args));
  }

  private Object invoke(Object self, Object target, Method method, Object[] args) throws Throwable {
    if (method.getDeclaringClass() == RowReadControl.class) {
      synchronized (operationLock) {
        check();
        Object value = ((RowReader<?>) args[0]).read((ResultSet) target);
        check();
        return value;
      }
    }
    if (method.getDeclaringClass() == LeaseControl.class) {
      @SuppressWarnings("unchecked")
      Consumer<Connection> discard = (Consumer<Connection>) args[0];
      close(discard);
      return null;
    }
    String name = method.getName();
    if (method.getDeclaringClass() == Object.class) {
      if (name.equals("equals")) return self == args[0];
      if (name.equals("hashCode")) return System.identityHashCode(self);
      return "RequestJdbc(" + target + ")";
    }
    if (name.equals("getConnection")) return proxy;
    if (target == connection && name.equals("close")) {
      close();
      return null;
    }
    synchronized (operationLock) {
      // Closing and inspecting a closed handle must remain possible after cancellation.
      boolean cleanup = name.equals("close") || name.equals("isClosed");
      if (!cleanup) check();
      if (target instanceof Statement && name.startsWith("execute")) {
        long remaining = execution.remainingMillis();
        if (remaining > 0) {
          int seconds = (int) Math.min(Integer.MAX_VALUE, 1 + (remaining - 1) / 1000);
          try {
            ((Statement) target).setQueryTimeout(seconds);
          } catch (SQLFeatureNotSupportedException | UnsupportedOperationException ignored) {
            // Cancellation still retains ownership until the driver's call actually returns.
          }
        }
      }
      Object value;
      try {
        value = method.invoke(target, args);
      } catch (InvocationTargetException error) {
        throw error.getCause();
      }
      if (value instanceof CallableStatement) {
        statements.add((Statement) value);
        value = proxy(value, CallableStatement.class);
      } else if (value instanceof PreparedStatement) {
        statements.add((Statement) value);
        value = proxy(value, PreparedStatement.class);
      } else if (value instanceof Statement) {
        statements.add((Statement) value);
        value = proxy(value, Statement.class);
      } else if (value instanceof ResultSet) {
        value = proxy(value, ResultSet.class);
      } else if (value instanceof DatabaseMetaData) {
        value = proxy(value, DatabaseMetaData.class);
      }
      if (target instanceof Statement && name.equals("close")) statements.remove(target);
      if (!cleanup) check();
      return value;
    }
  }

  private void check() throws SQLException {
    String reason = execution.getCancellation();
    if (reason != null) throw new SQLTimeoutException(reason);
    if (closed) throw new SQLException("Request connection is closed.");
  }

  private void cancelAndClose() {
    // Serialize cancellation with pool return, but never with the blocking driver's execute/next.
    synchronized (cancellationLock) {
      if (closed) return;
      for (Statement statement : statements) {
        try {
          statement.cancel();
        } catch (SQLException | UnsupportedOperationException error) {
          LOGGER.debug("Driver could not actively cancel a statement", error);
        }
      }
      try {
        close();
      } catch (SQLException error) {
        LOGGER.warn("Cannot close cancelled JDBC request", error);
      }
    }
  }

  private void close() throws SQLException {
    close(null);
  }

  private void close(Consumer<Connection> discard) throws SQLException {
    synchronized (cancellationLock) {
      synchronized (operationLock) {
        if (closed) return;
        closed = true;
        try {
          if (discard != null) discard.accept(connection);
        } finally {
          try {
            connection.close();
          } finally {
            statements.clear();
            registration.close();
          }
        }
      }
    }
  }
}
