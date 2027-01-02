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

import cn.edu.tsinghua.iginx.relational.strategy.DatabaseStrategy;
import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientConnectionException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/** Retry only read-only metadata after a broken connection; never return false empty metadata. */
final class JdbcMetadataReader {
  private JdbcMetadataReader() {}

  @FunctionalInterface
  interface Read<T> {
    T apply(Connection connection) throws SQLException;
  }

  static <T> T read(DatabaseStrategy strategy, String database, Read<T> read) throws SQLException {
    SQLException first = null;
    for (int attempt = 0; attempt < 2; attempt++) {
      try (Connection connection = strategy.getConnection(database)) {
        if (connection == null) {
          throw new SQLTransientConnectionException(
              "Cannot connect to database " + database, "08001");
        }
        try {
          return read.apply(connection);
        } catch (SQLException error) {
          if (isConnectionFailure(error)) {
            // Evict before close() returns this connection to the pool. Other
            // healthy connections and in-flight queries must remain untouched.
            try {
              strategy.evictConnection(database, connection);
            } catch (SQLException evictionError) {
              error.addSuppressed(evictionError);
            }
          }
          throw error;
        }
      } catch (SQLException error) {
        if (first != null) error.addSuppressed(first);
        if (attempt != 0 || !isConnectionFailure(error)) throw error;
        first = error;
      }
    }
    throw new AssertionError("Unreachable metadata retry state");
  }

  private static boolean isConnectionFailure(SQLException error) {
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<Throwable, Boolean>());
    for (Throwable cause = error; cause != null && seen.add(cause); cause = cause.getCause()) {
      if (cause instanceof SQLRecoverableException
          || cause instanceof SQLTransientConnectionException
          || cause instanceof SQLNonTransientConnectionException
          || cause instanceof IOException) return true;
      if (cause instanceof SQLException) {
        String state = ((SQLException) cause).getSQLState();
        // PostgreSQL reports a session ended by the server (pg_terminate_backend, DROP DATABASE
        // ... WITH (FORCE), shutdown, crash) as 57P0x, not as 08xxx. 57014 is a cancelled query
        // on a healthy connection and must not match.
        if (state != null && (state.startsWith("08") || state.startsWith("57P0"))) return true;
      }
    }
    return false;
  }
}
