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

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.RequestExecution;
import cn.edu.tsinghua.iginx.relational.strategy.DatabaseStrategy;
import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Retries an idempotent metadata read once after replacing a broken JDBC connection. */
public final class JdbcMetadataReader {
  private static final Logger LOGGER = LoggerFactory.getLogger(JdbcMetadataReader.class);

  private JdbcMetadataReader() {}

  @FunctionalInterface
  public interface Read<T> {
    T execute(Connection connection) throws SQLException;
  }

  public static <T> T read(DatabaseStrategy strategy, String database, Read<T> read)
      throws SQLException {
    for (int attempt = 0; ; attempt++) {
      RequestExecution execution = RequestExecution.current();
      if (execution != null) {
        try {
          execution.check();
        } catch (PhysicalException error) {
          throw new SQLTimeoutException(error.getMessage(), error);
        }
      }
      try (Connection connection = strategy.getConnection(database)) {
        if (connection == null) throw new SQLException("Cannot connect to database " + database);
        try {
          return read.execute(connection);
        } catch (SQLException error) {
          if (!isDisconnected(error)) throw error;
          // Metadata objects can be driver-owned, so their exceptions bypass Hikari's
          // statement proxy. Evict the failed lease before it can be borrowed again.
          strategy.evictConnection(database, connection);
          if (attempt != 0) throw error;
          LOGGER.warn(
              "Retrying metadata read for database {} after connection loss", database, error);
        }
      }
    }
  }

  private static boolean isDisconnected(SQLException error) {
    if (error instanceof SQLTimeoutException) return false;
    if (error instanceof SQLRecoverableException
        || (error.getSQLState() != null && error.getSQLState().startsWith("08"))) return true;
    for (Throwable cause = error.getCause(); cause != null; cause = cause.getCause()) {
      if (cause instanceof IOException) return true;
    }
    return false;
  }
}
