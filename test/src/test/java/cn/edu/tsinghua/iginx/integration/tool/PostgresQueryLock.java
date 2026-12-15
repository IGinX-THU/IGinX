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
package cn.edu.tsinghua.iginx.integration.tool;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Holds actual test-table locks and observes the blocked server backend through pg_stat_activity.
 */
public final class PostgresQueryLock implements AutoCloseable {
  private final Connection observer;
  private final List<Connection> locks = new ArrayList<>();
  private final List<Integer> holders = new ArrayList<>();

  public PostgresQueryLock() throws Exception {
    observer = connect("postgres");
    boolean ready = false;
    try {
      List<String> databases = new ArrayList<>();
      try (Statement statement = observer.createStatement();
          ResultSet rows =
              statement.executeQuery(
                  "SELECT datname FROM pg_database WHERE datallowconn AND datname ~ '^unit[0-9]+$'")) {
        while (rows.next()) databases.add(rows.getString(1));
      }
      int tableCount = 0;
      for (String database : databases) {
        Connection connection = connect(database);
        locks.add(connection);
        connection.setAutoCommit(false);
        List<String> tables = new ArrayList<>();
        try (ResultSet rows =
            connection.getMetaData().getTables(null, "public", "us.d1%", new String[] {"TABLE"})) {
          while (rows.next()) {
            String table = rows.getString("TABLE_NAME");
            if (table.equals("us.d1") || table.startsWith("us.d1_")) tables.add(table);
          }
        }
        try (Statement statement = connection.createStatement()) {
          statement.setQueryTimeout(10);
          for (String table : tables) {
            statement.execute(
                "LOCK TABLE public.\""
                    + table.replace("\"", "\"\"")
                    + "\" IN ACCESS EXCLUSIVE MODE");
            tableCount++;
          }
          try (ResultSet rows = statement.executeQuery("SELECT pg_backend_pid()")) {
            if (rows.next()) holders.add(rows.getInt(1));
          }
        }
      }
      if (tableCount == 0)
        throw new IllegalStateException("No physical IGinX test tables found to lock");
      ready = true;
    } finally {
      if (!ready) close();
    }
  }

  private static Connection connect(String database) throws Exception {
    return DriverManager.getConnection(
        "jdbc:postgresql://127.0.0.1:"
            + Integer.getInteger("iginx.test.postgres.port", 5432)
            + "/"
            + database,
        System.getProperty("iginx.test.postgres.user", "postgres"),
        System.getProperty(
            "iginx.test.postgres.password",
            System.getenv().getOrDefault("IGINX_TEST_PG_PASSWORD", "postgres")));
  }

  public int awaitBlockedQuery(long timeoutMillis) throws Exception {
    long began = System.nanoTime();
    String pids = holders.stream().map(String::valueOf).collect(Collectors.joining(","));
    String sql =
        "SELECT pid FROM pg_stat_activity WHERE state='active' AND wait_event_type='Lock' "
            + "AND ARRAY["
            + pids
            + "]::integer[] && pg_blocking_pids(pid)";
    while (TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began) < timeoutMillis) {
      try (Statement statement = observer.createStatement();
          ResultSet rows = statement.executeQuery(sql)) {
        if (rows.next()) return rows.getInt(1);
      }
      Thread.sleep(25);
    }
    throw new AssertionError("The IGinX backend never blocked on the held test-table lock");
  }

  public boolean isBlocked(int pid) throws Exception {
    try (PreparedStatement statement =
        observer.prepareStatement(
            "SELECT state='active' AND wait_event_type='Lock' FROM pg_stat_activity WHERE pid=?")) {
      statement.setInt(1, pid);
      try (ResultSet rows = statement.executeQuery()) {
        return rows.next() && rows.getBoolean(1);
      }
    }
  }

  public boolean isActive(int pid) throws Exception {
    try (PreparedStatement statement =
        observer.prepareStatement("SELECT state='active' FROM pg_stat_activity WHERE pid=?")) {
      statement.setInt(1, pid);
      try (ResultSet rows = statement.executeQuery()) {
        return rows.next() && rows.getBoolean(1);
      }
    }
  }

  public void release() throws Exception {
    Exception failure = null;
    for (Connection connection : locks) {
      try {
        connection.rollback();
      } catch (Exception error) {
        failure = error;
      } finally {
        connection.close();
      }
    }
    locks.clear();
    if (failure != null) throw failure;
  }

  @Override
  public void close() throws Exception {
    try {
      release();
    } finally {
      observer.close();
    }
  }
}
