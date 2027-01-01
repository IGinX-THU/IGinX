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
package cn.edu.tsinghua.iginx.integration.func.sql;

import static java.util.Arrays.asList;
import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.exception.SessionException;
import cn.edu.tsinghua.iginx.session.Session;
import cn.edu.tsinghua.iginx.session.SessionExecuteSqlResult;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Standalone regression for managed relational engines, including case-insensitive DM and OB. */
public class RelationalColumnMappingIT {
  private final String table =
      "variants" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
  private final Session session = newSession();

  private static Session newSession() {
    return new Session(
        SQLSessionIT.defaultTestHost,
        SQLSessionIT.defaultTestPort,
        SQLSessionIT.defaultTestUser,
        SQLSessionIT.defaultTestPass);
  }

  @BeforeEach
  public void open() throws SessionException {
    session.openSession();
  }

  @AfterEach
  public void close() throws SessionException {
    try {
      sql("DELETE FROM %s.*;");
    } finally {
      session.closeSession();
    }
  }

  private SessionExecuteSqlResult sql(String template) throws SessionException {
    String statement = String.format(template, table);
    SessionExecuteSqlResult result = session.executeSql(statement);
    String error = result.getParseErrorMsg();
    assertTrue(error == null || error.isEmpty(), statement + ": " + error);
    return result;
  }

  @Test
  public void sameBatchRetainsCaseInFiltersAggregatesAndDeletes() throws SessionException {
    sql("INSERT INTO %s(KEY,`key`,`KEY`,`keY`) VALUES (1,11,22,31),(2,12,21,32);");
    SessionExecuteSqlResult rows =
        sql("SELECT `keY`,KEY,`key`,`KEY` FROM %s WHERE key>0 ORDER BY `KEY`;");
    assertEquals(
        asList(table + ".keY", "key", table + ".key", table + ".KEY"), rows.getColumnList());
    assertEquals(asList(32L, 2L, 12L, 21L), rows.getDisplayRow(0));
    assertEquals(asList(31L, 1L, 11L, 22L), rows.getDisplayRow(1));
    assertArrayEquals(
        new long[] {2},
        sql("SELECT KEY FROM %s WHERE `key`=12 AND `KEY`=21 AND `keY`=32;").getKeys());
    sql("DELETE FROM %s.`KEY` WHERE KeY=2;");
    assertEquals(
        asList(asList(11L, 22L, 31L), asList(12L, null, 32L)),
        sql("SELECT `key`,`KEY`,`keY` FROM %s ORDER BY KEY;").getValues());
    assertEquals(
        asList(asList(2L, 1L, 2L)),
        sql("SELECT COUNT(`key`),COUNT(`KEY`),COUNT(`keY`) FROM %s;").getValues());
  }

  @Test
  public void incrementalColumnsReuseTheDictionaryWithoutExposingIt() throws SessionException {
    sql("INSERT INTO %s(KEY,`keY`) VALUES (7,31);");
    sql("INSERT INTO %s(KEY,`KEY`) VALUES (7,21);");
    sql("INSERT INTO %s(KEY,`key`) VALUES (7,11);");
    sql("INSERT INTO %s(KEY,abc,ABC) VALUES (7,41,51);");
    sql("INSERT INTO %s(KEY,`KEY`,`keY`,`key`,ABC,abc) VALUES (8,22,32,12,52,42);");
    assertEquals(
        asList(asList(11L, 21L, 31L, 41L, 51L), asList(12L, 22L, 32L, 42L, 52L)),
        sql("SELECT `key`,`KEY`,`keY`,abc,ABC FROM %s ORDER BY KEY;").getValues());
    List<String> paths = sql("SHOW COLUMNS;").getPaths();
    for (String name : asList("key", "KEY", "keY", "abc", "ABC")) {
      assertTrue(paths.contains(table + "." + name), paths.toString());
    }
    for (String path : paths) {
      String normalized = path.toLowerCase(Locale.ROOT);
      assertFalse(normalized.contains("igx$column$v1") || normalized.contains("igx$1$"), path);
    }
  }

  @Test
  public void conditionsOnOneTableKeepTheRowsMissingInAnother() throws SessionException {
    sql("INSERT INTO %s.d1(KEY,v) VALUES (0,10),(1,20),(2,30);");
    sql("INSERT INTO %s.d2(KEY,v) VALUES (1,200),(2,300),(3,400),(4,500);");
    sql("INSERT INTO %s.d3(KEY,v) VALUES (3,4000),(5,5000);");
    String columns = "SELECT d1.v,d2.v,d3.v FROM %s WHERE ";
    check(
        columns + "d2.v>200;",
        new long[] {2, 3, 4},
        row(30, 300, null),
        row(null, 400, 4000),
        row(null, 500, null));
    check(
        columns + "d2.v IN (200,500);",
        new long[] {1, 4},
        row(20, 200, null),
        row(null, 500, null));
    check(columns + "d3.v>0 AND KEY>3;", new long[] {5}, row(null, null, 5000));
    check(
        columns + "KEY=4 OR d1.v=10;",
        new long[] {0, 4},
        row(10, null, null),
        row(null, 500, null));
    check(columns + "d3.v>d2.v;", new long[] {3}, row(null, 400, 4000));
    assertEquals(
        asList(asList(2L, 4L, 4000L)),
        sql("SELECT COUNT(d1.v),COUNT(d2.v),SUM(d3.v) FROM %s WHERE d2.v>0;").getValues());
  }

  private static List<Object> row(Object... cells) {
    for (int i = 0; i < cells.length; i++) {
      if (cells[i] instanceof Integer) {
        cells[i] = ((Integer) cells[i]).longValue();
      }
    }
    return asList(cells);
  }

  @SafeVarargs
  private final void check(String template, long[] keys, List<Object>... rows)
      throws SessionException {
    SessionExecuteSqlResult result = sql(template);
    assertArrayEquals(keys, result.getKeys(), template);
    assertEquals(asList(rows), result.getValues(), template);
  }

  @Test
  public void sessionsMayCreateTheSameTableAndColumnAtOnce() throws Exception {
    int writers = 8;
    ExecutorService pool = Executors.newFixedThreadPool(writers);
    try {
      for (String column : asList("v", "w")) {
        CyclicBarrier start = new CyclicBarrier(writers);
        List<Future<Void>> results = new ArrayList<>();
        for (int i = 0; i < writers; i++) {
          String insert =
              String.format("INSERT INTO %s.shared(KEY,%s) VALUES (%d,1);", table, column, i);
          results.add(
              pool.submit(
                  () -> {
                    Session writer = newSession();
                    writer.openSession();
                    try {
                      start.await(1, TimeUnit.MINUTES);
                      writer.executeSql(insert);
                      return null;
                    } finally {
                      writer.closeSession();
                    }
                  }));
        }
        for (Future<Void> result : results) {
          result.get();
        }
      }
    } finally {
      pool.shutdownNow();
    }
    assertEquals(
        asList(asList(8L, 8L)), sql("SELECT COUNT(v),COUNT(w) FROM %s.shared;").getValues());
  }
}
