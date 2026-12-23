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
 * You should have received a copy of the GNU Lesser General Public
 * License along with this program; if not, write to the Free Software Foundation,
 * Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301, USA.
 */
package cn.edu.tsinghua.iginx.integration.func.sql;

import static java.util.Arrays.asList;
import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.exception.SessionException;
import cn.edu.tsinghua.iginx.session.Session;
import cn.edu.tsinghua.iginx.session.SessionExecuteSqlResult;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/** Standalone regression for managed relational engines, including case-insensitive DM and OB. */
public class RelationalColumnMappingIT {
  private final String table =
      "variants" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
  private final Session session =
      new Session(
          SQLSessionIT.defaultTestHost,
          SQLSessionIT.defaultTestPort,
          SQLSessionIT.defaultTestUser,
          SQLSessionIT.defaultTestPass);

  @Before
  public void open() throws SessionException {
    session.openSession();
  }

  @After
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
    assertTrue(statement + ": " + error, error == null || error.isEmpty());
    return result;
  }

  @Test
  public void sameBatchRetainsCaseInFiltersAggregatesAndDeletes() throws SessionException {
    sql("INSERT INTO %s(KEY,`key`,`KEY`,`keY`) VALUES (1,11,22,31),(2,12,21,32);");
    SessionExecuteSqlResult rows =
        sql("SELECT `keY`,KEY,`key`,`KEY`,kEy FROM %s WHERE key>0 ORDER BY `KEY`;");
    assertEquals(
        asList(table + ".`keY`", "key", table + ".`key`", table + ".`KEY`", "key"),
        rows.getColumnList());
    assertEquals(asList(32L, 2L, 12L, 21L, 2L), rows.getDisplayRow(0));
    assertEquals(asList(31L, 1L, 11L, 22L, 1L), rows.getDisplayRow(1));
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
      assertTrue(paths.toString(), paths.contains(table + "." + name));
    }
    for (String path : paths) {
      String normalized = path.toLowerCase(Locale.ROOT);
      assertFalse(path, normalized.contains("igx$column$v1") || normalized.contains("igx$1$"));
    }
  }
}
