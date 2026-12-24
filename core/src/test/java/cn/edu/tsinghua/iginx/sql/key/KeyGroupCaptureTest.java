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
package cn.edu.tsinghua.iginx.sql.key;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.sql.SqlLexer;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.Arrays;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.junit.Test;

/** Grouping rules belong to the scope that owns each captured slot. */
public class KeyGroupCaptureTest {
  private static final String OUTER = " FROM (SELECT KEY,KEY AS id,g AS g FROM a) AS x";

  private static Table query(String sql) {
    SqlLexer lexer = new SqlLexer(CharStreams.fromString(sql + ";"));
    SqlParser parser = new SqlParser(new CommonTokenStream(lexer));
    SqlParser.SelectStatementContext statement =
        (SqlParser.SelectStatementContext) parser.sqlStatement().statement();
    assertEquals(sql, 0, parser.getNumberOfSyntaxErrors());
    return KeyQuery.compile(statement)
        .execute(
            (path, tags) -> {
              Header header =
                  new Header(
                      Field.KEY,
                      Arrays.asList(
                          new Field(path + ".g", DataType.LONG),
                          new Field(path + ".KEY", DataType.LONG)));
              long first = path.equals("a") ? 1L : 7L;
              return new Table(
                  header,
                  Arrays.asList(
                      new Row(header, first, new Object[] {5L, first * 10}),
                      new Row(header, first + 1, new Object[] {5L, (first + 1) * 10})));
            });
  }

  private static void single(String sql, Object... values) {
    Table table = query(sql);
    assertFalse(sql, table.getHeader().hasKey());
    assertEquals(sql, 1, table.getRowSize());
    assertArrayEquals(sql, values, table.getRow(0).getValues());
  }

  @Test
  public void postGroupQueriesCannotReadAnArbitrarySample() {
    for (String sql :
        Arrays.asList(
            "SELECT x.g,(SELECT x.id) AS k" + OUTER + " GROUP BY x.g",
            "SELECT (SELECT x.id)" + OUTER + " GROUP BY x.id%2",
            "SELECT MAX(KEY),(SELECT x.id) AS k" + OUTER + " WHERE KEY<0",
            "SELECT MAX(KEY),(SELECT MAX(x.id) FROM b) AS n" + OUTER,
            "SELECT x.g" + OUTER + " GROUP BY x.g HAVING EXISTS (SELECT x.id)",
            "SELECT x.g" + OUTER + " GROUP BY x.g ORDER BY (SELECT x.id)",
            "SELECT x.g,(SELECT (SELECT x.id)) AS k" + OUTER + " GROUP BY x.g",
            "SELECT SUM((SELECT x.id)),(SELECT x.id) AS k" + OUTER,
            "SELECT (SELECT x.id)" + OUTER + " GROUP BY KEY")) {
      SQLParserException error = assertThrows(sql, SQLParserException.class, () -> query(sql));
      assertTrue(
          sql + ": " + error.getMessage(),
          error.getMessage().contains("GROUP BY does not include the expression x.id"));
    }
    SQLParserException ungrouped =
        assertThrows(SQLParserException.class, () -> query("SELECT KEY FROM a GROUP BY KEY%2"));
    assertTrue(ungrouped.getMessage().contains("KEY must be grouped or aggregated."));
    assertThrows(
        SQLParserException.class, () -> query("SELECT MAX(KEY),(SELECT x.g) AS n FROM a AS x"));
  }

  @Test
  public void childKeysDoNotRequireAnOuterGroupingKey() {
    single("SELECT MAX(KEY),(SELECT MAX(KEY) FROM b) AS n FROM a", 2L, 8L);
    single("SELECT MAX(KEY),(SELECT MAX(KEY) FROM b AS x)+1 AS n FROM a AS x", 2L, 9L);
    single("SELECT MAX(KEY),(SELECT MAX(x.KEY) FROM b AS x)+1 AS n FROM a AS x", 2L, 81L);
    assertThrows(SQLParserException.class, () -> query("SELECT KEY,(SELECT KEY) FROM a"));
    single("SELECT MAX(KEY),(SELECT MAX(KEY) FROM b) AS n FROM a WHERE KEY<0", null, 8L);
    single("SELECT x.g,(SELECT x.g) AS k FROM a AS x GROUP BY x.g", 5L, 5L);
    single("SELECT (SELECT x.id) AS k" + OUTER + " WHERE KEY=2 GROUP BY x.id", 2L);
    single("SELECT (SELECT x.KEY) AS k FROM a AS x WHERE KEY=2 GROUP BY x.`KEY`", 20L);
  }

  @Test
  public void filtersAndAggregateArgumentsCaptureSamplesBeforeGrouping() {
    single("SELECT MAX(KEY)" + OUTER + " WHERE EXISTS (SELECT x.id)", 2L);
    single("SELECT x.g,SUM((SELECT x.id)) AS s" + OUTER + " GROUP BY x.g", 5L, 3L);
    single("SELECT SUM((SELECT KEY FROM b ORDER BY x.id, KEY LIMIT 1))" + OUTER, 14L);
    single("SELECT x.g,SUM((SELECT x.KEY)) AS s FROM a AS x GROUP BY x.g", 5L, 30L);
  }
}
