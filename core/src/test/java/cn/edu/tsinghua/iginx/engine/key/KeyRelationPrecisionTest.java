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
package cn.edu.tsinghua.iginx.engine.key;

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.exception.UncheckedExecutionException;
import cn.edu.tsinghua.iginx.sql.SqlLexer;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.Collections;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.junit.Test;

public class KeyRelationPrecisionTest {
  private Table query(String sql, long key) throws Exception {
    SqlLexer lexer = new SqlLexer(CharStreams.fromString(sql + ";"));
    SqlParser parser = new SqlParser(new CommonTokenStream(lexer));
    SqlParser.StatementContext statement = parser.sqlStatement().statement();
    assertEquals(0, parser.getNumberOfSyntaxErrors());
    KeyQuery query = KeyQuery.compile((SqlParser.SelectStatementContext) statement);
    return query.execute(
        (path, tags) -> {
          Header header =
              new Header(Field.KEY, Collections.singletonList(new Field("b.v", DataType.LONG)));
          return new Table(new Row(header, key, new Object[] {1L}));
        });
  }

  @Test
  public void unionMustNotRoundAProjectedKeyToItsNeighbor() {
    for (long key :
        new long[] {
          9007199254740993L, -9007199254740993L, Long.MIN_VALUE + 1, Long.MAX_VALUE - 1
        }) {
      UncheckedExecutionException error =
          assertThrows(
              UncheckedExecutionException.class,
              () -> query("SELECT KEY AS k FROM b UNION ALL SELECT 0.5", key));
      assertTrue(error.getMessage(), error.getMessage().contains(Long.toString(key)));
    }
    // MAX is reserved as a row key, but remains a valid ordinary LONG.
    UncheckedExecutionException error =
        assertThrows(
            UncheckedExecutionException.class,
            () -> query("SELECT 9223372036854775807 UNION ALL SELECT 0.5", 0));
    assertTrue(error.getMessage(), error.getMessage().contains(Long.toString(Long.MAX_VALUE)));
  }

  @Test
  public void exactlyRepresentableLargeKeysStillWiden() throws Exception {
    Table result = query("SELECT KEY AS k FROM b UNION ALL SELECT 0.5", 9007199254740994L);
    assertEquals(9007199254740994d, result.next().getValues()[0]);
    assertEquals(0.5d, result.next().getValues()[0]);
  }

  @Test
  public void integralUnionPreservesAdjacentLargeKeys() throws Exception {
    Table result = query("SELECT KEY AS k FROM b UNION SELECT 9007199254740992", 9007199254740993L);
    assertEquals(9007199254740993L, result.next().getValues()[0]);
    assertEquals(9007199254740992L, result.next().getValues()[0]);
  }
}
