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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Expr;
import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Frame;
import cn.edu.tsinghua.iginx.engine.shared.exception.UncheckedExecutionException;
import cn.edu.tsinghua.iginx.sql.SqlLexer;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.Arrays;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.junit.Test;

public class KeyFunctionsTest {
  private static final Expr KEY = new Expr("KEY", DataType.LONG, false, true, 0, f -> f.row[0]);
  private static final Expr VALUE = new Expr("KEY", DataType.LONG, false, false, 1, f -> f.row[1]);

  private static Expr bind(String text, Expr... args) {
    SqlLexer lexer = new SqlLexer(CharStreams.fromString(text));
    SqlParser parser = new SqlParser(new CommonTokenStream(lexer));
    SqlParser.FunctionContext ctx = parser.function();
    assertEquals(text, 0, parser.getNumberOfSyntaxErrors());
    return KeyFunctions.bind(null, ctx, Arrays.asList(args));
  }

  private static Frame row(Object key, Object value) {
    return new Frame(new Object[] {key, value}, null);
  }

  private static Frame window(Frame... rows) {
    return new Frame(new Object[] {0L, null}, null, Arrays.asList(rows), 0L, 9L);
  }

  @Test
  public void reductionsUseSampleSlotsAndLocalDistinctSets() {
    Frame frame = window(row(1L, null), row(2L, 8L), row(3L, 8L), row(4L, 2L), row(5L, null));
    Expr keys = bind("SUM(ALL key)", KEY);
    Expr values = bind("sum(DISTINCT *)", VALUE);
    assertTrue(keys.aggregate && keys.usesKey);
    assertFalse(values.usesKey);
    assertEquals(-1, keys.direct);
    assertEquals(DataType.LONG, keys.type);
    assertEquals(15L, keys.get(frame));
    assertEquals(10L, values.get(frame));
    assertEquals(8L, values.get(window(row(1L, 8L))));
    assertEquals(5.0, bind("avg(distinct `KEY`)", VALUE).get(frame));
    assertEquals(3L, bind("count(`KEY`)", VALUE).get(frame));
    assertEquals(8L, bind("first_value(`KEY`)", VALUE).get(frame));
    assertEquals(2L, bind("last_value(`KEY`)", VALUE).get(frame));
    assertEquals(3.0, bind("ratio(sum(KEY),count(KEY))", keys, bind("count(KEY)", KEY)).get(frame));
  }

  @Test
  public void emptyAndNullOnlyGroupsHaveOneScalarResult() {
    for (Frame group : Arrays.asList(window(), window(row(null, null)))) {
      assertEquals(0L, bind("count(DISTINCT KEY)", KEY).get(group));
      for (String name : Arrays.asList("min", "max", "sum", "avg", "first_value", "last_value")) {
        assertNull(name, bind(name + "(KEY)", KEY).get(group));
      }
    }
  }

  @Test
  public void distinctUsesExactLongAndBinaryContentEquality() {
    long x = 9007199254740992L;
    Frame frame = window(row(x, new byte[] {1}), row(x + 1, new byte[] {1}));
    assertEquals(2L, bind("count(distinct KEY)", KEY).get(frame));
    assertEquals(x + 1, bind("max(KEY)", KEY).get(frame));
    Expr bytes = new Expr("b", DataType.BINARY, false, false, 1, f -> f.row[1]);
    assertEquals(1L, bind("count(distinct b)", bytes).get(frame));
    assertArrayEquals(new byte[] {1}, (byte[]) bind("min(b)", bytes).get(frame));
    assertThrows(SQLParserException.class, () -> bind("sum(b)", bytes));
  }

  @Test
  public void rowFunctionsDoNotResolveInputsByDisplayName() {
    Expr ratio = bind("RATIO(KEY,`KEY`)", KEY, VALUE);
    assertEquals(DataType.DOUBLE, ratio.type);
    assertEquals(0.5, ratio.get(row(2L, 4L)));
    assertNull(ratio.get(row(2L, 0L)));
    assertNull(ratio.get(row(null, 4L)));
    UncheckedExecutionException failure =
        assertThrows(UncheckedExecutionException.class, () -> ratio.get(row("x", 4L)));
    assertTrue(failure.getMessage(), failure.getMessage().startsWith("ratio failed: "));
    assertThrows(SQLParserException.class, () -> bind("ratio(KEY)", KEY));
    assertThrows(SQLParserException.class, () -> bind("last_value(all KEY)", KEY));
    assertThrows(SQLParserException.class, () -> bind("sum(min(KEY))", bind("min(KEY)", KEY)));
  }
}
