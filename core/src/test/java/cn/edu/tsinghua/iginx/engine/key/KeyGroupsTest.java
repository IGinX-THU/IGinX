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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Expr;
import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Frame;
import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Slot;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.sql.SqlLexer;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.key.KeyNames;
import cn.edu.tsinghua.iginx.thrift.ColumnRole;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.junit.Test;

/** Inspect sample identity and bounds before projection or HAVING can hide an incorrect group. */
public class KeyGroupsTest implements KeyPlan.Binder {
  private static final List<Slot> INPUT =
      Arrays.asList(
          new Slot("a", "KEY", new Field("KEY", DataType.BINARY), ColumnRole.VALUE, false, true),
          new Slot("a", "key", Field.KEY, ColumnRole.ROW_KEY, false, true),
          new Slot("a", "v", new Field("v", DataType.LONG), ColumnRole.VALUE, false, true));

  @Override
  public Expr key() {
    return new Expr("KEY", DataType.LONG, false, true, 1, f -> f.row[1]);
  }

  @Override
  public Expr path(SqlParser.PathContext ctx) {
    if (KeyNames.isKey(ctx)) {
      return key();
    }
    switch (KeyNames.path(ctx)) {
      case "KEY":
      case "a.KEY":
        return new Expr("KEY", DataType.BINARY, false, false, 0, f -> f.row[0]);
      case "v":
        return new Expr("v", DataType.LONG, false, false, 2, f -> f.row[2]);
      default:
        throw new AssertionError("Unexpected input lookup: " + ctx.getText());
    }
  }

  @Override
  public Expr expr(SqlParser.ExpressionContext ctx) {
    return KeyExpressions.bind(this, ctx);
  }

  @Override
  public Object constant(SqlParser.ConstantContext ctx) {
    return Long.valueOf(ctx.getText());
  }

  @Override
  public Expr condition(SqlParser.OrExpressionContext ctx) {
    return KeyExpressions.condition(this, ctx);
  }

  @Override
  public KeyPlan.Plan subquery(SqlParser.SubqueryContext ctx) {
    throw new AssertionError("A nested scope is not a grouping term");
  }

  private KeyGroups groups(String sql) {
    SqlLexer lexer = new SqlLexer(CharStreams.fromString(sql + ";"));
    SqlParser parser = new SqlParser(new CommonTokenStream(lexer));
    SqlParser.SelectStatementContext statement =
        (SqlParser.SelectStatementContext) parser.sqlStatement().statement();
    assertEquals(sql, 0, parser.getNumberOfSyntaxErrors());
    return new KeyGroups(this, INPUT, statement.queryClause().select());
  }

  private static Frame row(long key) {
    return new Frame(new Object[] {new byte[] {1}, key, null}, null);
  }

  @Test
  public void emptyReductionKeepsParentButEmptyGroupingCreatesNoRow() {
    Frame parent = row(42);
    List<Frame> empty = Collections.emptyList();
    KeyGroups global = groups("SELECT COUNT(KEY), MAX(v) FROM a");
    assertFalse(global.grouped());
    List<Frame> result = global.apply(empty, parent, true);
    assertEquals(1, result.size());
    assertSame(parent, result.get(0).parent);
    assertTrue(result.get(0).group.isEmpty());
    assertEquals(INPUT.size(), result.get(0).row.length);
    KeyGroups keyed = groups("SELECT KEY AS k, SUM(v) FROM a GROUP BY ((KeY))");
    assertTrue(keyed.grouped());
    assertTrue(keyed.groupByKey());
    assertTrue(keyed.apply(empty, parent, true).isEmpty());
    assertSame(empty, groups("SELECT v FROM a").apply(empty, parent, false));
  }

  @Test
  public void compositeGroupsCompareBinaryContentAndNulls() {
    KeyGroups groups = groups("SELECT `KEY`, v FROM a GROUP BY `KEY`, v");
    assertFalse(groups.groupByKey());
    assertFalse(groups("SELECT `KEY`, v FROM a GROUP BY a.KEY, v").groupByKey());
    Frame a = row(1);
    Frame b = row(2);
    Frame c = row(3);
    c.row[2] = 10L;
    List<Frame> result = groups.apply(Arrays.asList(a, c, b), null, false);
    assertEquals(2, result.size());
    assertEquals(Arrays.asList(a, b), result.get(0).group);
    assertEquals(Collections.singletonList(c), result.get(1).group);
  }

  @Test
  public void groupedSubtreesUseBoundSlotsAndRetainAliases() {
    KeyGroups groups =
        groups(
            "SELECT ((KEY)%2)+1 AS r, SUM(v) AS s FROM a GROUP BY (KeY%(2))"
                + " HAVING MAX(KEY) IN (1,2) ORDER BY r, s DESC");
    assertFalse(groups.groupByKey());
    Frame a = row(1);
    Frame b = row(2);
    Frame c = row(7);
    List<Frame> result = groups.apply(Arrays.asList(a, b, c), null, true);
    assertEquals(2, result.size());
    assertEquals(Arrays.asList(a, c), result.get(0).group);
    groups("SELECT KEY%2 AS r, SUM(KEY) AS s FROM a GROUP BY r HAVING s>1 ORDER BY r+1");
    groups("SELECT v FROM a GROUP BY v HAVING MAX(KEY) IN (SELECT p FROM b)");
    groups("SELECT SUM(KEY) AS v FROM a ORDER BY v");
  }

  @Test
  public void invalidReferencesAreRejectedBeforeReadingAnyRows() {
    for (String sql :
        Arrays.asList(
            "SELECT SUM(v)+KEY FROM a",
            "SELECT v+1, SUM(KEY) FROM a",
            "SELECT SUM(v)+KEY FROM a GROUP BY KEY%2",
            "SELECT KEY%2 FROM a GROUP BY KEY%3",
            "SELECT (KEY+1)*2 FROM a GROUP BY KEY+1*2",
            "SELECT `KEY` FROM a GROUP BY KEY",
            "SELECT KEY FROM a GROUP BY a.KEY",
            "SELECT v FROM a GROUP BY SUM(KEY)",
            "SELECT KEY AS v FROM a GROUP BY v",
            "SELECT SUM(KEY) AS v FROM a GROUP BY KEY HAVING v>1",
            "SELECT v FROM a GROUP BY v HAVING KEY>0",
            "SELECT CASE WHEN KEY>0 THEN SUM(v) END FROM a GROUP BY v",
            "SELECT v FROM a GROUP BY v ORDER BY KEY+1",
            "SELECT SUM(KEY)+v FROM a OVER WINDOW (SIZE 4)",
            "SELECT COUNT(KEY) FROM a OVER WINDOW (SIZE 0)",
            "SELECT COUNT(KEY) FROM a OVER WINDOW (SIZE 2 SLIDE 0)")) {
      assertThrows(sql, SQLParserException.class, () -> groups(sql));
    }
  }

  @Test
  public void overlappingWindowsShareSortedSamplesButNeverChangeTheirKeys() {
    KeyGroups groups = groups("SELECT KEY, SUM(KEY) FROM a OVER WINDOW (SIZE 4 IN [0,8) SLIDE 2)");
    assertTrue(groups.window());
    Frame a = row(1);
    Frame b = row(2);
    Frame c = row(4);
    Frame d = row(7);
    List<Frame> input = Arrays.asList(d, b, c, a, row(8));
    List<Frame> result = groups.apply(input, null, true);
    assertEquals(3, result.size());
    window(result.get(0), 0, 3, a, b);
    window(result.get(1), 2, 5, b, c);
    window(result.get(2), 4, 7, c, d);
    assertSame(d, input.get(0));
    assertEquals(1L, key().get(a));
    assertEquals(7L, key().get(d));
  }

  @Test
  public void normalizedIntervalsKeepFullWindowEndsAndSkipGaps() {
    KeyGroups groups = groups("SELECT MIN(KEY) FROM a OVER WINDOW (SIZE 3 IN (0,6] SLIDE 4)");
    Frame a = row(1);
    Frame b = row(6);
    List<Frame> result = groups.apply(Arrays.asList(row(0), a, row(4), b, row(7)), null, true);
    assertEquals(2, result.size());
    window(result.get(0), 1, 3, a);
    window(result.get(1), 5, 7, b);
    assertTrue(groups.apply(Collections.singletonList(row(4)), null, true).isEmpty());
    assertTrue(groups.apply(Collections.emptyList(), null, true).isEmpty());
  }

  @Test
  public void explicitFullDomainKeepsItsOwnWindowOrigin() {
    Frame a = row(-2);
    Frame b = row(-1);
    a.row[2] = 10L;
    b.row[2] = 20L;
    List<Frame> input = Arrays.asList(a, b);
    String sql = "SELECT KEY, AVG(v) FROM a OVER WINDOW (SIZE 2";
    KeyGroups explicit = groups(sql + " IN [-9223372036854775807,9223372036854775807))");
    List<Frame> result = explicit.apply(input, null, true);
    assertEquals(2, result.size());
    window(result.get(0), -3, -2, a);
    window(result.get(1), -1, 0, b);
    result = groups(sql + ")").apply(input, null, true);
    assertEquals(1, result.size());
    window(result.get(0), -2, -1, a, b);
  }

  @Test
  public void inferredRangeSpansLongDomainWithoutEnumeratingEmptyWindows() {
    KeyGroups groups = groups("SELECT MAX(KEY) FROM a OVER WINDOW (SIZE 1)");
    Frame low = row(Long.MIN_VALUE + 1);
    Frame high = row(Long.MAX_VALUE - 1);
    List<Frame> result = groups.apply(Arrays.asList(high, low), null, true);
    assertEquals(2, result.size());
    window(result.get(0), Long.MIN_VALUE + 1, Long.MIN_VALUE + 1, low);
    window(result.get(1), Long.MAX_VALUE - 1, Long.MAX_VALUE - 1, high);
    KeyGroups overflow = groups("SELECT MAX(KEY) FROM a OVER WINDOW (SIZE 3)");
    assertThrows(
        SQLParserException.class,
        () -> overflow.apply(Collections.singletonList(high), null, true));
  }

  private void window(Frame frame, long start, long end, Frame... samples) {
    assertEquals(Long.valueOf(start), frame.windowStart);
    assertEquals(Long.valueOf(end), frame.windowEnd);
    assertEquals(start, key().get(frame));
    assertEquals(Arrays.asList(samples), frame.group);
  }
}
