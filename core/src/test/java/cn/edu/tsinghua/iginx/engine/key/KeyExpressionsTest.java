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

import static cn.edu.tsinghua.iginx.engine.key.KeyExpressions.compare;
import static cn.edu.tsinghua.iginx.engine.key.KeyExpressions.normalize;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import cn.edu.tsinghua.iginx.engine.key.KeyPlan.*;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.sql.SqlLexer;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.SqlParser.*;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.key.KeyNames;
import cn.edu.tsinghua.iginx.thrift.ColumnRole;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.junit.Test;

/** Exercise UNKNOWN directly: a WHERE result alone cannot distinguish it from FALSE. */
public class KeyExpressionsTest implements KeyExpressions.PathExpansion {
  private static final Expr KEY = new Expr("KEY", DataType.LONG, false, true, 0, f -> f.row[0]);
  private static final Expr VALUE = new Expr("KEY", DataType.LONG, false, false, 1, f -> f.row[1]);
  private static final Expr SECOND = new Expr("v", DataType.LONG, false, false, 2, f -> f.row[2]);
  private static final Frame ROW = new Frame(new Object[] {2L, null, 1L}, null);
  private static final Slot IMPLICIT =
      new Slot("b", "key", Field.KEY, ColumnRole.ROW_KEY, false, false);
  private static final Slot EXPLICIT =
      new Slot("b", "v", new Field("v", DataType.LONG), ColumnRole.VALUE, false, true);
  private List<Slot> slots = Arrays.asList(IMPLICIT, EXPLICIT);
  private final List<Object[]> rows = new ArrayList<>();
  private int runs;

  @Override
  public Expr key() {
    return KEY;
  }

  @Override
  public Expr path(PathContext ctx) {
    return KeyNames.isKey(ctx) ? KEY : VALUE;
  }

  @Override
  public List<Expr> expand(PathContext ctx) {
    return Arrays.asList(VALUE, SECOND);
  }

  @Override
  public Object constant(ConstantContext ctx) {
    if (ctx.realLiteral() != null) return Double.valueOf(ctx.getText());
    return ctx.NULL() != null ? null : Long.valueOf(ctx.getText());
  }

  @Override
  public Expr expr(ExpressionContext ctx) {
    return KeyExpressions.bind(this, ctx);
  }

  @Override
  public Expr condition(OrExpressionContext ctx) {
    return KeyExpressions.condition(this, ctx);
  }

  @Override
  public Plan subquery(SubqueryContext ctx) {
    return new Plan() {
      @Override
      public List<Slot> slots() {
        return slots;
      }

      @Override
      public Data run(Frame parent) {
        runs++;
        return new Data(slots, parent == ROW ? rows : Collections.emptyList());
      }
    };
  }

  private static SqlParser parser(String text) {
    return new SqlParser(new CommonTokenStream(new SqlLexer(CharStreams.fromString(text))));
  }

  private Expr predicate(String text) {
    SqlParser parser = parser(text);
    OrExpressionContext ctx = parser.orExpression();
    assertEquals(text, 0, parser.getNumberOfSyntaxErrors());
    assertEquals(text, SqlParser.EOF, parser.getCurrentToken().getType());
    return condition(ctx);
  }

  private Expr expression(String text) {
    SqlParser parser = parser(text);
    ExpressionContext ctx = parser.expression();
    assertEquals(text, 0, parser.getNumberOfSyntaxErrors());
    assertEquals(text, SqlParser.EOF, parser.getCurrentToken().getType());
    return expr(ctx);
  }

  @Test
  public void comparisonAndHashingAgreeAtNumericAndBinaryBoundaries() {
    assertTrue(compare(9007199254740993L, 9007199254740992d) > 0);
    assertTrue(compare(Long.MAX_VALUE, 0x1p63) < 0);
    assertNotEquals(normalize(Long.MAX_VALUE), normalize(0x1p63));
    assertTrue(compare(-1.25, -1L) < 0);
    assertEquals(0, compare(-0.0, 0.0f));
    assertEquals(normalize(Long.MIN_VALUE), normalize(-0x1p63));
    assertEquals(normalize(0L), normalize(-0.0));
    assertEquals(normalize(1L), normalize(1.0f));
    assertNotEquals(normalize(9007199254740993L), normalize(9007199254740992d));
    byte[] data = {(byte) 0xff};
    Object snapshot = normalize(data);
    assertTrue(compare(data, new byte[] {0x7f}) > 0);
    data[0] = (byte) 0xfe;
    assertNotEquals(snapshot, normalize(data));
    assertEquals(snapshot, normalize(new byte[] {(byte) 0xff}));
  }

  @Test
  public void arithmeticUsesBoundTypesAndOnlyBracketsPreserveSlots() {
    assertEquals(0, expression("((KeY))").direct);
    assertEquals(1, expression("((a.KeY))").direct);
    assertEquals(1, expression("a.`KeY`").direct);
    assertEquals(-1, expression("+KEY").direct);
    assertEquals(-1L, expression("-(KEY*3-1)%4").get(ROW));
    assertEquals(0.5, expression("KEY/4").get(ROW));
    assertEquals(2.0, expression("CASE KEY WHEN 2 THEN KEY ELSE 1.5 END").get(ROW));
    Expr nullable = expression("KEY+NULL");
    assertEquals(DataType.LONG, nullable.type);
    assertNull(nullable.get(ROW));
    assertNull(expression("-(SELECT v FROM b)").get(ROW));
    Frame large = new Frame(new Object[] {9007199254740993L}, null);
    assertEquals(false, predicate("KEY IN (9007199254740992.0)").get(large));
  }

  @Test
  public void conditionModeIncludesSiblingBranchesButNotSourceNames() {
    assertEquals(true, predicate("NOT (`KEY`=1)").get(ROW));
    assertEquals(true, predicate("NOT (a.KEY=1)").get(ROW));
    assertNull(predicate("NOT (a.KEY=1) AND KEY=2").get(ROW));
    assertNull(predicate("NOT (`KEY`=1) AND KEY=2").get(ROW));
    assertEquals(true, predicate("!(`KEY`=1) || KEY=2").get(ROW));
    assertEquals(false, predicate("KEY=3 && `KEY`=1").get(ROW));
    assertEquals(true, predicate("NOT (`KEY`=1) OR EXISTS (SELECT v FROM kp.key)").get(ROW));
    assertNull(predicate("NOT (`KEY`=1) OR EXISTS (SELECT v AS KEY FROM b)").get(ROW));
    assertNull(predicate("KEY=2 AND * &IN (1)").get(ROW));
    assertEquals(true, predicate("KEY=2 AND * |IN (1)").get(ROW));
    assertThrows(SQLParserException.class, () -> predicate("KEY IN ()"));
    assertThrows(SQLParserException.class, () -> predicate("KEY LIKE '2'"));
  }

  @Test
  public void quantifiersPreserveUnknownAndUseCurrentOuterFrame() {
    rows.add(new Object[] {2L, null});
    rows.add(new Object[] {5L, 1L});
    Expr notIn = predicate("KEY NOT IN (SELECT v FROM b)");
    assertNull(notIn.get(ROW));
    assertEquals(true, notIn.get(new Frame(ROW.row, null)));
    assertNull(predicate("KEY < SOME (SELECT v FROM b)").get(ROW));
    assertNull(predicate("KEY > ALL (SELECT v FROM b)").get(ROW));
    assertEquals(true, predicate("KEY > ANY (SELECT v FROM b)").get(ROW));
    assertEquals(false, predicate("KEY < ALL (SELECT v FROM b)").get(ROW));
    rows.clear();
    assertEquals(true, predicate("NULL NOT IN (SELECT KEY FROM b)").get(ROW));
    assertEquals(true, predicate("KEY < ALL (SELECT v FROM b)").get(ROW));
    assertEquals(false, predicate("KEY < SOME (SELECT v FROM b)").get(ROW));
  }

  @Test
  public void inactiveCaseArmsCheckShapeButNotCardinality() {
    rows.add(new Object[] {2L, 1L});
    rows.add(new Object[] {3L, 1L});
    String text = "CASE KEY WHEN > 1 THEN -KEY ELSE (SELECT v FROM b) END";
    Expr result = expression(text);
    assertEquals(-2L, result.get(ROW));
    assertEquals(0, runs);
    assertThrows(SQLParserException.class, () -> predicate("KEY=(SELECT v FROM b)").get(ROW));
    slots = Arrays.asList(IMPLICIT, EXPLICIT, EXPLICIT);
    assertThrows(SQLParserException.class, () -> expression(text));
    assertEquals(1, runs);
    assertEquals(true, predicate("EXISTS (SELECT v,v FROM b)").get(ROW));
  }
}
