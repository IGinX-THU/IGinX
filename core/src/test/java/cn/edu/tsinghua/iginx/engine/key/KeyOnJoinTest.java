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

import static cn.edu.tsinghua.iginx.thrift.ColumnRole.ROW_KEY;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.SOURCE_KEY;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.VALUE;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Data;
import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Frame;
import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Plan;
import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Slot;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.sql.SqlLexer;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.IntToLongFunction;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.junit.Test;

public class KeyOnJoinTest {
  // Count right row accesses instead of relying on a timing threshold.
  private static final class Input extends ArrayList<Object[]> implements Plan {
    final List<Slot> slots;
    int reads;

    Input(String source, String quoted) {
      slots =
          Arrays.asList(
              new Slot(source, "key", Field.KEY, ROW_KEY, false, false),
              new Slot(source, "p", new Field("p", DataType.LONG), VALUE, false, true),
              new Slot(source, quoted, new Field(quoted, DataType.LONG), VALUE, false, true),
              new Slot(source, "id", new Field("id", DataType.LONG), VALUE, false, true));
    }

    // Simulate a derived table projecting KEY, p, `key` (or `KEY`), KEY AS id.
    void sample(long key, Long p, long value) {
      add(new Object[] {key, p, value, key});
    }

    @Override
    public Object[] get(int index) {
      reads++;
      return super.get(index);
    }

    @Override
    public List<Slot> slots() {
      return slots;
    }

    @Override
    public Data run(Frame parent) {
      return new Data(slots, this);
    }
  }

  private final Input a = new Input("a", "key");
  private final Input b = new Input("b", "KEY");

  private Data join(String sql) {
    SqlParser parser =
        new SqlParser(new CommonTokenStream(new SqlLexer(CharStreams.fromString(sql))));
    SqlParser.JoinPartContext ctx = parser.joinPart();
    assertEquals(sql, 0, parser.getNumberOfSyntaxErrors());
    assertEquals(sql, SqlParser.EOF, parser.getCurrentToken().getType());
    b.reads = 0;
    return KeyRelations.join(a, b, ctx, false, slots -> new KeyScope(null, null, slots)).run(null);
  }

  @Test
  public void directEqualitiesIndexOnlyMatchingRowsWithoutMergingSlots() {
    for (long i = 1; i <= 64; i++) {
      a.sample(i, null, i + 100);
      b.sample(i, 65 - i, 101 + i % 64);
    }
    checkDirect("a.id=b.id", i -> i + 1);
    checkDirect("a.id=b.p", i -> 64 - i);
    checkDirect("a.key=b.KEY", i -> i == 0 ? 64 : i);
    checkDirect("a.`key`=b.`KEY`", i -> i == 0 ? 64 : i);
  }

  @Test
  public void onCannotReadHiddenKeysEvenWhenInputsAreEmpty() {
    for (String on : Arrays.asList("KEY=b.id", "a.KEY=b.KEY", "a.key=b.key", "a._KEY=b.id")) {
      assertThrows(on, SQLParserException.class, () -> join("JOIN b ON " + on));
    }
    assertEquals(0, b.reads);
  }

  private void checkDirect(String on, IntToLongFunction rightKey) {
    Data result = join("JOIN b ON " + on);
    assertTrue(on, b.reads <= 2 * b.size());
    assertEquals(on, a.size(), result.rows.size());
    assertEquals(-1, result.keyIndex());
    assertEquals(Arrays.asList(1, 2, 3, 5, 6, 7), result.explicitIndices());
    assertEquals(8, result.slots.size());
    for (int i = 0; i < result.slots.size(); i++) {
      Slot slot = result.slots.get(i);
      assertEquals(i % 4 == 0 ? SOURCE_KEY : VALUE, slot.role);
      assertEquals(i % 4 == 0, slot.hidden);
    }
    for (int i = 0; i < a.size(); i++) {
      Object[] row = result.rows.get(i);
      assertEquals(on, i + 1L, row[0]);
      assertEquals(on, rightKey.applyAsLong(i), row[4]);
      assertEquals(on, row[0], row[3]);
      assertEquals(on, row[4], row[7]);
    }
  }

  @Test
  public void nestedConjunctsUseBothComponentsButNotTheDisjunction() {
    for (long i = 0; i < 64; i++) {
      a.sample(i, i / 8, i % 8);
      b.sample(i + 100, i / 8, i % 8);
    }
    Data result = join("JOIN b ON a.p=b.p AND ((b.`KEY`)=(a.`key`) AND (a.id=b.id OR a.id<b.id))");
    assertEquals(64, result.rows.size());
    assertTrue(b.reads <= 2 * b.size());
  }

  @Test
  public void fullJoinCountsDuplicatesAndPadsBothSidesAfterResidualRejection() {
    a.sample(1L, 1L, 10L);
    a.sample(2L, 1L, 20L);
    a.sample(3L, 2L, 30L);
    a.sample(4L, null, 40L);
    b.sample(11L, 1L, 25L);
    b.sample(12L, 1L, 35L);
    b.sample(13L, 2L, 30L);
    b.sample(14L, null, 45L);
    Data result = join("FULL JOIN b ON b.p=a.p AND (a.`key`<b.`KEY` OR a.id=b.id)");
    assertEquals(8, result.rows.size());
    assertArrayEquals(new Object[] {1L, 1L, 10L, 1L, 11L, 1L, 25L, 11L}, result.rows.get(0));
    assertArrayEquals(new Object[] {1L, 1L, 10L, 1L, 12L, 1L, 35L, 12L}, result.rows.get(1));
    assertArrayEquals(new Object[] {2L, 1L, 20L, 2L, 11L, 1L, 25L, 11L}, result.rows.get(2));
    assertArrayEquals(new Object[] {2L, 1L, 20L, 2L, 12L, 1L, 35L, 12L}, result.rows.get(3));
    assertArrayEquals(new Object[] {3L, 2L, 30L, 3L, null, null, null, null}, result.rows.get(4));
    assertArrayEquals(new Object[] {4L, null, 40L, 4L, null, null, null, null}, result.rows.get(5));
    assertArrayEquals(new Object[] {null, null, null, null, 13L, 2L, 30L, 13L}, result.rows.get(6));
    assertArrayEquals(
        new Object[] {null, null, null, null, 14L, null, 45L, 14L}, result.rows.get(7));
  }

  @Test
  public void disjunctionNegationAndComputedOperandsDoNotRequireEqualSlots() {
    a.sample(1L, 1L, 4L);
    a.sample(2L, 1L, 6L);
    b.sample(1L, 2L, 3L);
    b.sample(3L, 2L, 4L);
    assertEquals(3, join("JOIN b ON a.id=b.id OR (a.id=b.p AND NOT(a.`key`=b.`KEY`))").rows.size());
    assertEquals(1, join("JOIN b ON NOT (a.id=b.id OR a.id=b.p)").rows.size());
    assertEquals(1, join("JOIN b ON a.id=a.p AND !(a.id=b.id)").rows.size());
    assertEquals(1, join("JOIN b ON a.id+a.p=b.id").rows.size());
  }
}
