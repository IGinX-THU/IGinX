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
 * along with this program; if not, write to the Free Software
 * Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301, USA.
 */
package cn.edu.tsinghua.iginx.sql.key;

import static cn.edu.tsinghua.iginx.thrift.ColumnRole.ROW_KEY;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.SOURCE_KEY;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.VALUE;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.sql.SqlLexer;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Data;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Frame;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Plan;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Slot;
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
              new Slot(source, quoted, new Field(quoted, DataType.LONG), VALUE, false, true));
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
    return KeyRelations.join(a, b, ctx, slots -> new KeyScope(null, null, slots)).run(null);
  }

  @Test
  public void directEqualitiesIndexOnlyMatchingRowsWithoutMergingSlots() {
    for (long i = 1; i <= 64; i++) {
      a.add(new Object[] {i, null, i + 100});
      b.add(new Object[] {i, 65 - i, 101 + i % 64});
    }
    checkDirect("a.KEY=b.KEY", i -> i + 1);
    checkDirect("a.KEY=b.p", i -> 64 - i);
    checkDirect("a.`key`=b.`KEY`", i -> i == 0 ? 64 : i);
  }

  private void checkDirect(String on, IntToLongFunction rightKey) {
    Data result = join("JOIN b ON " + on);
    assertTrue(on, b.reads <= 2 * b.size());
    assertEquals(on, a.size(), result.rows.size());
    assertEquals(6, result.slots.size());
    for (int i = 0; i < result.slots.size(); i++) {
      Slot slot = result.slots.get(i);
      assertEquals(i % 3 == 0 ? SOURCE_KEY : VALUE, slot.role);
      assertFalse(slot.hidden);
    }
    for (int i = 0; i < a.size(); i++) {
      assertEquals(on, rightKey.applyAsLong(i), result.rows.get(i)[3]);
    }
  }

  @Test
  public void nestedConjunctsUseBothComponentsButNotTheDisjunction() {
    for (long i = 0; i < 64; i++) {
      a.add(new Object[] {i, i / 8, i % 8});
      b.add(new Object[] {i + 100, i / 8, i % 8});
    }
    Data result =
        join("JOIN b ON a.p=b.p AND ((b.`KEY`)=(a.`key`) AND (a.KEY=b.KEY OR a.KEY<b.KEY))");
    assertEquals(64, result.rows.size());
    assertTrue(b.reads <= 2 * b.size());
  }

  @Test
  public void fullJoinCountsDuplicatesAndPadsBothSidesAfterResidualRejection() {
    a.add(new Object[] {1L, 1L, 10L});
    a.add(new Object[] {2L, 1L, 20L});
    a.add(new Object[] {3L, 2L, 30L});
    a.add(new Object[] {4L, null, 40L});
    b.add(new Object[] {11L, 1L, 25L});
    b.add(new Object[] {12L, 1L, 35L});
    b.add(new Object[] {13L, 2L, 30L});
    b.add(new Object[] {14L, null, 45L});
    Data result = join("FULL JOIN b ON b.p=a.p AND (a.`key`<b.`KEY` OR a.KEY=b.KEY)");
    assertEquals(8, result.rows.size());
    assertArrayEquals(new Object[] {1L, 1L, 10L, 11L, 1L, 25L}, result.rows.get(0));
    assertArrayEquals(new Object[] {1L, 1L, 10L, 12L, 1L, 35L}, result.rows.get(1));
    assertArrayEquals(new Object[] {2L, 1L, 20L, 11L, 1L, 25L}, result.rows.get(2));
    assertArrayEquals(new Object[] {2L, 1L, 20L, 12L, 1L, 35L}, result.rows.get(3));
    assertArrayEquals(new Object[] {3L, 2L, 30L, null, null, null}, result.rows.get(4));
    assertArrayEquals(new Object[] {4L, null, 40L, null, null, null}, result.rows.get(5));
    assertArrayEquals(new Object[] {null, null, null, 13L, 2L, 30L}, result.rows.get(6));
    assertArrayEquals(new Object[] {null, null, null, 14L, null, 45L}, result.rows.get(7));
  }

  @Test
  public void disjunctionNegationAndComputedOperandsDoNotRequireEqualSlots() {
    a.add(new Object[] {1L, 1L, 4L});
    a.add(new Object[] {2L, 1L, 6L});
    b.add(new Object[] {1L, 2L, 3L});
    b.add(new Object[] {3L, 2L, 4L});
    assertEquals(
        3, join("JOIN b ON a.KEY=b.KEY OR (a.KEY=b.p AND NOT(a.`key`=b.`KEY`))").rows.size());
    assertEquals(1, join("JOIN b ON NOT (a.KEY=b.KEY OR a.KEY=b.p)").rows.size());
    assertEquals(1, join("JOIN b ON a.KEY=a.p AND !(a.KEY=b.KEY)").rows.size());
    assertEquals(1, join("JOIN b ON a.KEY+a.p=b.KEY").rows.size());
  }
}
