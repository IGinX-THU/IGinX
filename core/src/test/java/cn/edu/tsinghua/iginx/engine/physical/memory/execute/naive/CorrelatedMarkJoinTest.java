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
package cn.edu.tsinghua.iginx.engine.physical.memory.execute.naive;

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.MarkJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.JoinAlgType;
import cn.edu.tsinghua.iginx.engine.shared.source.EmptySource;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;

public class CorrelatedMarkJoinTest {
  private static final String MARK = "&exists";

  private List<Boolean> execute(Table left, Table right, boolean anti, Filter filter)
      throws Exception {
    MarkJoin join =
        new MarkJoin(
            EmptySource.EMPTY_SOURCE,
            EmptySource.EMPTY_SOURCE,
            filter,
            MARK,
            anti,
            JoinAlgType.HashJoin);
    join.setExtraJoinPrefix(Arrays.asList("supplier", "order"));
    RowStream result =
        NaiveOperatorMemoryExecutor.getInstance().executeBinaryOperator(join, left, right, null);
    List<Boolean> marks = new ArrayList<>();
    while (result.hasNext()) marks.add(result.next().getAsValue(MARK).getBoolV());
    return marks;
  }

  private Header header(DataType supplier, DataType order) {
    return new Header(Arrays.asList(new Field("supplier", supplier), new Field("order", order)));
  }

  private Table table(Header header, Object[]... values) {
    List<Row> rows = new ArrayList<>();
    for (Object[] value : values) rows.add(new Row(header, value));
    return new Table(header, rows);
  }

  @Test
  public void duplicateLeadingKeysDoNotCauseQuadraticScans() throws Exception {
    for (boolean reversed : Arrays.asList(false, true)) {
      List<Field> fields = new ArrayList<>(header(DataType.LONG, DataType.LONG).getFields());
      if (reversed) Collections.reverse(fields);
      Header header = new Header(fields);
      AtomicInteger reads = new AtomicInteger();
      List<Row> left = new ArrayList<>(), right = new ArrayList<>();
      int size = 300;
      for (long i = 0; i < size; i++) {
        left.add(
            countingRow(header, reversed ? new Object[] {i, 1L} : new Object[] {1L, i}, reads));
        right.add(
            countingRow(
                header,
                reversed ? new Object[] {i + size / 2, 1L} : new Object[] {1L, i + size / 2},
                reads));
      }
      List<Boolean> result =
          execute(new Table(header, left), new Table(header, right), false, new BoolFilter(true));
      assertEquals(size, result.size());
      for (int i = 0; i < size; i++) assertEquals(i >= size / 2, result.get(i));
      assertTrue(
          "Correlated key reads must scale with input rows, got " + reads.get(),
          reads.get() < size * 32);
    }
  }

  private Row countingRow(Header header, Object[] values, AtomicInteger reads) {
    return new Row(header, values) {
      @Override
      public Value getAsValue(String path) {
        reads.incrementAndGet();
        return super.getAsValue(path);
      }
    };
  }

  @Test
  public void antiJoinStillChecksResidualConditionsAndDuplicateMatches() throws Exception {
    Header left = header(DataType.LONG, DataType.LONG);
    Header right =
        new Header(
            Arrays.asList(
                new Field("supplier", DataType.LONG),
                new Field("order", DataType.LONG),
                new Field("accepted", DataType.BOOLEAN)));
    assertEquals(
        Arrays.asList(false, true),
        execute(
            table(left, new Object[] {1L, 10L}, new Object[] {1L, 20L}),
            table(
                right,
                new Object[] {1L, 10L, false},
                new Object[] {1L, 10L, true},
                new Object[] {1L, 20L, false}),
            true,
            new ValueFilter("accepted", Op.E, new Value(true))));
  }

  @Test
  public void mixedNumericKeyTypesStillMatch() throws Exception {
    assertEquals(
        Arrays.asList(true, false),
        execute(
            table(
                header(DataType.INTEGER, DataType.FLOAT),
                new Object[] {1, 2.5f},
                new Object[] {1, 3.5f}),
            table(header(DataType.LONG, DataType.DOUBLE), new Object[] {1L, 2.5d}),
            false,
            new BoolFilter(true)));
  }

  @Test
  public void hashCollisionsDoNotProduceFalseMatches() throws Exception {
    byte[] first = new byte[] {0, 31}, collision = new byte[] {1, 0};
    assertEquals(Arrays.hashCode(first), Arrays.hashCode(collision));
    assertEquals(new String(first).hashCode(), new String(collision).hashCode());
    Header header = header(DataType.LONG, DataType.BINARY);
    assertEquals(
        Arrays.asList(false, true),
        execute(
            table(header, new Object[] {1L, first}, new Object[] {1L, collision}),
            table(header, new Object[] {1L, collision}),
            false,
            new BoolFilter(true)));
  }

  @Test
  public void nullCorrelatedKeysMatchNullAndEmptyRightInputIsHandled() throws Exception {
    // The right side holds the result of the subquery for each group of outer values, so its
    // correlated columns are copies of the left ones. A subquery can have a result for NULL,
    // for example count is 0, and NULL must find it. "sub.col = outer.col" with a NULL outer
    // value simply leaves no right row for that group.
    Header header = header(DataType.LONG, DataType.LONG);
    assertEquals(
        Arrays.asList(true, false),
        execute(
            table(header, new Object[] {1L, null}, new Object[] {1L, 2L}),
            table(header, new Object[] {1L, null}),
            false,
            new BoolFilter(true)));
    assertEquals(
        Arrays.asList(false, false),
        execute(
            table(header, new Object[] {null, 2L}, new Object[] {1L, null}),
            table(header, new Object[] {null, 2L}, new Object[] {1L, null}),
            true,
            new BoolFilter(true)));
    // NULL does not match a value.
    assertEquals(
        Arrays.asList(false, false),
        execute(
            table(header, new Object[] {1L, null}, new Object[] {null, 2L}),
            table(header, new Object[] {1L, 2L}),
            false,
            new BoolFilter(true)));
    assertEquals(
        Arrays.asList(true),
        execute(table(header, new Object[] {1L, 2L}), table(header), true, new BoolFilter(true)));
  }
}
