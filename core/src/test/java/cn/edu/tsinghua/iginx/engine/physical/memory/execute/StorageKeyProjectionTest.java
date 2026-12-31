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
package cn.edu.tsinghua.iginx.engine.physical.memory.execute;

import static cn.edu.tsinghua.iginx.engine.shared.source.EmptySource.EMPTY_SOURCE;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.*;
import static cn.edu.tsinghua.iginx.thrift.DataType.LONG;
import static java.util.Collections.singletonList;
import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.naive.NaiveOperatorMemoryExecutor;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream.StreamOperatorMemoryExecutor;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.read.ClearEmptyRowStreamWrapper;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.MergeFieldRowStreamWrapper;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionCall;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionParams;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Avg;
import cn.edu.tsinghua.iginx.engine.shared.operator.CrossJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Downsample;
import cn.edu.tsinghua.iginx.engine.shared.operator.Join;
import cn.edu.tsinghua.iginx.engine.shared.operator.PathUnion;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Reorder;
import cn.edu.tsinghua.iginx.engine.shared.source.GlobalSource;
import cn.edu.tsinghua.iginx.sql.TestUtils;
import cn.edu.tsinghua.iginx.sql.statement.select.UnarySelectStatement;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

public class StorageKeyProjectionTest {
  private final List<OperatorMemoryExecutor> executors =
      Arrays.asList(
          NaiveOperatorMemoryExecutor.getInstance(), StreamOperatorMemoryExecutor.getInstance());

  private static Table input(Header header, long key, Object... values) {
    return new Table(new Row(header, key, values));
  }

  @Test
  public void wildcardSkipsOnlyInternalJoinKeys() {
    List<Field> fields = Arrays.asList(Field.sourceKey("a"), new Field("a.key", LONG));
    Header joined = new Header(null, fields);
    assertEquals(singletonList(1), joined.patternIndexOf("a.*"));
    assertEquals(singletonList(1), joined.projectedHeader(singletonList("*"), false).v);
    Header rekeyed = new Header(Field.KEY, fields);
    assertEquals(Arrays.asList(0, 1), rekeyed.patternIndexOf("a.*"));
    assertEquals(Arrays.asList(0, 1), rekeyed.projectedHeader(singletonList("*"), true).v);
    assertEquals(singletonList(0), rekeyed.projectedHeader(singletonList("a.x"), true).v);
    assertTrue(rekeyed.projectedHeader(singletonList("a.x"), false).v.isEmpty());
    assertTrue(joined.projectedHeader(singletonList("a.x"), true).v.isEmpty());
  }

  @Test
  public void explicitFullDomainAlignsToLowerBoundInsteadOfFirstSample() throws Exception {
    assertFullDomainWindows(
        " IN [-9223372036854775807,9223372036854775807)",
        new Object[] {-3L, -2L, 10.0},
        new Object[] {-1L, 0L, 20.0});
    assertFullDomainWindows("", new Object[] {-2L, -1L, 15.0});
  }

  private void assertFullDomainWindows(String range, Object[]... expected) throws Exception {
    Header header = new Header(Field.KEY, singletonList(new Field("a.v", LONG)));
    FunctionCall avg =
        new FunctionCall(Avg.getInstance(), new FunctionParams(new BaseExpression("a.v")));
    UnarySelectStatement statement =
        (UnarySelectStatement)
            TestUtils.buildStatement("SELECT AVG(v) FROM a OVER WINDOW (SIZE 2" + range + ");");
    Downsample op =
        new Downsample(
            new GlobalSource(),
            statement.getPrecision(),
            statement.getSlideDistance(),
            singletonList(avg),
            new KeyRange(statement.getStartKey(), statement.getEndKey()),
            statement.isImplicitDownsampleInterval());
    assertEquals(new KeyRange(Long.MIN_VALUE + 1, Long.MAX_VALUE), op.getKeyRange());
    Downsample copy = (Downsample) op.copy();
    assertEquals(range.isEmpty(), copy.notSetInterval());
    Downsample rebound = (Downsample) copy.copyWithSource(EMPTY_SOURCE);
    for (OperatorMemoryExecutor executor : executors) {
      Table input =
          new Table(
              header,
              Arrays.asList(
                  new Row(header, -2, new Object[] {10L}),
                  new Row(header, -1, new Object[] {20L})));
      try (RowStream output = executor.executeUnaryOperator(rebound, input, null)) {
        for (Object[] window : expected) {
          Row row = output.next();
          assertEquals(window[0], row.getKey());
          assertArrayEquals(window, row.getValues());
        }
        assertFalse(output.hasNext());
      }
    }
  }

  @Test
  public void signedWindowsOverlapAndSkipEmptySpansWithoutOverflow() throws Exception {
    Header header = new Header(Field.KEY, singletonList(new Field("a.v", LONG)));
    FunctionCall avg =
        new FunctionCall(Avg.getInstance(), new FunctionParams(new BaseExpression("a.v")));
    for (OperatorMemoryExecutor executor : executors) {
      Downsample op = new Downsample(EMPTY_SOURCE, 3, 1, singletonList(avg), new KeyRange(-2, 3));
      Table input =
          new Table(
              header,
              Arrays.asList(
                  new Row(header, 2, new Object[] {8L}),
                  new Row(header, 0, new Object[] {4L}),
                  new Row(header, -2, new Object[] {2L})));
      try (RowStream output = executor.executeUnaryOperator(op, input, null)) {
        for (long start = -2; start <= 0; start++) {
          assertTrue(output.hasNext());
          Row row = output.next();
          assertEquals(start, row.getKey());
          assertArrayEquals(
              new Object[] {start, start + 2, start == -2 ? 3.0 : start == -1 ? 4.0 : 6.0},
              row.getValues());
        }
        assertFalse(output.hasNext());
      }
      long lo = Long.MIN_VALUE + 1;
      long hi = Long.MAX_VALUE - 1;
      op = new Downsample(EMPTY_SOURCE, 1, 1, singletonList(avg), new KeyRange(lo, Long.MAX_VALUE));
      input =
          new Table(
              header,
              Arrays.asList(
                  new Row(header, lo, new Object[] {1L}), new Row(header, hi, new Object[] {2L})));
      try (RowStream output = executor.executeUnaryOperator(op, input, null)) {
        assertEquals(lo, output.next().getKey());
        assertEquals(hi, output.next().getKey());
        assertFalse(output.hasNext());
      }
    }
  }

  @Test
  public void wildcardAndReorderReadSlotsInsteadOfLookingUpTheLastName() throws Exception {
    Field field = new Field("p.key", LONG);
    Header header =
        new Header(
            Field.KEY,
            Arrays.asList(
                field,
                new Field("p.monkey", LONG),
                field,
                new Field("p.KEY", LONG),
                new Field("q.key", LONG)));
    assertEquals(Arrays.asList(0, 1, 2, 3), header.patternIndexOf("p.*"));
    for (OperatorMemoryExecutor executor : executors) {
      Table source = input(header, -3L, 10L, 20L, null, 30L, 40L);
      Project project = new Project(EMPTY_SOURCE, singletonList("p.*"), null, false, true);
      RowStream projected = executor.executeUnaryOperator(project, source, null);
      assertEquals(
          Arrays.asList(ROW_KEY, VALUE, VALUE, VALUE, VALUE),
          projected.getHeader().getColumnRoles());
      Reorder reorder = new Reorder(EMPTY_SOURCE, singletonList("p.*"));
      try (RowStream output = executor.executeUnaryOperator(reorder, projected, null)) {
        Row row = output.next();
        assertEquals(-3L, row.getKey());
        assertArrayEquals(new Object[] {30L, 10L, null, 20L}, row.getValues());
        assertFalse(output.hasNext());
      }
    }
  }

  @Test
  public void joinKeysNeverShadowOrdinaryColumnsOrEnterWildcardProjection() throws Exception {
    Header a =
        new Header(Field.KEY, Arrays.asList(new Field("a.key", LONG), new Field("a.monkey", LONG)));
    Header b = new Header(Field.KEY, singletonList(new Field("b.KEY", LONG)));
    CrossJoin join = new CrossJoin(EMPTY_SOURCE, EMPTY_SOURCE, "a", "b");
    for (OperatorMemoryExecutor executor : executors) {
      for (boolean wildcard : Arrays.asList(false, true)) {
        RowStream joined =
            executor.executeBinaryOperator(join, input(a, 1, 11L, 12L), input(b, 2, 21L), null);
        Project project =
            new Project(EMPTY_SOURCE, singletonList(wildcard ? "*" : "b.KEY"), null, false, true);
        try (RowStream output = executor.executeUnaryOperator(project, joined, null)) {
          assertEquals(
              wildcard ? Arrays.asList(VALUE, VALUE, VALUE) : singletonList(VALUE),
              output.getHeader().getColumnRoles());
          assertArrayEquals(
              wildcard ? new Object[] {11L, 12L, 21L} : new Object[] {21L},
              output.next().getValues());
        }
      }
    }
  }

  @Test
  public void fragmentsAlignRepeatedAndTaggedPathsByOccurrence() throws Exception {
    Field value = new Field("p.key", LONG);
    Field tagged = new Field("p.key", LONG, Collections.singletonMap("site", "a"));
    Header a = new Header(Field.KEY, Arrays.asList(value, value));
    Header b = new Header(Field.KEY, Arrays.asList(tagged, value));
    for (OperatorMemoryExecutor executor : executors) {
      PathUnion union = new PathUnion(EMPTY_SOURCE, EMPTY_SOURCE);
      try (RowStream rows =
          executor.executeBinaryOperator(
              union, input(a, 1, 10L, 20L), input(b, 2, 30L, 40L), null)) {
        assertArrayEquals(new Object[] {10L, 20L, null}, rows.next().getValues());
        assertArrayEquals(new Object[] {40L, null, 30L}, rows.next().getValues());
        assertFalse(rows.hasNext());
      }
      Join join = new Join(EMPTY_SOURCE, EMPTY_SOURCE);
      try (RowStream rows =
          executor.executeBinaryOperator(
              join, input(a, 1, 10L, 20L), input(b, 1, 30L, 40L), null)) {
        assertArrayEquals(new Object[] {40L, 20L, 30L}, rows.next().getValues());
      }
    }
    try (RowStream rows =
        new MergeFieldRowStreamWrapper(
            Arrays.asList(input(a, 1, 10L, 20L), input(b, 1, 30L, 40L)))) {
      assertArrayEquals(new Object[] {40L, 20L, 30L}, rows.next().getValues());
    }
  }

  @Test
  public void disjointFragmentsKeepTheBufferedLastKey() throws Exception {
    Header a = new Header(Field.KEY, singletonList(new Field("p.key", LONG)));
    Header b = new Header(Field.KEY, singletonList(new Field("p.KEY", LONG)));
    for (OperatorMemoryExecutor executor : executors) {
      Join join = new Join(EMPTY_SOURCE, EMPTY_SOURCE);
      try (RowStream rows =
          executor.executeBinaryOperator(join, input(a, 1, 10L), input(b, 2, 20L), null)) {
        assertArrayEquals(new Object[] {10L, null}, rows.next().getValues());
        assertTrue(rows.hasNext());
        assertArrayEquals(new Object[] {null, 20L}, rows.next().getValues());
        assertFalse(rows.hasNext());
      }
    }
  }

  @Test
  public void filteredStorageColumnsAreNotAnExplicitKeyProjection() throws Exception {
    Header filtered = new Header(Field.KEY, Collections.emptyList());
    assertFalse(new ClearEmptyRowStreamWrapper(input(filtered, 1)).hasNext());
    Header values = new Header(Field.KEY, singletonList(new Field("p.v", LONG)));
    for (List<Header> inputs :
        Arrays.asList(Arrays.asList(filtered, values), Arrays.asList(values, filtered))) {
      Header merged = Header.mergeFragments(inputs);
      assertFalse(merged.isRetainAllNullRows());
      assertFalse(new ClearEmptyRowStreamWrapper(input(merged, 1, (Object) null)).hasNext());
    }
    Header keyOnly = new Header(Field.KEY, Collections.emptyList(), singletonList(ROW_KEY));
    assertTrue(new ClearEmptyRowStreamWrapper(input(keyOnly, 1)).hasNext());
  }

  @Test
  public void explicitNullRowsAndKeyOnlyRowsSurviveSparseFiltering() throws Exception {
    List<Field> fields = singletonList(new Field("p.key", LONG));
    Header sparse = new Header(Field.KEY, fields);
    assertFalse(new ClearEmptyRowStreamWrapper(input(sparse, 1, (Object) null)).hasNext());
    Header keep = new Header(Field.KEY, fields, null, true);
    for (Header header : Arrays.asList(sparse, keep, Header.EMPTY_HEADER_WITH_KEY)) {
      for (OperatorMemoryExecutor executor : executors) {
        RowStream source = input(header, 1, new Object[header.getFieldSize()]);
        if (header.isRetainAllNullRows()) {
          source = new ClearEmptyRowStreamWrapper(source);
        }
        Project project = new Project(EMPTY_SOURCE, singletonList("p.*"), null);
        try (RowStream rows = executor.executeUnaryOperator(project, source, null)) {
          assertTrue(rows.hasNext());
          assertEquals(1, rows.next().getKey());
          assertFalse(rows.hasNext());
        }
      }
    }
  }
}
