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
import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.naive.NaiveOperatorMemoryExecutor;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream.StreamOperatorMemoryExecutor;
import cn.edu.tsinghua.iginx.engine.shared.data.read.ClearEmptyRowStreamWrapper;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.MergeFieldRowStreamWrapper;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.CrossJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Join;
import cn.edu.tsinghua.iginx.engine.shared.operator.PathUnion;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Reorder;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.Test;

public class StorageKeyProjectionTest {
  private final List<OperatorMemoryExecutor> executors =
      Arrays.asList(
          NaiveOperatorMemoryExecutor.getInstance(), StreamOperatorMemoryExecutor.getInstance());

  private static Table input(Header header, long key, Object... values) {
    return new Table(new Row(header, key, values));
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
  public void onlyMaterializedJoinKeysAreImplicitlyRetained() throws Exception {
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
              wildcard
                  ? Arrays.asList(SOURCE_KEY, VALUE, VALUE, SOURCE_KEY, VALUE)
                  : Arrays.asList(SOURCE_KEY, SOURCE_KEY, VALUE),
              output.getHeader().getColumnRoles());
          assertArrayEquals(
              wildcard ? new Object[] {1L, 11L, 12L, 2L, 21L} : new Object[] {1L, 2L, 21L},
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
