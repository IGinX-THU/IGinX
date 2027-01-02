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
package cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.buffer;

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.write.ColumnDataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawData;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawDataType;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RowDataView;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.Bitmap;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import com.google.common.collect.TreeRangeSet;
import java.io.IOException;
import java.util.*;
import org.junit.jupiter.api.Test;

public class MemTableTest {
  private static final String[] PATHS = {"d.b0", "d.d1", "d.f2", "d.i3", "d.l4", "d.s5"};
  private static final DataType[] TYPES = {
    DataType.BOOLEAN,
    DataType.DOUBLE,
    DataType.FLOAT,
    DataType.INTEGER,
    DataType.LONG,
    DataType.BINARY
  };
  private static final Field[] FIELDS = new Field[PATHS.length];

  static {
    for (int i = 0; i < PATHS.length; i++)
      FIELDS[i] = new Field(PATHS[i], TYPES[i], Collections.emptyMap());
  }

  /** A write of the given columns, as rows or as columns. Cells are indexed [row][column]. */
  private static DataView view(boolean asColumns, int[] columns, long[] keys, Object[][] cells) {
    List<String> paths = new ArrayList<>();
    List<DataType> types = new ArrayList<>();
    for (int column : columns) {
      paths.add(PATHS[column]);
      types.add(TYPES[column]);
    }
    List<Long> keyList = new ArrayList<>();
    for (long key : keys) keyList.add(key);
    int outer = asColumns ? columns.length : keys.length;
    int inner = asColumns ? keys.length : columns.length;
    Object[] values = new Object[outer];
    List<Bitmap> bitmaps = new ArrayList<>();
    for (int i = 0; i < outer; i++) {
      Bitmap bitmap = new Bitmap(inner);
      List<Object> present = new ArrayList<>();
      for (int j = 0; j < inner; j++) {
        Object cell = asColumns ? cells[j][i] : cells[i][j];
        if (cell == null) continue;
        bitmap.mark(j);
        present.add(cell);
      }
      values[i] = present.toArray();
      bitmaps.add(bitmap);
    }
    RawData raw =
        new RawData(
            paths,
            null,
            keyList,
            values,
            types,
            bitmaps,
            asColumns ? RawDataType.Column : RawDataType.Row);
    return asColumns
        ? new ColumnDataView(raw, 0, columns.length, 0, keys.length)
        : new RowDataView(raw, 0, columns.length, 0, keys.length);
  }

  private static Object random(Random random, DataType type) {
    switch (type) {
      case BOOLEAN:
        return random.nextBoolean();
      case DOUBLE:
        return random.nextInt(4) == 0 ? Double.NaN : random.nextInt(50) / 4.0;
      case FLOAT:
        return (float) random.nextInt(9);
      case INTEGER:
        return random.nextInt();
      case LONG:
        return (long) random.nextInt(1000);
      default:
        byte[] bytes = new byte[random.nextInt(5)];
        random.nextBytes(bytes);
        return bytes;
    }
  }

  /** What a buffer must show: for every key the newest value of every field that is not deleted. */
  private static final class Model {
    final TreeMap<Long, Object[]> rows = new TreeMap<>();
    final TreeSet<Long> written = new TreeSet<>(); // keys of the buffer, visible or not

    Model copy() {
      Model copy = new Model();
      rows.forEach((key, cells) -> copy.rows.put(key, cells.clone()));
      copy.written.addAll(written);
      return copy;
    }

    void insert(int[] columns, long[] keys, Object[][] cells) {
      for (int r = 0; r < keys.length; r++) {
        for (int c = 0; c < columns.length; c++) {
          if (cells[r][c] == null) continue;
          rows.computeIfAbsent(keys[r], key -> new Object[FIELDS.length])[columns[c]] = cells[r][c];
          written.add(keys[r]);
        }
      }
    }

    void delete(Set<Integer> columns, RangeSet<Long> ranges) {
      rows.forEach(
          (key, cells) -> {
            if (ranges.contains(key)) for (int column : columns) cells[column] = null;
          });
      if (live().isEmpty()) {
        rows.clear();
        written.clear();
      }
    }

    Set<Field> live() {
      Set<Field> live = new HashSet<>();
      for (Object[] cells : rows.values())
        for (int i = 0; i < cells.length; i++) if (cells[i] != null) live.add(FIELDS[i]);
      return live;
    }

    List<Object[]> scan(List<Field> fields) {
      List<Object[]> result = new ArrayList<>();
      rows.forEach(
          (key, cells) -> {
            Object[] row = new Object[fields.size() + 1];
            row[0] = key;
            boolean any = false;
            for (int i = 0; i < fields.size(); i++) {
              row[i + 1] = cells[Arrays.asList(FIELDS).indexOf(fields.get(i))];
              any |= row[i + 1] != null;
            }
            if (any) result.add(row);
          });
      return result;
    }
  }

  private static void assertRows(String what, List<Object[]> expected, List<Object[]> actual) {
    assertEquals(expected.size(), actual.size(), what + ": rows");
    for (int r = 0; r < expected.size(); r++) {
      Object[] a = expected.get(r), b = actual.get(r);
      for (int i = 0; i < a.length; i++) {
        if (a[i] instanceof byte[])
          assertArrayEquals((byte[]) a[i], (byte[]) b[i], what + ": row " + r + " cell " + i);
        else assertEquals(a[i], b[i], what + ": row " + r + " cell " + i);
      }
    }
  }

  private static List<Object[]> rows(MemTable table, List<Field> fields) throws Exception {
    List<Object[]> result = new ArrayList<>();
    try (RowStream stream = table.scan(fields)) {
      while (stream.hasNext()) {
        Row row = stream.next();
        Object[] cells = new Object[fields.size() + 1];
        cells[0] = row.getKey();
        System.arraycopy(row.getValues(), 0, cells, 1, fields.size());
        result.add(cells);
      }
    }
    return result;
  }

  /** The same rows, taken from the arrays a segment writer is given. */
  private static List<Object[]> columns(MemTable table, List<Field> fields) {
    MemTable.Columns columns = ((MemTable.ColumnRows) table.scan(fields)).columns();
    List<Object[]> result = new ArrayList<>();
    for (int r = 0; r < columns.rows; r++) {
      Object[] cells = new Object[fields.size() + 1];
      cells[0] = columns.keys[r];
      for (int i = 0; i < fields.size(); i++) {
        if (columns.present[i] != null && !columns.present[i][r]) continue;
        switch (fields.get(i).getType()) {
          case BOOLEAN:
            cells[i + 1] = ((boolean[]) columns.data[i])[r];
            break;
          case DOUBLE:
            cells[i + 1] = ((double[]) columns.data[i])[r];
            break;
          case FLOAT:
            cells[i + 1] = ((float[]) columns.data[i])[r];
            break;
          case INTEGER:
            cells[i + 1] = ((int[]) columns.data[i])[r];
            break;
          case LONG:
            cells[i + 1] = ((long[]) columns.data[i])[r];
            break;
          default:
            cells[i + 1] = ((byte[][]) columns.data[i])[r];
        }
      }
      result.add(cells);
    }
    return result;
  }

  private static void check(String what, Model model, MemTable table, Random random)
      throws Exception {
    Set<Field> live = model.live();
    assertEquals(live, new HashSet<>(table.fields()), what);
    assertEquals(live.isEmpty(), table.empty(), what);
    if (live.isEmpty()) return;
    assertEquals((long) model.written.first(), table.first(), what);
    assertEquals((long) model.written.last(), table.last(), what);
    assertEquals(model.written.size(), table.physicalRows(), what);
    List<Field> all = new ArrayList<>(table.fields());
    assertRows(what + " all fields", model.scan(all), rows(table, all));
    assertRows(what + " all fields as columns", model.scan(all), columns(table, all));
    List<Field> some = new ArrayList<>();
    for (Field field : all) if (random.nextBoolean()) some.add(field);
    if (some.isEmpty()) some.add(all.get(random.nextInt(all.size())));
    assertRows(what + " " + some, model.scan(some), rows(table, some));
    assertRows(what + " " + some + " as columns", model.scan(some), columns(table, some));
  }

  private static final class Write {
    int[] columns;
    long[] keys;
    Object[][] cells;
    DataView view;
  }

  private static Write write(Random random, long after, boolean ordered) {
    Write write = new Write();
    List<Integer> picked = new ArrayList<>();
    for (int i = 0; i < FIELDS.length; i++) if (random.nextInt(3) > 0) picked.add(i);
    if (picked.isEmpty()) picked.add(random.nextInt(FIELDS.length));
    write.columns = picked.stream().mapToInt(Integer::intValue).toArray();
    int rows = 1 + random.nextInt(40);
    write.keys = new long[rows];
    long key = after;
    for (int r = 0; r < rows; r++)
      write.keys[r] = ordered ? (key += 1 + random.nextInt(3)) : random.nextInt(150);
    boolean dense = random.nextBoolean();
    write.cells = new Object[rows][write.columns.length];
    for (int r = 0; r < rows; r++)
      for (int c = 0; c < write.columns.length; c++)
        if (dense || random.nextInt(3) > 0)
          write.cells[r][c] = random(random, TYPES[write.columns[c]]);
    write.view = view(random.nextBoolean(), write.columns, write.keys, write.cells);
    return write;
  }

  private static RangeSet<Long> ranges(Random random) {
    RangeSet<Long> ranges = TreeRangeSet.create();
    for (int i = random.nextInt(2); i >= 0; i--) {
      long low = random.nextInt(160) - 5, high = low + random.nextInt(60);
      ranges.add(random.nextBoolean() ? Range.closed(low, high) : Range.openClosed(low, high));
    }
    if (random.nextInt(8) == 0) ranges.add(Range.all());
    return ranges;
  }

  @Test
  public void randomWritesAndDeletesMatchTheModel() throws Exception {
    for (int seed = 0; seed < 40; seed++) {
      Random random = new Random(seed);
      // Some buffers only ever see ordered, complete rows; that is the path without any copy.
      boolean alwaysOrdered = seed % 4 == 0;
      Model model = new Model();
      MemTable table = new MemTable();
      List<MemTable> generations = new ArrayList<>();
      List<Model> seen = new ArrayList<>();
      for (int step = 0; step < 120; step++) {
        String what = "seed " + seed + " step " + step;
        int action = random.nextInt(20);
        if (action < 15) {
          long after = model.written.isEmpty() ? 0 : model.written.last();
          Write write = write(random, after, alwaysOrdered || random.nextInt(3) > 0);
          Map<String, Field> schema = new HashMap<>();
          for (Field field : table.fields()) schema.put(field.getFullName(), field);
          table = table.insert(MemTable.prepare(write.view, schema));
          model.insert(write.columns, write.keys, write.cells);
        } else if (action < 19 && !alwaysOrdered) {
          Set<Integer> columns = new HashSet<>();
          for (int i = 0; i < FIELDS.length; i++) if (random.nextInt(3) == 0) columns.add(i);
          RangeSet<Long> ranges = ranges(random);
          table =
              table.delete(field -> columns.contains(Arrays.asList(FIELDS).indexOf(field)), ranges);
          model.delete(columns, ranges);
        } else if (action == 19) {
          // What a flush leaves behind.
          table = new MemTable();
          model = new Model();
        }
        check(what, model, table, random);
        if (step % 10 == 0) {
          generations.add(table);
          seen.add(model.copy());
        }
      }
      // Whatever was written later, an earlier generation still shows what it showed then.
      for (int i = 0; i < generations.size(); i++)
        check("seed " + seed + " generation " + i, seen.get(i), generations.get(i), random);
    }
  }

  @Test
  public void anAbandonedInsertLeavesNoTrace() throws Exception {
    Random random = new Random(7);
    Model model = new Model();
    MemTable table = new MemTable();
    for (int step = 0; step < 60; step++) {
      long after = model.written.isEmpty() ? 0 : model.written.last();
      Map<String, Field> schema = new HashMap<>();
      for (Field field : table.fields()) schema.put(field.getFullName(), field);
      // A generation that is never published, as after a failure half way through an insert.
      Write lost = write(random, after, random.nextBoolean());
      table.insert(MemTable.prepare(lost.view, schema));
      Write kept = write(random, after, random.nextBoolean());
      table = table.insert(MemTable.prepare(kept.view, schema));
      model.insert(kept.columns, kept.keys, kept.cells);
      check("step " + step, model, table, random);
    }
  }

  @Test
  public void orderedCompleteRowsAreHandedOverWithoutACopy() throws Exception {
    MemTable table = new MemTable();
    int[] columns = {1, 4};
    for (int batch = 0; batch < 3; batch++) {
      long[] keys = new long[100];
      Object[][] cells = new Object[100][];
      for (int r = 0; r < 100; r++) {
        keys[r] = batch * 100 + r;
        cells[r] = new Object[] {keys[r] / 2.0, keys[r] * 3};
      }
      table =
          table.insert(MemTable.prepare(view(batch == 1, columns, keys, cells), new HashMap<>()));
    }
    List<Field> fields = Arrays.asList(FIELDS[1], FIELDS[4]);
    MemTable.Columns first = ((MemTable.ColumnRows) table.scan(fields)).columns();
    MemTable.Columns second = ((MemTable.ColumnRows) table.scan(fields)).columns();
    assertEquals(300, first.rows);
    assertNull(first.present[0]);
    assertNull(first.present[1]);
    assertSame(first.keys, second.keys);
    assertSame(first.data[0], second.data[0]);
    assertSame(first.data[1], second.data[1]);
    assertEquals(299 / 2.0, ((double[]) first.data[0])[299]);
    assertEquals(299 * 3L, ((long[]) first.data[1])[299]);
  }

  @Test
  public void conflictingTypesAreRejectedBeforeAnythingIsBuffered() {
    DataView view = view(false, new int[] {4}, new long[] {1}, new Object[][] {{5L}});
    Map<String, Field> schema = new HashMap<>();
    schema.put(PATHS[4], new Field(PATHS[4], DataType.DOUBLE, Collections.emptyMap()));
    assertThrows(IOException.class, () -> MemTable.prepare(view, schema));
  }
}
