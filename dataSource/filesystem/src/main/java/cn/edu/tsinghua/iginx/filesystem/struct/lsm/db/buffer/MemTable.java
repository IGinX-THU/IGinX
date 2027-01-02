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

import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.engine.shared.data.write.*;
import cn.edu.tsinghua.iginx.filesystem.common.FileSystemRowStream;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import java.io.IOException;
import java.util.*;
import java.util.function.Predicate;

/**
 * Sparse writes that are not in a segment yet, one array per column.
 *
 * <p>Values are appended in the order they arrive and are never changed afterwards. A generation is
 * the prefix it saw of those arrays, so a reader needs no copy and no lock, and the writer needs no
 * copy either. Only the newest generation of a buffer may be inserted into.
 *
 * <p>Keys are put in order, and several writes of one key are folded into one row, only when the
 * buffer is read. For data that arrives in key order this costs nothing, and a segment writer can
 * take the arrays as they are, see {@link ColumnRows}.
 */
public final class MemTable {
  // What a value is charged against the capacity of the buffer, besides its own bytes. The charge
  // predates the arrays and is kept so that segments keep the size they had.
  private static final int CELL_BYTES = 64;
  private static final int DOUBLE = 0, LONG = 1, INTEGER = 2, FLOAT = 3, BOOLEAN = 4, BINARY = 5;

  /** Arrays shared by the generations of one buffer. Only the writer appends to them. */
  private static final class Store {
    long[] keys = new long[1024];
    final Map<Field, Col> columns = new HashMap<>();
    final List<Col> order = new ArrayList<>();
  }

  /** The values of one field in arrival order, without gaps. */
  private static final class Col {
    final Field field;
    final int kind, index;
    Object data; // double[], long[], int[], float[], boolean[] or byte[][]
    int[] rows; // the row of each value; null while value j belongs to row j

    Col(Field field, int index) {
      this.field = field;
      this.index = index;
      kind = kindOf(field.getType());
      data = allocate(kind, 256);
    }
  }

  // What this generation sees. Nothing below is changed once the generation is published.
  private final Store store;
  private final int size;
  private final long[] keys;
  private final Field[] fields;
  private final int[] kinds;
  private final Object[] data;
  private final int[][] rowsOf;
  private final int[] counts;
  private final Map<Field, Integer> index;
  private final Map<Field, BitSet> hidden; // by value, only for fields with a deleted value
  private final Set<Field> live; // fields that still have a visible value
  private final boolean ascending; // every key is larger than the one before it
  private final long first, last, bytes;
  private volatile Sorted sorted;

  /** Key order of a buffer whose rows did not arrive in it. */
  private static final class Sorted {
    int rows;
    long[] keys;
    int[] rank; // the output row of every buffered row
  }

  public MemTable() {
    store = new Store();
    size = 0;
    keys = store.keys;
    fields = new Field[0];
    kinds = new int[0];
    data = new Object[0];
    rowsOf = new int[0][];
    counts = new int[0];
    index = Collections.emptyMap();
    hidden = Collections.emptyMap();
    live = Collections.emptySet();
    ascending = true;
    first = Long.MAX_VALUE;
    last = Long.MIN_VALUE;
    bytes = 0;
  }

  private MemTable(
      MemTable previous,
      int size,
      int[] counts,
      boolean ascending,
      long first,
      long last,
      long bytes,
      Map<Field, Integer> index,
      Map<Field, BitSet> hidden,
      Set<Field> live) {
    store = previous.store;
    this.size = size;
    this.counts = counts;
    this.ascending = ascending;
    this.first = first;
    this.last = last;
    this.bytes = bytes;
    this.index = index;
    this.hidden = hidden;
    this.live = live;
    keys = store.keys;
    int n = counts.length;
    fields = new Field[n];
    kinds = new int[n];
    data = new Object[n];
    rowsOf = new int[n][];
    for (int i = 0; i < n; i++) {
      Col c = store.order.get(i);
      fields[i] = c.field;
      kinds[i] = c.kind;
      data[i] = c.data;
      rowsOf[i] = c.rows;
    }
  }

  private static int kindOf(DataType type) {
    switch (type) {
      case DOUBLE:
        return DOUBLE;
      case LONG:
        return LONG;
      case INTEGER:
        return INTEGER;
      case FLOAT:
        return FLOAT;
      case BOOLEAN:
        return BOOLEAN;
      default:
        return BINARY;
    }
  }

  private static Object allocate(int kind, int length) {
    switch (kind) {
      case DOUBLE:
        return new double[length];
      case LONG:
        return new long[length];
      case INTEGER:
        return new int[length];
      case FLOAT:
        return new float[length];
      case BOOLEAN:
        return new boolean[length];
      default:
        return new byte[length][];
    }
  }

  private static Object resize(int kind, Object array, int length) {
    switch (kind) {
      case DOUBLE:
        return Arrays.copyOf((double[]) array, length);
      case LONG:
        return Arrays.copyOf((long[]) array, length);
      case INTEGER:
        return Arrays.copyOf((int[]) array, length);
      case FLOAT:
        return Arrays.copyOf((float[]) array, length);
      case BOOLEAN:
        return Arrays.copyOf((boolean[]) array, length);
      default:
        return Arrays.copyOf((byte[][]) array, length);
    }
  }

  public boolean empty() {
    return size == 0;
  }

  /** Distinct keys, whether or not their values are still visible. */
  public int physicalRows() {
    return ascending ? size : sorted().rows;
  }

  public long bytes() {
    return bytes;
  }

  /** Fields that have a visible value. */
  public Set<Field> fields() {
    return live;
  }

  public long first() {
    if (size == 0) throw new NoSuchElementException();
    return first;
  }

  public long last() {
    if (size == 0) throw new NoSuchElementException();
    return last;
  }

  /** One write, already checked and copied into arrays of its own. */
  public static final class Batch {
    private long[] keys;
    private int rows;
    private Field[] fields;
    private Object[] values;
    private int[][] rowsOf; // null where value j of the field belongs to row j of the batch
    private int[] counts;
    private long bytes, first = Long.MAX_VALUE, last = Long.MIN_VALUE;
    private boolean ascending = true;

    private Batch() {}
  }

  public static Batch prepare(DataView data, Map<String, Field> schema) throws IOException {
    Batch batch = new Batch();
    int paths = data.getPathNum(), keys = data.getKeySize();
    Field[] fields = new Field[paths];
    Map<String, Field> added = new HashMap<>();
    for (int i = 0; i < paths; i++) {
      Map<String, String> tags = data.getTags(i);
      Field field =
          new Field(
              data.getPath(i),
              data.getDataType(i),
              tags == null ? Collections.emptyMap() : new TreeMap<>(tags));
      Field known = schema.get(field.getFullName());
      if (known == null) known = added.put(field.getFullName(), field);
      if (known != null && !field.equals(known))
        throw new IOException("Type conflict for " + field.getFullName());
      fields[i] = field;
    }
    int[] kinds = new int[paths], counts = new int[paths], capacities = new int[paths];
    Object[] values = new Object[paths];
    int[][] rowsOf = new int[paths][];
    for (int i = 0; i < paths; i++) kinds[i] = kindOf(fields[i].getType());
    boolean[] used = new boolean[keys];
    long bytes = 0;
    boolean column = data.isColumnData();
    int outer = column ? paths : keys, inner = column ? keys : paths;
    for (int i = 0; i < outer; i++) {
      BitmapView bits = data.getBitmapView(i);
      int offset = 0;
      for (int j = 0; j < inner; j++) {
        if (!bits.get(j)) continue;
        Object value = data.getValue(i, offset++);
        if (value == null) continue;
        int path = column ? i : j, row = column ? j : i, n = counts[path];
        if (n == capacities[path]) {
          // Room is made as values come, so that a wide and sparse write stays small.
          int room = Math.min(keys, Math.max(64, n * 2));
          values[path] =
              n == 0 ? allocate(kinds[path], room) : resize(kinds[path], values[path], room);
          if (rowsOf[path] != null) rowsOf[path] = Arrays.copyOf(rowsOf[path], room);
          capacities[path] = room;
        }
        // A field with a value in every row so far needs no list of rows.
        if (rowsOf[path] != null) {
          rowsOf[path][n] = row;
        } else if (n != row) {
          int[] list = rowsOf[path] = new int[capacities[path]];
          for (int k = 0; k < n; k++) list[k] = k;
          list[n] = row;
        }
        switch (kinds[path]) {
          case DOUBLE:
            ((double[]) values[path])[n] = (Double) value;
            bytes += CELL_BYTES + 8;
            break;
          case LONG:
            ((long[]) values[path])[n] = (Long) value;
            bytes += CELL_BYTES + 8;
            break;
          case INTEGER:
            ((int[]) values[path])[n] = (Integer) value;
            bytes += CELL_BYTES + 8;
            break;
          case FLOAT:
            ((float[]) values[path])[n] = (Float) value;
            bytes += CELL_BYTES + 8;
            break;
          case BOOLEAN:
            ((boolean[]) values[path])[n] = (Boolean) value;
            bytes += CELL_BYTES + 8;
            break;
          default:
            byte[] cell = ((byte[]) value).clone();
            ((byte[][]) values[path])[n] = cell;
            bytes += CELL_BYTES + cell.length;
        }
        counts[path] = n + 1;
        used[row] = true;
      }
    }
    // Rows without a value are not rows of the buffer.
    int rows = 0;
    int[] moved = null;
    for (int r = 0; r < keys; r++) {
      if (used[r]) {
        if (moved != null) moved[r] = rows;
        rows++;
      } else if (moved == null) {
        moved = new int[keys];
        for (int k = 0; k < r; k++) moved[k] = k;
      }
    }
    long[] batchKeys = new long[rows];
    long previous = 0;
    for (int r = 0, at = 0; r < keys; r++) {
      if (!used[r]) continue;
      long key = data.getKey(r);
      if (at > 0 && key <= previous) batch.ascending = false;
      batch.first = Math.min(batch.first, key);
      batch.last = Math.max(batch.last, key);
      batchKeys[at++] = previous = key;
    }
    if (moved != null) {
      for (int p = 0; p < paths; p++) {
        int[] list = rowsOf[p];
        if (list == null) {
          list = rowsOf[p] = new int[counts[p]];
          for (int k = 0; k < counts[p]; k++) list[k] = k;
        }
        for (int k = 0; k < counts[p]; k++) list[k] = moved[list[k]];
      }
    }
    for (int p = 0; p < paths; p++)
      if (rowsOf[p] == null && counts[p] != rows) {
        // Only the first rows have a value, which the missing list of rows would hide.
        int[] list = rowsOf[p] = new int[counts[p]];
        for (int k = 0; k < counts[p]; k++) list[k] = k;
      }
    batch.keys = batchKeys;
    batch.rows = rows;
    batch.fields = fields;
    batch.values = values;
    batch.rowsOf = rowsOf;
    batch.counts = counts;
    batch.bytes = bytes;
    return batch;
  }

  /**
   * A generation that also holds the batch. Nothing this generation shows changes: the batch goes
   * behind what it has seen of the shared arrays, or into larger copies of them. An insert that
   * fails half way therefore leaves no trace, and the next one starts where this generation ends.
   */
  public MemTable insert(Batch batch) {
    if (batch.rows == 0) return this;
    Store s = store;
    int at = size, n = batch.rows;
    if (at + n > s.keys.length)
      s.keys = Arrays.copyOf(s.keys, Math.max(at + n, s.keys.length + (s.keys.length >> 1)));
    System.arraycopy(batch.keys, 0, s.keys, at, n);
    Map<Field, Integer> nextIndex = index;
    Set<Field> nextLive = live;
    for (int p = 0; p < batch.fields.length; p++) {
      if (batch.counts[p] == 0) continue;
      Field field = batch.fields[p];
      Col c = s.columns.get(field);
      if (c == null) {
        c = new Col(field, s.order.size());
        s.columns.put(field, c);
        s.order.add(c);
      }
      if (!nextIndex.containsKey(field)) {
        if (nextIndex == index) nextIndex = new HashMap<>(index);
        nextIndex.put(field, c.index);
      }
      if (!nextLive.contains(field)) {
        if (nextLive == live) nextLive = new LinkedHashSet<>(live);
        nextLive.add(field);
      }
    }
    // How far this generation has read every column, not how far an earlier attempt wrote.
    int[] nextCounts = Arrays.copyOf(counts, s.order.size());
    for (int p = 0; p < batch.fields.length; p++) {
      int count = batch.counts[p];
      if (count == 0) continue;
      Col c = s.columns.get(batch.fields[p]);
      int have = nextCounts[c.index], need = have + count;
      if (need > capacity(c.kind, c.data))
        c.data = resize(c.kind, c.data, Math.max(need, have + (have >> 1) + 16));
      System.arraycopy(batch.values[p], 0, c.data, have, count);
      int[] list = batch.rowsOf[p];
      if (c.rows == null && (have != at || list != null)) {
        // From here on the field no longer has one value for every row.
        int[] rows = new int[Math.max(need, have + (have >> 1) + 16)];
        for (int k = 0; k < have; k++) rows[k] = k;
        c.rows = rows;
      }
      if (c.rows != null) {
        if (need > c.rows.length)
          c.rows = Arrays.copyOf(c.rows, Math.max(need, have + (have >> 1) + 16));
        int[] rows = c.rows;
        if (list == null) for (int k = 0; k < count; k++) rows[have + k] = at + k;
        else for (int k = 0; k < count; k++) rows[have + k] = at + list[k];
      }
      nextCounts[c.index] = need;
    }
    return new MemTable(
        this,
        at + n,
        nextCounts,
        ascending && batch.ascending && (at == 0 || batch.keys[0] > last),
        Math.min(first, batch.first),
        Math.max(last, batch.last),
        bytes + batch.bytes,
        nextIndex,
        hidden,
        nextLive);
  }

  private static int capacity(int kind, Object array) {
    switch (kind) {
      case DOUBLE:
        return ((double[]) array).length;
      case LONG:
        return ((long[]) array).length;
      case INTEGER:
        return ((int[]) array).length;
      case FLOAT:
        return ((float[]) array).length;
      case BOOLEAN:
        return ((boolean[]) array).length;
      default:
        return ((byte[][]) array).length;
    }
  }

  public MemTable delete(Predicate<Field> matches, RangeSet<Long> ranges) {
    if (size == 0) return this;
    boolean all = ranges.encloses(Range.closed(first, last));
    Map<Field, BitSet> nextHidden = hidden;
    Set<Field> nextLive = live;
    for (Field field : live) {
      if (!matches.test(field)) continue;
      int column = index.get(field), count = counts[column];
      int[] rows = rowsOf[column];
      BitSet before = hidden.get(field), mask = null;
      // Every buffered value of the key goes, so that an older one cannot show up again.
      for (int j = before == null ? 0 : before.nextClearBit(0);
          j < count;
          j = before == null ? j + 1 : before.nextClearBit(j + 1)) {
        if (!all && !ranges.contains(keys[rows == null ? j : rows[j]])) continue;
        if (mask == null) mask = before == null ? new BitSet(count) : (BitSet) before.clone();
        mask.set(j);
      }
      if (mask == null) continue;
      if (nextHidden == hidden) nextHidden = new HashMap<>(hidden);
      nextHidden.put(field, mask);
      if (mask.cardinality() >= count) {
        if (nextLive == live) nextLive = new LinkedHashSet<>(live);
        nextLive.remove(field);
      }
    }
    if (nextHidden == hidden) return this;
    if (nextLive.isEmpty()) return new MemTable();
    return new MemTable(
        this, size, counts, ascending, first, last, bytes, index, nextHidden, nextLive);
  }

  private Sorted sorted() {
    Sorted result = sorted;
    if (result != null) return result;
    int n = size;
    long[] sortedKeys = Arrays.copyOf(keys, n), spareKeys = new long[n];
    int[] rows = new int[n], spareRows = new int[n];
    for (int i = 0; i < n; i++) rows[i] = i;
    // A stable merge sort: writes of one key stay in the order they arrived.
    for (int width = 1; width < n; width <<= 1) {
      for (int low = 0; low < n; low += 2 * width) {
        int mid = Math.min(low + width, n), high = Math.min(low + 2 * width, n);
        if (mid >= high || sortedKeys[mid - 1] <= sortedKeys[mid]) {
          System.arraycopy(sortedKeys, low, spareKeys, low, high - low);
          System.arraycopy(rows, low, spareRows, low, high - low);
          continue;
        }
        int a = low, b = mid, to = low;
        while (a < mid && b < high) {
          if (sortedKeys[b] < sortedKeys[a]) {
            spareKeys[to] = sortedKeys[b];
            spareRows[to++] = rows[b++];
          } else {
            spareKeys[to] = sortedKeys[a];
            spareRows[to++] = rows[a++];
          }
        }
        while (a < mid) {
          spareKeys[to] = sortedKeys[a];
          spareRows[to++] = rows[a++];
        }
        while (b < high) {
          spareKeys[to] = sortedKeys[b];
          spareRows[to++] = rows[b++];
        }
      }
      long[] k = sortedKeys;
      sortedKeys = spareKeys;
      spareKeys = k;
      int[] r = rows;
      rows = spareRows;
      spareRows = r;
    }
    result = new Sorted();
    result.rank = new int[n];
    int out = -1;
    for (int i = 0; i < n; i++) {
      if (i == 0 || sortedKeys[i] != sortedKeys[i - 1]) sortedKeys[++out] = sortedKeys[i];
      result.rank[rows[i]] = out;
    }
    result.rows = out + 1;
    result.keys = sortedKeys;
    return sorted = result;
  }

  /** Rows in key order as one array per field. Arrays may be longer than {@link #rows}. */
  public static final class Columns {
    public final int rows;
    public final long[] keys;
    public final List<Field> fields;
    /** double[], long[], int[], float[], boolean[] or byte[][], one per field. */
    public final Object[] data;
    /** Which rows have a value; null where every row has one. */
    public final boolean[][] present;

    public Columns(int rows, long[] keys, List<Field> fields, Object[] data, boolean[][] present) {
      this.rows = rows;
      this.keys = keys;
      this.fields = fields;
      this.data = data;
      this.present = present;
    }
  }

  private Columns columns(List<Field> requested) {
    Sorted order = ascending ? null : sorted();
    int rows = order == null ? size : order.rows;
    long[] outKeys = order == null ? keys : order.keys;
    int[] rank = order == null ? null : order.rank;
    int n = requested.size();
    Object[] out = new Object[n];
    boolean[][] present = new boolean[n][];
    boolean complete = false;
    for (int i = 0; i < n; i++) {
      Field field = requested.get(i);
      Integer column = index.get(field);
      int kind = kindOf(field.getType());
      if (column == null) {
        out[i] = allocate(kind, rows);
        present[i] = new boolean[rows];
        continue;
      }
      int count = counts[column];
      int[] list = rowsOf[column];
      BitSet mask = hidden.get(field);
      Object source = data[column];
      if (rank == null && list == null && mask == null && count == rows) {
        out[i] = source; // as buffered
        complete = true;
        continue;
      }
      Object target = allocate(kind, rows);
      boolean[] has = new boolean[rows];
      int filled = 0;
      for (int j = 0; j < count; j++) {
        if (mask != null && mask.get(j)) continue;
        int row = list == null ? j : list[j];
        if (rank != null) row = rank[row];
        // A later write of the same key and field replaces the earlier one.
        if (!has[row]) {
          has[row] = true;
          filled++;
        }
        switch (kind) {
          case DOUBLE:
            ((double[]) target)[row] = ((double[]) source)[j];
            break;
          case LONG:
            ((long[]) target)[row] = ((long[]) source)[j];
            break;
          case INTEGER:
            ((int[]) target)[row] = ((int[]) source)[j];
            break;
          case FLOAT:
            ((float[]) target)[row] = ((float[]) source)[j];
            break;
          case BOOLEAN:
            ((boolean[]) target)[row] = ((boolean[]) source)[j];
            break;
          default:
            ((byte[][]) target)[row] = ((byte[][]) source)[j];
        }
      }
      out[i] = target;
      if (filled == rows) complete = true;
      else present[i] = has;
    }
    if (complete || rows == 0) return new Columns(rows, outKeys, requested, out, present);
    // No field covers every row: drop the rows that have no value at all.
    int kept = 0;
    int[] from = new int[rows];
    for (int r = 0; r < rows; r++) {
      boolean any = false;
      for (int i = 0; i < n && !any; i++) any = present[i][r];
      if (any) from[kept++] = r;
    }
    if (kept == rows) return new Columns(rows, outKeys, requested, out, present);
    long[] keptKeys = new long[kept];
    for (int r = 0; r < kept; r++) keptKeys[r] = outKeys[from[r]];
    for (int i = 0; i < n; i++) {
      int kind = kindOf(requested.get(i).getType());
      Object target = allocate(kind, kept);
      boolean[] has = new boolean[kept];
      for (int r = 0; r < kept; r++) {
        int row = from[r];
        if (!(has[r] = present[i][row])) continue;
        switch (kind) {
          case DOUBLE:
            ((double[]) target)[r] = ((double[]) out[i])[row];
            break;
          case LONG:
            ((long[]) target)[r] = ((long[]) out[i])[row];
            break;
          case INTEGER:
            ((int[]) target)[r] = ((int[]) out[i])[row];
            break;
          case FLOAT:
            ((float[]) target)[r] = ((float[]) out[i])[row];
            break;
          case BOOLEAN:
            ((boolean[]) target)[r] = ((boolean[]) out[i])[row];
            break;
          default:
            ((byte[][]) target)[r] = ((byte[][]) out[i])[row];
        }
      }
      out[i] = target;
      present[i] = has;
    }
    return new Columns(kept, keptKeys, requested, out, present);
  }

  /** Rows of the buffer. A segment writer may ask for the arrays behind them instead. */
  public abstract static class ColumnRows extends FileSystemRowStream {
    public abstract Columns columns();
  }

  public RowStream scan(List<Field> fields) {
    Header header = new Header(Field.KEY, fields);
    int[] kinds = new int[fields.size()];
    for (int i = 0; i < kinds.length; i++) kinds[i] = kindOf(fields.get(i).getType());
    return new ColumnRows() {
      private Columns columns;
      private int row;

      @Override
      public Columns columns() {
        if (columns == null) columns = MemTable.this.columns(fields);
        return columns;
      }

      @Override
      public Header getHeader() {
        return header;
      }

      @Override
      public boolean hasNext() {
        return row < columns().rows;
      }

      @Override
      public Row next() {
        Columns c = columns();
        if (row >= c.rows) throw new NoSuchElementException();
        int r = row++;
        Object[] values = new Object[kinds.length];
        for (int i = 0; i < kinds.length; i++) {
          boolean[] has = c.present[i];
          if (has != null && !has[r]) continue;
          switch (kinds[i]) {
            case DOUBLE:
              values[i] = ((double[]) c.data[i])[r];
              break;
            case LONG:
              values[i] = ((long[]) c.data[i])[r];
              break;
            case INTEGER:
              values[i] = ((int[]) c.data[i])[r];
              break;
            case FLOAT:
              values[i] = ((float[]) c.data[i])[r];
              break;
            case BOOLEAN:
              values[i] = ((boolean[]) c.data[i])[r];
              break;
            default:
              values[i] = ((byte[][]) c.data[i])[r];
          }
        }
        return new Row(header, c.keys[r], values);
      }

      @Override
      public void close() {}
    };
  }
}
