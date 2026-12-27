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
import com.google.common.collect.RangeSet;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

/**
 * Sorted, sparse writes. Prepare the batch before touching the index. The writer holds the snapshot
 * lock while installing it and only copies the tree if a reader still owns that index.
 */
public final class MemTable {
  private static final class Entry {
    final int position;
    final Map<Field, Object> values;

    Entry(int position, Map<Field, Object> values) {
      this.position = position;
      this.values = values;
    }
  }

  private final NavigableMap<Long, Entry> rows;
  // A delete can share the tree across generations. Pins follow that tree, not its masks.
  private final AtomicInteger pins;
  private final Map<Field, BitSet> hidden;
  private final Map<Field, Integer> counts;
  private int positions;
  private long bytes;

  public MemTable() {
    rows = new TreeMap<>();
    pins = new AtomicInteger();
    hidden = new LinkedHashMap<>();
    counts = new HashMap<>();
  }

  private MemTable(MemTable old, boolean copyRows) {
    rows = copyRows ? new TreeMap<>(old.rows) : old.rows;
    pins = copyRows ? new AtomicInteger() : old.pins;
    counts = new HashMap<>(old.counts);
    hidden = new LinkedHashMap<>(old.hidden);
    positions = old.positions;
    bytes = old.bytes;
  }

  public boolean empty() {
    return rows.isEmpty();
  }

  public int physicalRows() {
    return rows.size();
  }

  public long bytes() {
    return bytes;
  }

  public Set<Field> fields() {
    return counts.keySet();
  }

  public void pin() {
    pins.incrementAndGet();
  }

  public void release() {
    pins.decrementAndGet();
  }

  public static final class Batch {
    private final Map<Long, Map<Field, Object>> updates = new LinkedHashMap<>();
    private long bytes;
    private Field single;
    private long first = Long.MAX_VALUE, last = Long.MIN_VALUE;

    private Batch() {}

    public boolean empty() {
      return updates.isEmpty();
    }

    /** Writes the parsed cells, so a log does not depend on the layout of the original request. */
    public void write(DataOutput out) throws IOException {
      Map<Field, Integer> index = new LinkedHashMap<>();
      for (Map<Field, Object> cells : updates.values())
        for (Field field : cells.keySet()) index.putIfAbsent(field, index.size());
      out.writeInt(index.size());
      for (Field field : index.keySet()) {
        writeBytes(out, field.getName().getBytes(StandardCharsets.UTF_8));
        out.writeInt(field.getType().getValue());
        out.writeInt(field.getTags().size());
        for (Map.Entry<String, String> tag : field.getTags().entrySet()) {
          writeBytes(out, tag.getKey().getBytes(StandardCharsets.UTF_8));
          writeBytes(out, tag.getValue().getBytes(StandardCharsets.UTF_8));
        }
      }
      out.writeInt(updates.size());
      byte[] present = new byte[(index.size() + 7) / 8];
      for (Map.Entry<Long, Map<Field, Object>> row : updates.entrySet()) {
        out.writeLong(row.getKey());
        Arrays.fill(present, (byte) 0);
        for (Field field : row.getValue().keySet()) {
          int i = index.get(field);
          present[i / 8] |= 1 << i % 8;
        }
        out.write(present);
        for (Field field : index.keySet()) {
          Object value = row.getValue().get(field);
          if (value != null) writeValue(out, field.getType(), value);
        }
      }
    }

    public static Batch read(DataInput in) throws IOException {
      Batch batch = new Batch();
      List<Field> fields = new ArrayList<>();
      for (int i = in.readInt(); i > 0; i--) {
        String name = new String(readBytes(in), StandardCharsets.UTF_8);
        DataType type = DataType.findByValue(in.readInt());
        Map<String, String> tags = new TreeMap<>();
        for (int j = in.readInt(); j > 0; j--) {
          String key = new String(readBytes(in), StandardCharsets.UTF_8);
          tags.put(key, new String(readBytes(in), StandardCharsets.UTF_8));
        }
        fields.add(new Field(name, type, tags));
      }
      if (fields.size() == 1) batch.single = fields.get(0);
      byte[] present = new byte[(fields.size() + 7) / 8];
      for (int rows = in.readInt(); rows > 0; rows--) {
        long key = in.readLong();
        in.readFully(present);
        Map<Field, Object> cells = new HashMap<>();
        for (int i = 0; i < fields.size(); i++)
          if ((present[i / 8] >> i % 8 & 1) != 0) {
            Object value = readValue(in, fields.get(i).getType());
            cells.put(fields.get(i), value);
            batch.bytes += cellBytes(value);
          }
        batch.updates.put(key, cells);
        batch.first = Math.min(key, batch.first);
        batch.last = Math.max(key, batch.last);
      }
      return batch;
    }

    private static long cellBytes(Object value) {
      return 64 + (value instanceof byte[] ? ((byte[]) value).length : 8);
    }

    private static void writeBytes(DataOutput out, byte[] bytes) throws IOException {
      out.writeInt(bytes.length);
      out.write(bytes);
    }

    private static byte[] readBytes(DataInput in) throws IOException {
      byte[] bytes = new byte[in.readInt()];
      in.readFully(bytes);
      return bytes;
    }

    private static void writeValue(DataOutput out, DataType type, Object value) throws IOException {
      switch (type) {
        case BOOLEAN:
          out.writeBoolean((Boolean) value);
          break;
        case INTEGER:
          out.writeInt((Integer) value);
          break;
        case LONG:
          out.writeLong((Long) value);
          break;
        case FLOAT:
          out.writeFloat((Float) value);
          break;
        case DOUBLE:
          out.writeDouble((Double) value);
          break;
        case BINARY:
          writeBytes(out, (byte[]) value);
          break;
        default:
          throw new IOException("Unsupported type " + type);
      }
    }

    private static Object readValue(DataInput in, DataType type) throws IOException {
      switch (type) {
        case BOOLEAN:
          return in.readBoolean();
        case INTEGER:
          return in.readInt();
        case LONG:
          return in.readLong();
        case FLOAT:
          return in.readFloat();
        case DOUBLE:
          return in.readDouble();
        case BINARY:
          return readBytes(in);
        default:
          throw new IOException("Unsupported type " + type);
      }
    }
  }

  public static Batch prepare(DataView data, Map<String, Field> schema) throws IOException {
    Batch batch = new Batch();
    List<Field> fields = new ArrayList<>();
    Map<String, Field> added = new HashMap<>();
    for (int i = 0; i < data.getPathNum(); i++) {
      Map<String, String> tags = data.getTags(i);
      Field field =
          new Field(
              data.getPath(i),
              data.getDataType(i),
              tags == null ? Collections.emptyMap() : new TreeMap<>(tags));
      Field old = schema.get(field.getFullName());
      if (old == null) old = added.put(field.getFullName(), field);
      if (old != null && !field.equals(old))
        throw new IOException("Type conflict for " + field.getFullName());
      fields.add(field);
    }
    if (fields.size() == 1) batch.single = fields.get(0);
    boolean column = data.isColumnData();
    int outer = column ? data.getPathNum() : data.getKeySize();
    int inner = column ? data.getKeySize() : data.getPathNum();
    for (int i = 0; i < outer; i++) {
      BitmapView bits = data.getBitmapView(i);
      int offset = 0;
      for (int j = 0; j < inner; j++) {
        if (!bits.get(j)) continue;
        Object value = data.getValue(i, offset++);
        if (value == null) continue;
        Field field = fields.get(column ? i : j);
        long key = data.getKey(column ? j : i);
        Object cell = value instanceof byte[] ? ((byte[]) value).clone() : value;
        if (batch.single != null) {
          batch.first = Math.min(key, batch.first);
          batch.last = Math.max(key, batch.last);
          batch.updates.put(key, Collections.singletonMap(field, cell));
        } else {
          batch.updates.computeIfAbsent(key, k -> new HashMap<>()).put(field, cell);
        }
        batch.bytes += Batch.cellBytes(value);
      }
    }
    return batch;
  }

  public MemTable insert(Batch batch) {
    if (batch.updates.isEmpty()) return this;
    MemTable result = new MemTable(this, pins.get() != 0);
    result.bytes += batch.bytes;
    // For an append or prepend of one column, there are no prior cells to fetch or merge.
    if (batch.single != null && (empty() || batch.first > last() || batch.last < first())) {
      result.hidden.computeIfAbsent(batch.single, ignored -> new BitSet());
      result.counts.merge(batch.single, batch.updates.size(), Integer::sum);
      batch.updates.forEach(
          (key, values) -> result.rows.put(key, new Entry(result.positions++, values)));
      return result;
    }
    batch.updates.forEach(
        (key, values) -> {
          Entry old = rows.get(key);
          for (Field f : values.keySet()) {
            result.hidden.computeIfAbsent(f, ignored -> new BitSet());
            if (old == null || !visible(old, f)) result.counts.merge(f, 1, Integer::sum);
          }
          Map<Field, Object> merged =
              old != null && batch.single != null ? new HashMap<>(values) : values;
          if (old != null)
            old.values.forEach(
                (field, value) -> {
                  if (visible(old, field)) merged.putIfAbsent(field, value);
                });
          result.rows.put(key, new Entry(result.positions++, merged));
        });
    return result;
  }

  private boolean visible(Entry e, Field f) {
    BitSet mask = hidden.get(f);
    return mask != null && !mask.get(e.position) && e.values.containsKey(f);
  }

  public MemTable delete(Predicate<Field> matches, RangeSet<Long> ranges) {
    if (empty()) return this;
    // Only masks with a newly hidden position are cloned.
    MemTable result = new MemTable(this, false);
    Set<Field> selected = new HashSet<>(), changed = new HashSet<>();
    for (Field f : fields()) if (matches.test(f)) selected.add(f);
    if (selected.isEmpty()) return this;
    for (com.google.common.collect.Range<Long> range :
        ranges.subRangeSet(com.google.common.collect.Range.closed(first(), last())).asRanges()) {
      for (Entry entry :
          rows.subMap(
                  range.lowerEndpoint(),
                  range.lowerBoundType() == com.google.common.collect.BoundType.CLOSED,
                  range.upperEndpoint(),
                  range.upperBoundType() == com.google.common.collect.BoundType.CLOSED)
              .values()) {
        for (Field field : entry.values.keySet()) {
          if (!selected.contains(field) || !visible(entry, field)) continue;
          if (changed.add(field)) result.hidden.put(field, (BitSet) hidden.get(field).clone());
          result.hidden.get(field).set(entry.position);
          if (result.counts.merge(field, -1, Integer::sum) == 0) {
            result.counts.remove(field);
          }
        }
      }
    }
    if (changed.isEmpty()) return this;
    return result.counts.isEmpty() ? new MemTable() : result;
  }

  public long first() {
    return rows.firstKey();
  }

  public long last() {
    return rows.lastKey();
  }

  public RowStream scan(List<Field> fields) {
    Header header = new Header(Field.KEY, fields);
    Iterator<Map.Entry<Long, Entry>> iterator = rows.entrySet().iterator();
    BitSet[] masks = fields.stream().map(hidden::get).toArray(BitSet[]::new);
    return new FileSystemRowStream() {
      @Override
      public Header getHeader() {
        return header;
      }

      private Row pending;

      @Override
      public boolean hasNext() {
        while (pending == null && iterator.hasNext()) {
          Map.Entry<Long, Entry> row = iterator.next();
          Entry entry = row.getValue();
          Object[] values = null;
          for (int i = 0; i < masks.length; i++) {
            if (masks[i] == null || masks[i].get(entry.position)) continue;
            Object value = entry.values.get(fields.get(i));
            if (value == null) continue;
            if (values == null) values = new Object[masks.length];
            values[i] = value;
          }
          if (values != null) pending = new Row(header, row.getKey(), values);
        }
        return pending != null;
      }

      @Override
      public Row next() {
        if (!hasNext()) throw new NoSuchElementException();
        Row row = pending;
        pending = null;
        return row;
      }

      @Override
      public void close() {}
    };
  }
}
