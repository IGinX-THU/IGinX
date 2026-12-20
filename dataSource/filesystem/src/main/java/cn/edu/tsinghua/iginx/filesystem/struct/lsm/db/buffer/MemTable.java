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
import com.google.common.collect.RangeSet;
import java.io.IOException;
import java.util.*;
import java.util.function.Predicate;

/**
 * Sorted, sparse writes. Rows and deletion masks shared by a scan are never modified. Only the
 * affected physical positions are copied on a mutation.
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
  private final Map<Field, BitSet> hidden;
  private int positions;
  private long bytes;

  public MemTable() {
    rows = new TreeMap<>();
    hidden = new LinkedHashMap<>();
  }

  private MemTable(MemTable old) {
    rows = new TreeMap<>(old.rows);
    hidden = new LinkedHashMap<>(old.hidden);
    positions = old.positions;
    bytes = old.bytes;
  }

  public boolean empty() {
    return rows.isEmpty();
  }

  public long bytes() {
    return bytes;
  }

  public Set<Field> fields() {
    return hidden.keySet();
  }

  public MemTable insert(DataView data, Map<String, Field> schema) throws IOException {
    MemTable result = new MemTable(this);
    List<Field> fields = new ArrayList<>();
    for (int i = 0; i < data.getPathNum(); i++) {
      Map<String, String> tags = data.getTags(i);
      Field field =
          new Field(
              data.getPath(i),
              data.getDataType(i),
              tags == null ? Collections.emptyMap() : new TreeMap<>(tags));
      Field old = schema.put(field.getFullName(), field);
      if (old != null && !field.equals(old))
        throw new IOException("Type conflict for " + field.getFullName());
      fields.add(field);
    }
    boolean column = data.isColumnData();
    int outer = column ? data.getPathNum() : data.getKeySize();
    int inner = column ? data.getKeySize() : data.getPathNum();
    Map<Long, Map<Field, Object>> updates = new HashMap<>();
    for (int i = 0; i < outer; i++) {
      BitmapView bits = data.getBitmapView(i);
      int offset = 0;
      for (int j = 0; j < inner; j++) {
        if (!bits.get(j)) continue;
        Object value = data.getValue(i, offset++);
        if (value == null) continue;
        Field field = fields.get(column ? i : j);
        long key = data.getKey(column ? j : i);
        Map<Field, Object> row = updates.computeIfAbsent(key, k -> new HashMap<>());
        row.put(field, value instanceof byte[] ? ((byte[]) value).clone() : value);
        result.hidden.putIfAbsent(field, new BitSet());
        result.bytes += 64 + (value instanceof byte[] ? ((byte[]) value).length : 8);
      }
    }
    updates.forEach(
        (key, values) -> {
          Entry old = rows.get(key);
          if (old != null)
            old.values.forEach(
                (field, value) -> {
                  if (visible(old, field)) values.putIfAbsent(field, value);
                });
          result.rows.put(key, new Entry(result.positions++, values));
        });
    return result;
  }

  private boolean visible(Entry e, Field f) {
    BitSet mask = hidden.get(f);
    return mask != null && !mask.get(e.position) && e.values.containsKey(f);
  }

  public MemTable delete(Predicate<Field> matches, RangeSet<Long> ranges) {
    MemTable result = new MemTable(this);
    Set<Field> changed = new HashSet<>();
    Set<Field> live = new HashSet<>();
    for (Map.Entry<Long, Entry> row : rows.entrySet()) {
      Entry entry = row.getValue();
      boolean retained = false;
      for (Field field : entry.values.keySet()) {
        if (!visible(entry, field)) continue;
        if (ranges.contains(row.getKey()) && matches.test(field)) {
          if (changed.add(field)) result.hidden.put(field, (BitSet) hidden.get(field).clone());
          result.hidden.get(field).set(entry.position);
        } else {
          retained = true;
          live.add(field);
        }
      }
      if (!retained) result.rows.remove(row.getKey());
    }
    if (changed.isEmpty()) return this;
    result.hidden.keySet().retainAll(live);
    return result.empty() ? new MemTable() : result;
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
    return new FileSystemRowStream() {
      @Override
      public Header getHeader() {
        return header;
      }

      @Override
      public boolean hasNext() {
        return iterator.hasNext();
      }

      @Override
      public Row next() {
        Map.Entry<Long, Entry> row = iterator.next();
        Object[] values = new Object[fields.size()];
        for (int i = 0; i < values.length; i++) {
          Field field = fields.get(i);
          if (visible(row.getValue(), field)) values[i] = row.getValue().values.get(field);
        }
        return new Row(header, row.getKey(), values);
      }

      @Override
      public void close() {}
    };
  }
}
