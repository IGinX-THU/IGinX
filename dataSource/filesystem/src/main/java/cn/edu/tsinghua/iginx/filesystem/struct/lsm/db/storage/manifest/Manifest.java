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
package cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest;

import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.FileLsmConfig.Format;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.*;

/**
 * Immutable after publication. Physical column names are positional, so two tag sets on the same
 * path and a field named key cannot collide.
 */
public final class Manifest {
  public int layout;
  public String unit, encoding;
  public Format format;
  public long sequence;
  public List<Segment> segments = new ArrayList<>();

  // Filled only after publication. Derived state never enters the layout-1 JSON.
  private transient volatile Map<String, Field> schema;

  public Map<String, Field> schema() {
    Map<String, Field> result = schema;
    if (result == null) {
      Map<String, Field> fields = new TreeMap<>();
      for (Segment segment : segments)
        for (Field field : segment.liveFields()) fields.put(field.getFullName(), field);
      schema = result = Collections.unmodifiableMap(fields);
    }
    return result;
  }

  public Manifest() {}

  public Manifest(String unit, Format format, long sequence) {
    layout = 1;
    encoding = "UNCOMPRESSED";
    this.unit = unit;
    this.format = format;
    this.sequence = sequence;
  }

  public static final class Column {
    public String name;
    public DataType type;
    public Map<String, String> tags;
    public long count;

    public Column() {}

    public Column(Field field) {
      name = field.getName();
      type = field.getType();
      tags = field.getTags();
    }

    public Field field() {
      return new Field(name, type, tags);
    }
  }

  public static final class FileRef {
    public String name;
    public long size, checksum;

    public FileRef() {}

    public FileRef(String name, long size, long checksum) {
      this.name = name;
      this.size = size;
      this.checksum = checksum;
    }
  }

  public static final class Segment {
    public FileRef data;
    public List<Column> columns = new ArrayList<>();
    public List<FileRef> tombstones = new ArrayList<>();
    public long first = Long.MAX_VALUE, last = Long.MIN_VALUE, rows;
    public List<long[]> batches = new ArrayList<>();

    // Data, batch bounds and existing deltas are immutable once a manifest is published.
    // Copy only the counters and the delta list when a delete touches this segment.
    public Segment forDelete() {
      Segment next = new Segment();
      next.data = data;
      next.first = first;
      next.last = last;
      next.rows = rows;
      next.batches = batches;
      next.tombstones.addAll(tombstones);
      for (Column c : columns) {
        Column copy = new Column();
        copy.name = c.name;
        copy.type = c.type;
        copy.tags = c.tags;
        copy.count = c.count;
        next.columns.add(copy);
      }
      return next;
    }

    public List<Field> liveFields() {
      List<Field> result = new ArrayList<>();
      for (Column c : columns) if (c.count > 0) result.add(c.field());
      return result;
    }
  }

  public Set<String> files() {
    Set<String> files = new HashSet<>();
    for (Segment s : segments) {
      files.add(s.data.name);
      for (FileRef delta : s.tombstones) files.add(delta.name);
    }
    return files;
  }
}
