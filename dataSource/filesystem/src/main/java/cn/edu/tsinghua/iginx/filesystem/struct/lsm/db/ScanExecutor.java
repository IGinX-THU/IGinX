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
package cn.edu.tsinghua.iginx.filesystem.struct.lsm.db;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.filesystem.common.Filters;
import cn.edu.tsinghua.iginx.filesystem.common.RowStreams;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.io.IOException;
import java.util.*;

/**
 * Only overlapping sources need a live cursor. Source order breaks key ties, and a newer non-null
 * cell supersedes the older value for that tagged field.
 */
public final class ScanExecutor implements RowStream {
  static RowStream counts(List<Field> input, long[] totals) {
    List<Field> fields = new ArrayList<>();
    Object[] values = new Object[totals.length];
    for (int i = 0; i < totals.length; i++) {
      Field field = input.get(i);
      fields.add(new Field("count(" + field.getName() + ")", DataType.LONG, field.getTags()));
      values[i] = totals[i];
    }
    Header header = new Header(fields);
    return new Table(header, Collections.singletonList(new Row(header, values)));
  }

  public static RowStream count(RowStream source) throws IOException {
    try (RowStream rows = source) {
      List<Field> fields = rows.getHeader().getFields();
      long[] counts = new long[fields.size()];
      while (rows.hasNext()) {
        Object[] values = rows.next().getValues();
        for (int i = 0; i < values.length; i++) if (values[i] != null) counts[i]++;
      }
      return counts(fields, counts);
    } catch (PhysicalException e) {
      throw new IOException(e);
    }
  }

  public interface Opener {
    RowStream open() throws IOException;
  }

  private static final class Source {
    long first;
    int order;
    Opener opener;
    RowStream rows;
    Row current;
    int[] projection;
    boolean identity;

    long key() {
      return current == null ? first : current.getKey();
    }
  }

  private final PriorityQueue<Source> heap =
      new PriorityQueue<>(Comparator.comparingLong(Source::key).thenComparingInt(s -> s.order));
  private final Map<Field, Integer> indexes = new LinkedHashMap<>();
  private final Set<RowStream> active = new HashSet<>();
  private final Filter filter;
  private final Header all, projected;
  private final int[] outputIndexes;
  private final Runnable release;
  private final boolean dropEmpty;
  // Once a sorted source leads the next pending range, keep consuming it without
  // polling and reinserting it for each row. Equal keys still use the source-order heap.
  private Source leading;
  private Row next;
  private int sequence;
  private boolean closed;

  public ScanExecutor(
      List<Field> fields, List<Field> output, Filter filter, boolean dropEmpty, Runnable release) {
    all = new Header(Field.KEY, fields);
    projected = new Header(Field.KEY, output);
    this.filter = Filters.isTrue(filter) ? null : filter;
    this.dropEmpty = dropEmpty;
    this.release = release;
    for (int i = 0; i < fields.size(); i++) indexes.put(fields.get(i), i);
    outputIndexes = fields.equals(output) ? null : output.stream().mapToInt(indexes::get).toArray();
  }

  public void add(long first, Opener opener) {
    if (leading != null) {
      heap.add(leading);
      leading = null;
    }
    Source s = new Source();
    s.first = first;
    s.order = sequence++;
    s.opener = opener;
    heap.add(s);
  }

  private void advance(Source s) throws PhysicalException {
    if (s.rows.hasNext()) {
      s.current = s.rows.next();
      if (heap.isEmpty() || s.key() < heap.peek().key()) leading = s;
      else heap.add(s);
    } else {
      s.rows.close();
      active.remove(s.rows);
    }
  }

  private Source first() {
    return leading == null ? heap.peek() : leading;
  }

  private Source take() {
    if (leading == null) return heap.remove();
    Source s = leading;
    leading = null;
    return s;
  }

  private void openPending() throws PhysicalException, IOException {
    while (leading == null && !heap.isEmpty() && heap.peek().current == null) {
      Source s = heap.remove();
      s.rows = s.opener.open();
      active.add(s.rows);
      List<Field> fields = s.rows.getHeader().getFields();
      s.identity = fields.equals(all.getFields());
      if (!s.identity) {
        s.projection = new int[fields.size()];
        for (int i = 0; i < fields.size(); i++)
          s.projection[i] = indexes.getOrDefault(fields.get(i), -1);
      }
      advance(s);
    }
  }

  @Override
  public Header getHeader() {
    return projected;
  }

  private Row fetch() throws IOException, PhysicalException {
    while (first() != null) {
      if (Thread.currentThread().isInterrupted()) throw new IOException("FileLsm scan interrupted");
      openPending();
      if (first() == null) break;
      long key = first().key();
      Object[] values = null;
      boolean borrowed = false;
      while (first() != null && first().key() == key) {
        if (first().current == null) {
          openPending();
          continue;
        }
        Source s = take();
        Object[] cells = s.current.getValues();
        if (values == null && s.identity) {
          // A single aligned source already has the requested layout. Never write through it.
          values = cells;
          borrowed = true;
        } else {
          if (values == null) values = new Object[all.getFieldSize()];
          else if (borrowed) {
            values = values.clone();
            borrowed = false;
          }
          for (int i = 0; i < cells.length; i++) {
            int index = s.identity ? i : s.projection[i];
            if (cells[i] != null && index >= 0) values[index] = cells[i];
          }
        }
        advance(s);
      }
      if (filter != null && !FilterUtils.validate(filter, new Row(all, key, values))) continue;
      Object[] result = values;
      if (outputIndexes != null) {
        result = new Object[outputIndexes.length];
        for (int i = 0; i < result.length; i++) result[i] = values[outputIndexes[i]];
      }
      if (!dropEmpty) return new Row(projected, key, result);
      for (Object value : result) if (value != null) return new Row(projected, key, result);
    }
    return null;
  }

  @Override
  public boolean hasNext() throws PhysicalException {
    if (closed) return false;
    try {
      if (next == null) next = fetch();
      if (next == null) close();
      return next != null;
    } catch (Exception e) {
      try {
        close();
      } catch (PhysicalException failure) {
        e.addSuppressed(failure);
      }
      if (e instanceof PhysicalException) throw (PhysicalException) e;
      throw new PhysicalException(e);
    }
  }

  @Override
  public Row next() throws PhysicalException {
    if (!hasNext()) throw new NoSuchElementException();
    Row row = next;
    next = null;
    return row;
  }

  @Override
  public void close() throws PhysicalException {
    if (closed) return;
    closed = true;
    heap.clear();
    leading = null;
    next = null;
    try {
      RowStreams.close(active);
    } finally {
      active.clear();
      release.run();
    }
  }

  public static RowStream union(List<RowStream> inputs) throws PhysicalException {
    Set<Field> fields = new LinkedHashSet<>();
    for (RowStream stream : inputs) fields.addAll(stream.getHeader().getFields());
    List<Field> names = new ArrayList<>(fields);
    ScanExecutor scan = new ScanExecutor(names, names, null, false, () -> {});
    for (RowStream stream : inputs) {
      scan.add(Long.MIN_VALUE, () -> stream);
      scan.active.add(stream);
    }
    return scan;
  }
}
