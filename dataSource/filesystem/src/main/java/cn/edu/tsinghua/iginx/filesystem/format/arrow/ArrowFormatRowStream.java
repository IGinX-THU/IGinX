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
package cn.edu.tsinghua.iginx.filesystem.format.arrow;

import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.filesystem.common.FileSystemException;
import cn.edu.tsinghua.iginx.filesystem.common.FileSystemRowStream;
import com.google.common.collect.BoundType;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import java.io.*;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.*;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.message.*;

public final class ArrowFormatRowStream extends FileSystemRowStream {
  private final ArrowInput input;
  private final Header header;
  private final FieldVector keyVector;
  private final List<FieldVector> columns = new ArrayList<>();
  private final ArrowInput.Cells[] cells;
  private final RangeSet<Long> ranges;
  private final Range<Long> span; // null if no key is wanted
  private final boolean scattered; // keys within the span must still be checked
  private final List<long[]> batches;
  private int batch;
  // The loaded batch: its keys if it has a key vector, and the rows still to return.
  private long[] keys = new long[0];
  private int index, end;
  private long ordinal, base;
  private Long previous;
  private Row next;
  private boolean closed;

  // Managed files supply validated Key bounds. For external files read only IPC
  // message headers to obtain row ordinals, never assume a fixed batch size.
  public ArrowFormatRowStream(
      Path path,
      Header header,
      List<String> names,
      String keyColumn,
      RangeSet<Long> ranges,
      List<long[]> keyBounds)
      throws IOException {
    this.header = header;
    this.ranges = ranges;
    span = ranges.isEmpty() ? null : ranges.span();
    scattered = ranges.asRanges().size() > 1;
    input = new ArrowInput(path);
    try {
      keyVector =
          keyColumn == null ? null : Objects.requireNonNull(input.root.getVector(keyColumn));
      for (String name : names) columns.add(Objects.requireNonNull(input.root.getVector(name)));
      cells = new ArrowInput.Cells[columns.size()];
      for (int i = 0; i < cells.length; i++) cells[i] = input.cells(columns.get(i));
      if (input.reader instanceof IndexedIpcReader && keyVector == null) {
        batches = new ArrayList<>();
        try (FileChannel in = FileChannel.open(path)) {
          long start = 0;
          for (ArrowBlock block : ((IndexedIpcReader) input.reader).getRecordBlocks()) {
            in.position(block.getOffset());
            MessageMetadataResult meta = MessageSerializer.readMessage(new ReadChannel(in));
            org.apache.arrow.flatbuf.RecordBatch record =
                (org.apache.arrow.flatbuf.RecordBatch)
                    meta.getMessage().header(new org.apache.arrow.flatbuf.RecordBatch());
            long end = Math.addExact(start, record.length());
            batches.add(new long[] {start, end - 1});
            start = end;
          }
        }
      } else {
        batches = keyBounds;
      }
    } catch (IOException | RuntimeException e) {
      input.close();
      throw e;
    }
  }

  private boolean load() throws IOException {
    // Without a wanted key nothing is read, except where keys can only be checked by reading.
    if (span == null && (keyVector == null || batches != null)) return false;
    if (batches == null) {
      if (!input.reader.loadNextBatch()) return false;
      window();
      return true;
    }
    IndexedIpcReader file = (IndexedIpcReader) input.reader;
    while (batch < batches.size()) {
      int n = batch++;
      long[] bounds = batches.get(n);
      if (bounds[1] < bounds[0] || !ranges.intersects(Range.closed(bounds[0], bounds[1]))) continue;
      if (keyVector == null) ordinal = bounds[0];
      file.loadRecordBatch(file.getRecordBlocks().get(n));
      window();
      return true;
    }
    return false;
  }

  /**
   * Finds the rows of the loaded batch whose keys lie within the span of the wanted ranges. Keys
   * ascend, so these rows are consecutive and the others need no look.
   */
  private void window() throws IOException {
    int rows = input.root.getRowCount();
    index = 0;
    end = rows;
    if (span == null) end = 0;
    if (keyVector == null) {
      // The key of a row is its position in the file.
      base = ordinal;
      ordinal += rows;
      if (span.hasLowerBound())
        index = before(rows, span.lowerEndpoint(), span.lowerBoundType() == BoundType.OPEN);
      if (span.hasUpperBound())
        end = before(rows, span.upperEndpoint(), span.upperBoundType() == BoundType.CLOSED);
      return;
    }
    if (keys.length < rows) keys = new long[rows];
    long[] loaded = keys;
    if (keyVector instanceof BigIntVector && keyVector.getField().getDictionary() == null) {
      if (keyVector.getNullCount() > 0)
        throw new IOException("NULL Arrow key " + keyVector.getName());
      ArrowBuf values = keyVector.getDataBuffer();
      for (int row = 0; row < rows; row++) loaded[row] = values.getLong(row * 8L);
    } else {
      for (int row = 0; row < rows; row++) {
        Object key = input.value(keyVector, row);
        if (key == null) throw new IOException("NULL Arrow key " + keyVector.getName());
        loaded[row] = ((Number) key).longValue();
      }
    }
    // Every key of a batch that is read is checked, also those outside the wanted ranges.
    for (int row = 0; row < rows; row++) {
      if (previous != null && previous >= loaded[row])
        throw new IOException("Unordered Arrow key " + keyVector.getName());
      previous = loaded[row];
    }
    if (span == null) return;
    if (span.hasLowerBound())
      index = bound(loaded, rows, span.lowerEndpoint(), span.lowerBoundType() == BoundType.OPEN);
    if (span.hasUpperBound())
      end = bound(loaded, rows, span.upperEndpoint(), span.upperBoundType() == BoundType.CLOSED);
  }

  /** How many of the loaded rows have a position before {@code key}, or up to it. */
  private int before(int rows, long key, boolean inclusive) {
    if (key < base) return 0;
    long count = key - base; // positions are not negative, so this cannot overflow
    if (inclusive && count < rows) count++;
    return (int) Math.min(rows, count);
  }

  private static int bound(long[] keys, int rows, long key, boolean after) {
    int at = Arrays.binarySearch(keys, 0, rows, key);
    return at < 0 ? -at - 1 : at + (after ? 1 : 0);
  }

  private Row fetch() throws IOException {
    while (!closed) {
      if (Thread.currentThread().isInterrupted())
        throw new InterruptedIOException("Arrow read interrupted");
      if (index >= end) {
        if (!load()) return null;
        continue;
      }
      int row = index++;
      long key = keyVector == null ? base + row : keys[row];
      if (scattered && !ranges.contains(key)) continue;
      Object[] values = new Object[cells.length];
      for (int i = 0; i < values.length; i++) values[i] = cells[i].get(row);
      return new Row(header, key, values);
    }
    return null;
  }

  @Override
  public Header getHeader() {
    return header;
  }

  @Override
  public boolean hasNext() throws FileSystemException {
    if (next != null) return true;
    if (closed) return false;
    try {
      next = fetch();
      if (next == null) close();
      return next != null;
    } catch (IOException | RuntimeException e) {
      try {
        close();
      } catch (FileSystemException failure) {
        e.addSuppressed(failure);
      }
      throw new FileSystemException(e);
    }
  }

  @Override
  public Row next() throws FileSystemException {
    if (!hasNext()) throw new NoSuchElementException();
    Row result = next;
    next = null;
    return result;
  }

  @Override
  public void close() throws FileSystemException {
    if (closed) return;
    closed = true;
    next = null;
    try {
      input.close();
    } catch (IOException e) {
      throw new FileSystemException(e);
    }
  }
}
