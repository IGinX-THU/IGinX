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
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import java.io.*;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.*;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.message.*;

public final class ArrowFormatRowStream extends FileSystemRowStream {
  private final ArrowInput input;
  private final Header header;
  private final FieldVector keyVector;
  private final List<FieldVector> columns = new ArrayList<>();
  private final RangeSet<Long> ranges;
  private final List<long[]> batches;
  private int batch, index;
  private long ordinal;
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
    input = new ArrowInput(path);
    try {
      keyVector =
          keyColumn == null ? null : Objects.requireNonNull(input.root.getVector(keyColumn));
      for (String name : names) columns.add(Objects.requireNonNull(input.root.getVector(name)));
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
    index = 0;
    if (batches == null) return input.reader.loadNextBatch();
    IndexedIpcReader file = (IndexedIpcReader) input.reader;
    while (batch < batches.size()) {
      int n = batch++;
      long[] bounds = batches.get(n);
      if (bounds[1] < bounds[0] || !ranges.intersects(Range.closed(bounds[0], bounds[1]))) continue;
      if (keyVector == null) ordinal = bounds[0];
      return file.loadRecordBatch(file.getRecordBlocks().get(n));
    }
    return false;
  }

  private Row fetch() throws IOException {
    while (!closed) {
      if (Thread.currentThread().isInterrupted())
        throw new InterruptedIOException("Arrow read interrupted");
      if (index >= input.root.getRowCount()) {
        if (!load()) return null;
        continue;
      }
      int row = index++;
      long key = ordinal++;
      if (keyVector != null) {
        Object v = input.value(keyVector, row);
        if (v == null) throw new IOException("NULL Arrow key " + keyVector.getName());
        key = ((Number) v).longValue();
        if (previous != null && previous >= key)
          throw new IOException("Unordered Arrow key " + keyVector.getName());
        previous = key;
      }
      if (!ranges.contains(key)) continue;
      Object[] values = new Object[columns.size()];
      for (int i = 0; i < values.length; i++) values[i] = input.value(columns.get(i), row);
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
