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
package cn.edu.tsinghua.iginx.filesystem.format.parquet;

import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.filesystem.common.FileSystemException;
import cn.edu.tsinghua.iginx.filesystem.common.FileSystemRowStream;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.google.common.collect.BoundType;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.Buffer;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.NoSuchElementException;
import shaded.iginx.org.apache.parquet.ParquetReadOptions;
import shaded.iginx.org.apache.parquet.column.ColumnDescriptor;
import shaded.iginx.org.apache.parquet.column.Dictionary;
import shaded.iginx.org.apache.parquet.column.Encoding;
import shaded.iginx.org.apache.parquet.column.page.DataPage;
import shaded.iginx.org.apache.parquet.column.page.DictionaryPage;
import shaded.iginx.org.apache.parquet.column.page.PageReadStore;
import shaded.iginx.org.apache.parquet.column.page.PageReader;
import shaded.iginx.org.apache.parquet.column.statistics.LongStatistics;
import shaded.iginx.org.apache.parquet.column.statistics.Statistics;
import shaded.iginx.org.apache.parquet.column.values.ValuesReader;
import shaded.iginx.org.apache.parquet.hadoop.ParquetFileReader;
import shaded.iginx.org.apache.parquet.hadoop.metadata.BlockMetaData;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ParquetMetadata;
import shaded.iginx.org.apache.parquet.io.LocalInputFile;
import shaded.iginx.org.apache.parquet.schema.MessageType;

/**
 * Rows of a Parquet file that has a required, strictly ascending key and optional flat columns: the
 * file of a FileLsm segment.
 *
 * <p>A row group is decoded column by column into primitive arrays instead of assembling a record
 * for every row. Row groups whose keys lie outside the wanted ranges are not read, and within a row
 * group only the pages that hold wanted rows are decoded.
 */
public final class ParquetColumnarRows extends FileSystemRowStream {
  private final Path file;
  private final Header header;
  private final RangeSet<Long> ranges;
  private final ParquetFileReader reader;
  private final List<BlockMetaData> groups;
  private final ColumnDescriptor keyColumn;
  private final ColumnDescriptor[] columns;
  private final DataType[] types;
  private int group;
  private long[] keys;
  private Object[] data;
  private boolean[][] present;
  private int base, row, size;
  private boolean filtered, closed;
  private Row next;

  public ParquetColumnarRows(
      Path file, ParquetMetadata footer, Header header, List<String> names, RangeSet<Long> ranges)
      throws IOException {
    this.file = file;
    this.header = header;
    this.ranges = ranges;
    MessageType schema = footer.getFileMetaData().getSchema();
    MessageType requested = ProjectUtils.projectMessageType(schema, new HashSet<>(names), true);
    reader =
        new ParquetFileReader(
            new LocalInputFile(file),
            footer,
            ParquetReadOptions.builder().withCodecFactory(new ParquetCodecs()).build());
    try {
      reader.setRequestedSchema(requested);
      groups = reader.getRowGroups();
      keyColumn = requested.getColumnDescription(new String[] {Constants.KEY});
      columns = new ColumnDescriptor[names.size()];
      types = new DataType[names.size()];
      for (int i = 0; i < columns.length; i++) {
        types[i] = header.getFields().get(i).getType();
        if (names.get(i) != null && requested.containsField(names.get(i)))
          columns[i] = requested.getColumnDescription(new String[] {names.get(i)});
      }
    } catch (RuntimeException e) {
      reader.close();
      throw new IOException("Not the Parquet file of a segment: " + file, e);
    }
    data = new Object[columns.length];
    present = new boolean[columns.length][];
    if (ranges.isEmpty()) group = groups.size();
  }

  private static Range<Long> keySpan(BlockMetaData block) {
    for (ColumnChunkMetaData column : block.getColumns()) {
      if (!column.getPath().toDotString().equals(Constants.KEY)) continue;
      Statistics<?> statistics = column.getStatistics();
      if (!(statistics instanceof LongStatistics) || !statistics.hasNonNullValue()) return null;
      LongStatistics keys = (LongStatistics) statistics;
      return Range.closed(keys.getMin(), keys.getMax());
    }
    return null;
  }

  private static int bound(long[] keys, long key, boolean after) {
    int index = Arrays.binarySearch(keys, key);
    return index < 0 ? -index - 1 : index + (after ? 1 : 0);
  }

  private static Dictionary dictionary(ColumnDescriptor column, PageReader pages)
      throws IOException {
    DictionaryPage page = pages.readDictionaryPage();
    return page == null ? null : page.getEncoding().initDictionary(column, page);
  }

  private long[] readKeys(PageReader pages, int rows) throws IOException {
    long[] out = new long[rows];
    Dictionary dictionary = dictionary(keyColumn, pages);
    int at = 0;
    for (DataPage page; (page = pages.readPage()) != null; ) {
      DataPageView current = new DataPageView(keyColumn, page, file);
      int count = current.rows;
      if (at + count > rows) throw new IOException("Too many keys in " + file);
      if (current.levels) throw new IOException("NULL key in " + file);
      if (current.encoding == Encoding.PLAIN) {
        current.plain().asLongBuffer().get(out, at, count);
        at += count;
      } else {
        ValuesReader values = current.values(dictionary);
        for (int end = at + count; at < end; at++) out[at] = values.readLong();
      }
    }
    if (at != rows) throw new IOException("Truncated key column in " + file);
    return out;
  }

  /** Decodes rows [lo, hi) of one column chunk. Pages wholly outside are skipped undecoded. */
  private void readColumn(int index, PageReader pages, int lo, int hi) throws IOException {
    ColumnDescriptor column = columns[index];
    DataType type = types[index];
    int length = hi - lo;
    Object out;
    switch (type) {
      case BOOLEAN:
        out = new boolean[length];
        break;
      case INTEGER:
        out = new int[length];
        break;
      case LONG:
        out = new long[length];
        break;
      case FLOAT:
        out = new float[length];
        break;
      case DOUBLE:
        out = new double[length];
        break;
      default:
        out = new byte[length][];
    }
    boolean[] valid = null;
    Dictionary dictionary = dictionary(column, pages);
    int start = 0;
    for (DataPage page; start < hi && (page = pages.readPage()) != null; ) {
      int end = start + page.getValueCount();
      if (end <= lo) {
        start = end;
        continue;
      }
      int from = Math.max(lo, start), to = Math.min(hi, end);
      DataPageView current = new DataPageView(column, page, file);
      // A page of the first format version does not say whether it has nulls.
      boolean nulls = current.levels;
      if (nulls && valid == null) {
        valid = new boolean[length];
        Arrays.fill(valid, true);
      }
      if (current.empty) {
        Arrays.fill(valid, from - lo, to - lo, false);
        start = end;
        continue;
      }
      int skipped = from - start;
      if (nulls) {
        int values = 0;
        for (int i = 0; i < skipped; i++) if (current.present()) values++;
        skipped = values;
      }
      boolean fixed =
          current.encoding == Encoding.PLAIN
              && (type == DataType.DOUBLE
                  || type == DataType.LONG
                  || type == DataType.FLOAT
                  || type == DataType.INTEGER);
      if (fixed) {
        ByteBuffer bytes = current.plain();
        int width = type == DataType.DOUBLE || type == DataType.LONG ? 8 : 4;
        int at = bytes.position() + skipped * width;
        if (!nulls) {
          ((Buffer) bytes).position(at); // ByteBuffer.position only exists for Java 9
          int count = to - from;
          switch (type) {
            case DOUBLE:
              bytes.asDoubleBuffer().get((double[]) out, from - lo, count);
              break;
            case LONG:
              bytes.asLongBuffer().get((long[]) out, from - lo, count);
              break;
            case FLOAT:
              bytes.asFloatBuffer().get((float[]) out, from - lo, count);
              break;
            default:
              bytes.asIntBuffer().get((int[]) out, from - lo, count);
          }
        } else {
          for (int r = from - lo, stop = to - lo; r < stop; r++) {
            if (!current.present()) {
              valid[r] = false;
              continue;
            }
            switch (type) {
              case DOUBLE:
                ((double[]) out)[r] = bytes.getDouble(at);
                break;
              case LONG:
                ((long[]) out)[r] = bytes.getLong(at);
                break;
              case FLOAT:
                ((float[]) out)[r] = bytes.getFloat(at);
                break;
              default:
                ((int[]) out)[r] = bytes.getInt(at);
            }
            at += width;
          }
        }
        start = end;
        continue;
      }
      ValuesReader values = current.values(dictionary);
      if (skipped > 0) values.skip(skipped);
      int first = from - lo, stop = to - lo;
      switch (type) {
        case BOOLEAN:
          {
            boolean[] a = (boolean[]) out;
            for (int r = first; r < stop; r++)
              if (!nulls || current.present()) a[r] = values.readBoolean();
              else valid[r] = false;
            break;
          }
        case INTEGER:
          {
            int[] a = (int[]) out;
            for (int r = first; r < stop; r++)
              if (!nulls || current.present()) a[r] = values.readInteger();
              else valid[r] = false;
            break;
          }
        case LONG:
          {
            long[] a = (long[]) out;
            for (int r = first; r < stop; r++)
              if (!nulls || current.present()) a[r] = values.readLong();
              else valid[r] = false;
            break;
          }
        case FLOAT:
          {
            float[] a = (float[]) out;
            for (int r = first; r < stop; r++)
              if (!nulls || current.present()) a[r] = values.readFloat();
              else valid[r] = false;
            break;
          }
        case DOUBLE:
          {
            double[] a = (double[]) out;
            for (int r = first; r < stop; r++)
              if (!nulls || current.present()) a[r] = values.readDouble();
              else valid[r] = false;
            break;
          }
        default:
          {
            byte[][] a = (byte[][]) out;
            for (int r = first; r < stop; r++)
              if (!nulls || current.present()) a[r] = values.readBytes().getBytes();
              else valid[r] = false;
          }
      }
      start = end;
    }
    if (start < hi) throw new IOException("Truncated column " + column + " in " + file);
    data[index] = out;
    present[index] = valid;
  }

  private boolean nextGroup() throws IOException {
    while (group < groups.size()) {
      if (Thread.currentThread().isInterrupted())
        throw new InterruptedIOException("Parquet read interrupted");
      int index = group++;
      Range<Long> span = keySpan(groups.get(index));
      if (span != null && !ranges.intersects(span)) continue;
      PageReadStore store = reader.readRowGroup(index);
      int rows = Math.toIntExact(store.getRowCount());
      long[] decoded = readKeys(store.getPageReader(keyColumn), rows);
      int lo = 0, hi = rows;
      filtered = false;
      if (span == null || !ranges.encloses(span)) {
        Range<Long> wanted = ranges.span();
        if (wanted.hasLowerBound())
          lo = bound(decoded, wanted.lowerEndpoint(), wanted.lowerBoundType() == BoundType.OPEN);
        if (wanted.hasUpperBound())
          hi = bound(decoded, wanted.upperEndpoint(), wanted.upperBoundType() == BoundType.CLOSED);
        if (lo >= hi) continue;
        filtered = ranges.asRanges().size() > 1;
      }
      for (int i = 0; i < columns.length; i++) {
        data[i] = null;
        present[i] = null;
        if (columns[i] != null) readColumn(i, store.getPageReader(columns[i]), lo, hi);
      }
      keys = decoded;
      base = lo;
      row = lo;
      size = hi;
      return true;
    }
    return false;
  }

  private Row fetch() throws IOException {
    while (true) {
      while (row < size) {
        int r = row++;
        long key = keys[r];
        if (filtered && !ranges.contains(key)) continue;
        int at = r - base;
        Object[] cells = new Object[columns.length];
        for (int i = 0; i < cells.length; i++) {
          Object column = data[i];
          if (column == null || (present[i] != null && !present[i][at])) continue;
          switch (types[i]) {
            case BOOLEAN:
              cells[i] = ((boolean[]) column)[at];
              break;
            case INTEGER:
              cells[i] = ((int[]) column)[at];
              break;
            case LONG:
              cells[i] = ((long[]) column)[at];
              break;
            case FLOAT:
              cells[i] = ((float[]) column)[at];
              break;
            case DOUBLE:
              cells[i] = ((double[]) column)[at];
              break;
            default:
              cells[i] = ((byte[][]) column)[at];
          }
        }
        return new Row(header, key, cells);
      }
      if (!nextGroup()) return null;
    }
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
      throw new FileSystemException("Cannot read Parquet segment " + file, e);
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
    keys = null;
    data = null;
    present = null;
    try {
      reader.close();
    } catch (IOException e) {
      throw new FileSystemException(e);
    }
  }
}
