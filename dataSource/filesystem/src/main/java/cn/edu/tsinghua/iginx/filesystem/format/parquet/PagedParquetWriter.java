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
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import shaded.iginx.org.apache.parquet.ParquetWriteOptions;
import shaded.iginx.org.apache.parquet.bytes.BytesInput;
import shaded.iginx.org.apache.parquet.bytes.BytesUtils;
import shaded.iginx.org.apache.parquet.bytes.HeapByteBufferAllocator;
import shaded.iginx.org.apache.parquet.column.ColumnDescriptor;
import shaded.iginx.org.apache.parquet.column.Encoding;
import shaded.iginx.org.apache.parquet.column.page.DictionaryPage;
import shaded.iginx.org.apache.parquet.column.statistics.Statistics;
import shaded.iginx.org.apache.parquet.column.values.delta.DeltaBinaryPackingValuesWriterForInteger;
import shaded.iginx.org.apache.parquet.column.values.delta.DeltaBinaryPackingValuesWriterForLong;
import shaded.iginx.org.apache.parquet.column.values.rle.RunLengthBitPackingHybridEncoder;
import shaded.iginx.org.apache.parquet.hadoop.ParquetFileWriter;
import shaded.iginx.org.apache.parquet.hadoop.metadata.CompressionCodecName;
import shaded.iginx.org.apache.parquet.io.OutputFile;
import shaded.iginx.org.apache.parquet.io.api.Binary;
import shaded.iginx.org.apache.parquet.schema.MessageType;
import shaded.iginx.org.apache.parquet.schema.TypeUtil;

/**
 * Writes the Parquet file of a FileLsm segment: a required key and optional flat columns.
 *
 * <p>One row group is buffered in primitive arrays and its pages are encoded here, a column at a
 * time, instead of handing every value to the column writers of the library. The library still
 * writes page headers, indexes and the footer, so the file is standard Parquet with V2 data pages.
 *
 * <p>Per column chunk the encoding is chosen from the buffered values: a dictionary where it pays,
 * delta packing for integers that do not repeat, plain otherwise.
 */
public final class PagedParquetWriter implements Closeable {
  // Small pages and row groups: a read of a few keys decodes little, and a scan loses little.
  private static final int PAGE_ROWS = 4096;
  private static final int GROUP_ROWS = 2 * PAGE_ROWS;
  private static final long GROUP_BYTES = 8L << 20;
  private static final int SAMPLE = 256;
  private static final HeapByteBufferAllocator HEAP = new HeapByteBufferAllocator();
  private static final CompressionCodecName PLAIN_CODEC = CompressionCodecName.UNCOMPRESSED;

  private final ParquetFileWriter file;
  private final MessageType schema;
  private final ColumnDescriptor keyColumn;
  private final Col[] columns;
  private long[] keys = new long[256];
  private int rows;
  private long bytes;
  // Scratch shared by the columns of a row group, which are encoded one after the other.
  private long[] bits = new long[256];
  private int[] ids = new int[256];
  private final LongDictionary numbers = new LongDictionary();
  private final BinaryDictionary strings = new BinaryDictionary();
  private boolean borrowing; // some column still points at arrays of the caller

  private static final class Col {
    final ColumnDescriptor descriptor;
    final DataType type;
    final int kind;
    double[] doubles;
    long[] longs;
    int[] ints;
    float[] floats;
    boolean[] booleans;
    byte[][] binaries;
    int off; // where the values start: 0 for the buffers of this writer, a row for borrowed arrays
    boolean borrowed; // the arrays belong to somebody else and must not be written to
    int count; // buffered values, nulls not counted
    int[] nullRows = new int[0]; // rows of this group without a value, ascending
    int nulls;
    int skipDictionary; // row groups for which no dictionary is tried

    Col(ColumnDescriptor descriptor, DataType type) {
      this.descriptor = descriptor;
      this.type = type;
      kind =
          type == DataType.DOUBLE
              ? 0
              : type == DataType.LONG
                  ? 1
                  : type == DataType.INTEGER
                      ? 2
                      : type == DataType.FLOAT ? 3 : type == DataType.BOOLEAN ? 4 : 5;
      switch (type) {
        case BOOLEAN:
          booleans = new boolean[64];
          break;
        case INTEGER:
          ints = new int[64];
          break;
        case LONG:
          longs = new long[64];
          break;
        case FLOAT:
          floats = new float[64];
          break;
        case DOUBLE:
          doubles = new double[64];
          break;
        default:
          binaries = new byte[64][];
      }
    }

    void grow() {
      int size = Math.min(GROUP_ROWS, Math.max(64, count * 2));
      switch (type) {
        case BOOLEAN:
          booleans = Arrays.copyOf(booleans, size);
          break;
        case INTEGER:
          ints = Arrays.copyOf(ints, size);
          break;
        case LONG:
          longs = Arrays.copyOf(longs, size);
          break;
        case FLOAT:
          floats = Arrays.copyOf(floats, size);
          break;
        case DOUBLE:
          doubles = Arrays.copyOf(doubles, size);
          break;
        default:
          binaries = Arrays.copyOf(binaries, size);
      }
    }
  }

  PagedParquetWriter(
      OutputFile output, MessageType schema, List<Field> fields, ParquetWriteOptions options)
      throws IOException {
    TypeUtil.checkValidWriteSchema(schema);
    this.schema = schema;
    file = new ParquetFileWriter(output, options);
    file.start();
    keyColumn = schema.getColumnDescription(new String[] {Constants.KEY});
    columns = new Col[fields.size()];
    for (int i = 0; i < columns.length; i++)
      columns[i] =
          new Col(
              schema.getColumnDescription(new String[] {fields.get(i).getName()}),
              fields.get(i).getType());
  }

  public void write(Row row) throws IOException {
    if (borrowing) restore();
    int at = rows;
    if (at == keys.length) keys = Arrays.copyOf(keys, Math.min(GROUP_ROWS, at * 2));
    keys[at] = row.getKey();
    Object[] cells = row.getValues();
    long size = bytes + Long.BYTES;
    for (int i = 0; i < columns.length; i++) {
      Col c = columns[i];
      Object cell = cells[i];
      if (cell == null) {
        if (c.nulls == c.nullRows.length) c.nullRows = Arrays.copyOf(c.nullRows, c.nulls * 2 + 16);
        c.nullRows[c.nulls++] = at;
        continue;
      }
      int n = c.count;
      switch (c.kind) {
        case 0:
          if (n == c.doubles.length) c.grow();
          c.doubles[n] = (Double) cell;
          size += 8;
          break;
        case 1:
          if (n == c.longs.length) c.grow();
          c.longs[n] = (Long) cell;
          size += 8;
          break;
        case 2:
          if (n == c.ints.length) c.grow();
          c.ints[n] = (Integer) cell;
          size += 4;
          break;
        case 3:
          if (n == c.floats.length) c.grow();
          c.floats[n] = (Float) cell;
          size += 4;
          break;
        case 4:
          if (n == c.booleans.length) c.grow();
          c.booleans[n] = (Boolean) cell;
          size += 1;
          break;
        default:
          if (n == c.binaries.length) c.grow();
          byte[] value = (byte[]) cell;
          c.binaries[n] = value;
          size += 4 + value.length;
      }
      c.count = n + 1;
    }
    bytes = size;
    if (++rows == GROUP_ROWS || size >= GROUP_BYTES) flushGroup();
  }

  @Override
  public void close() throws IOException {
    flushGroup();
    file.end(
        schema,
        Collections.singletonMap(
            IRecordDematerializer.OBJECT_MODEL_NAME_PROP,
            IRecordDematerializer.OBJECT_MODEL_NAME_VALUE));
  }

  /** After arrays were borrowed, give every column buffers of its own again. */
  private void restore() {
    for (int i = 0; i < columns.length; i++)
      if (columns[i].borrowed) columns[i] = new Col(columns[i].descriptor, columns[i].type);
    borrowing = false;
  }

  /**
   * Writes rows that are already held as one array per column, in key order. Where a column has a
   * value in every row of a row group, its array is encoded in place.
   *
   * @param data double[], long[], int[], float[], boolean[] or byte[][] for every column
   * @param present which rows have a value, null for a column without gaps
   */
  public void writeColumns(long[] rowKeys, int count, Object[] data, boolean[][] present)
      throws IOException {
    flushGroup();
    borrowing = true;
    int fixed = Long.BYTES; // what a row takes besides its byte arrays
    int[] wide = new int[columns.length];
    int wides = 0;
    for (int i = 0; i < columns.length; i++) {
      if (columns[i].kind == 5) wide[wides++] = i;
      else fixed += columns[i].kind < 2 ? 8 : columns[i].kind < 4 ? 4 : 1;
    }
    wide = Arrays.copyOf(wide, wides);
    long[] own = keys;
    for (int from = 0, to; from < count; from = to) {
      to = groupEnd(from, count, fixed, wide, data, present);
      int n = to - from;
      rows = n;
      file.startBlock(n);
      keys = rowKeys;
      writeKeys(from);
      keys = own;
      for (int i = 0; i < columns.length; i++) {
        Col c = columns[i];
        boolean[] has = present[i];
        int nulls = 0;
        if (has != null) for (int r = from; r < to; r++) if (!has[r]) nulls++;
        c.borrowed = true;
        c.nulls = nulls;
        c.count = n - nulls;
        if (nulls == 0) {
          c.off = from;
          borrow(c, data[i]);
        } else {
          c.off = 0;
          gather(c, data[i], has, from, to);
        }
        writeColumn(c);
        c.count = 0;
        c.nulls = 0;
      }
      file.endBlock();
    }
    rows = 0;
    bytes = 0;
  }

  /**
   * A row group of rows held as columns ends where one of buffered rows would: at its number of
   * rows, or after the row that takes it to its bytes.
   *
   * @param fixed what a row takes besides its byte arrays
   * @param wide the columns of byte arrays
   */
  private static int groupEnd(
      int from, int count, int fixed, int[] wide, Object[] data, boolean[][] present) {
    int end = (int) Math.min(count, (long) from + GROUP_ROWS);
    // Nearly every row group is far below its bytes, which a pass over each column tells.
    long size = (long) fixed * (end - from);
    for (int i : wide) {
      byte[][] cells = (byte[][]) data[i];
      boolean[] has = present[i];
      if (has == null) for (int r = from; r < end; r++) size += 4 + cells[r].length;
      else for (int r = from; r < end; r++) if (has[r]) size += 4 + cells[r].length;
    }
    if (size < GROUP_BYTES) return end;
    size = 0;
    int to = from;
    while (to < end && size < GROUP_BYTES) {
      size += fixed;
      for (int i : wide)
        if (present[i] == null || present[i][to]) size += 4 + ((byte[][]) data[i])[to].length;
      to++;
    }
    return to;
  }

  private static void borrow(Col c, Object array) {
    switch (c.kind) {
      case 0:
        c.doubles = (double[]) array;
        break;
      case 1:
        c.longs = (long[]) array;
        break;
      case 2:
        c.ints = (int[]) array;
        break;
      case 3:
        c.floats = (float[]) array;
        break;
      case 4:
        c.booleans = (boolean[]) array;
        break;
      default:
        c.binaries = (byte[][]) array;
    }
  }

  /** Copies the values of rows [from, to) that exist, and notes the rows that have none. */
  private static void gather(Col c, Object array, boolean[] has, int from, int to) {
    int n = c.count, at = 0, gaps = 0;
    if (c.nullRows.length < c.nulls) c.nullRows = new int[c.nulls];
    switch (c.kind) {
      case 0:
        {
          double[] source = (double[]) array, target = c.doubles = new double[n];
          for (int r = from; r < to; r++)
            if (has[r]) target[at++] = source[r];
            else c.nullRows[gaps++] = r - from;
          break;
        }
      case 1:
        {
          long[] source = (long[]) array, target = c.longs = new long[n];
          for (int r = from; r < to; r++)
            if (has[r]) target[at++] = source[r];
            else c.nullRows[gaps++] = r - from;
          break;
        }
      case 2:
        {
          int[] source = (int[]) array, target = c.ints = new int[n];
          for (int r = from; r < to; r++)
            if (has[r]) target[at++] = source[r];
            else c.nullRows[gaps++] = r - from;
          break;
        }
      case 3:
        {
          float[] source = (float[]) array, target = c.floats = new float[n];
          for (int r = from; r < to; r++)
            if (has[r]) target[at++] = source[r];
            else c.nullRows[gaps++] = r - from;
          break;
        }
      case 4:
        {
          boolean[] source = (boolean[]) array, target = c.booleans = new boolean[n];
          for (int r = from; r < to; r++)
            if (has[r]) target[at++] = source[r];
            else c.nullRows[gaps++] = r - from;
          break;
        }
      default:
        {
          byte[][] source = (byte[][]) array, target = c.binaries = new byte[n][];
          for (int r = from; r < to; r++)
            if (has[r]) target[at++] = source[r];
            else c.nullRows[gaps++] = r - from;
        }
    }
  }

  private void flushGroup() throws IOException {
    if (rows == 0) return;
    file.startBlock(rows);
    writeKeys(0);
    for (Col c : columns) {
      writeColumn(c);
      c.count = 0;
      c.nulls = 0;
    }
    file.endBlock();
    rows = 0;
    bytes = 0;
  }

  /** Keys are strictly ascending, so the bounds of a page are its first and last key. */
  private void writeKeys(int base) throws IOException {
    file.startColumn(keyColumn, rows, PLAIN_CODEC);
    for (int from = 0; from < rows; from += PAGE_ROWS) {
      int to = Math.min(rows, from + PAGE_ROWS);
      DeltaBinaryPackingValuesWriterForLong writer =
          new DeltaBinaryPackingValuesWriterForLong(4096, 1 << 20, HEAP);
      for (int i = base + from, end = base + to; i < end; i++) writer.writeLong(keys[i]);
      BytesInput data = writer.getBytes();
      Statistics<?> statistics = Statistics.createStats(keyColumn.getPrimitiveType());
      statistics.updateStats(keys[base + from]);
      statistics.updateStats(keys[base + to - 1]);
      file.writeDataPageV2(
          to - from,
          0,
          to - from,
          BytesInput.empty(),
          BytesInput.empty(),
          Encoding.DELTA_BINARY_PACKED,
          data,
          (int) data.size(),
          statistics);
    }
    file.endColumn();
  }

  private static final int DICTIONARY = 0, DELTA = 1, PLAIN = 2;

  private void writeColumn(Col c) throws IOException {
    int values = c.count;
    file.startColumn(c.descriptor, rows, PLAIN_CODEC);
    int mode = PLAIN, width = 0;
    if (values > 0) {
      switch (c.type) {
        case BOOLEAN:
          break;
        case BINARY:
          if (binaryDictionary(c, values)) {
            mode = DICTIONARY;
            file.writeDictionaryPage(
                new DictionaryPage(
                    BytesInput.from(plain(strings.entries, 0, strings.size)),
                    strings.size,
                    Encoding.PLAIN));
            width = BytesUtils.getWidthFromMaxInt(strings.size - 1);
          }
          break;
        default:
          boolean wide = c.type == DataType.DOUBLE || c.type == DataType.LONG;
          boolean integer = c.type == DataType.LONG || c.type == DataType.INTEGER;
          long[] raw = raw(c, values);
          long dictionaryBytes = numberDictionary(c, raw, values, wide ? 8 : 4);
          long plainBytes = (long) values * (wide ? 8 : 4);
          long deltaBytes = integer ? deltaBytes(raw, values) : Long.MAX_VALUE;
          if (dictionaryBytes <= deltaBytes && dictionaryBytes < plainBytes - plainBytes / 8) {
            mode = DICTIONARY;
            ByteBuffer page =
                ByteBuffer.allocate(numbers.size * (wide ? 8 : 4)).order(ByteOrder.LITTLE_ENDIAN);
            if (wide) page.asLongBuffer().put(numbers.values, 0, numbers.size);
            else for (int i = 0; i < numbers.size; i++) page.putInt((int) numbers.values[i]);
            file.writeDictionaryPage(
                new DictionaryPage(BytesInput.from(page.array()), numbers.size, Encoding.PLAIN));
            width = BytesUtils.getWidthFromMaxInt(numbers.size - 1);
          } else if (deltaBytes < plainBytes - plainBytes / 8) {
            mode = DELTA;
          }
      }
    }
    int value = 0, nullAt = 0;
    for (int from = 0; from < rows; from += PAGE_ROWS) {
      int to = Math.min(rows, from + PAGE_ROWS);
      int firstNull = nullAt;
      while (nullAt < c.nulls && c.nullRows[nullAt] < to) nullAt++;
      int pageNulls = nullAt - firstNull, n = to - from - pageNulls;
      BytesInput levels = levels(c, from, to, firstNull, pageNulls);
      Statistics<?> statistics = Statistics.createStats(c.descriptor.getPrimitiveType());
      statistics.incrementNumNulls(pageNulls);
      BytesInput data;
      Encoding encoding;
      if (n == 0) {
        data = BytesInput.empty();
        encoding = Encoding.PLAIN;
      } else {
        bounds(c, value, n, statistics, mode == DICTIONARY);
        if (mode == DICTIONARY) {
          RunLengthBitPackingHybridEncoder encoder =
              new RunLengthBitPackingHybridEncoder(width, 1024, 1 << 20, HEAP);
          for (int i = value, end = value + n; i < end; i++) encoder.writeInt(ids[i]);
          data = BytesInput.concat(BytesInput.from(new byte[] {(byte) width}), encoder.toBytes());
          encoding = Encoding.RLE_DICTIONARY;
        } else if (mode == DELTA) {
          if (c.type == DataType.LONG) {
            DeltaBinaryPackingValuesWriterForLong writer =
                new DeltaBinaryPackingValuesWriterForLong(4096, 1 << 20, HEAP);
            for (int i = c.off + value, end = i + n; i < end; i++) writer.writeLong(c.longs[i]);
            data = writer.getBytes();
          } else {
            DeltaBinaryPackingValuesWriterForInteger writer =
                new DeltaBinaryPackingValuesWriterForInteger(4096, 1 << 20, HEAP);
            for (int i = c.off + value, end = i + n; i < end; i++) writer.writeInteger(c.ints[i]);
            data = writer.getBytes();
          }
          encoding = Encoding.DELTA_BINARY_PACKED;
        } else {
          data = BytesInput.from(plain(c, c.off + value, n));
          encoding = Encoding.PLAIN;
        }
      }
      file.writeDataPageV2(
          to - from,
          pageNulls,
          to - from,
          BytesInput.empty(),
          levels,
          encoding,
          data,
          (int) data.size(),
          statistics);
      value += n;
    }
    file.endColumn();
  }

  /** Definition levels of rows [from, to): bit width one, without the length prefix of V1 pages. */
  private static BytesInput levels(Col c, int from, int to, int firstNull, int pageNulls)
      throws IOException {
    if (c.descriptor.getMaxDefinitionLevel() == 0) return BytesInput.empty();
    if (pageNulls == 0)
      return BytesInput.concat(
          BytesInput.fromUnsignedVarInt((to - from) << 1), BytesInput.from(new byte[] {1}));
    RunLengthBitPackingHybridEncoder encoder =
        new RunLengthBitPackingHybridEncoder(1, 256, 1 << 20, HEAP);
    int next = firstNull, end = firstNull + pageNulls;
    for (int row = from; row < to; row++) {
      if (next < end && c.nullRows[next] == row) {
        next++;
        encoder.writeInt(0);
      } else {
        encoder.writeInt(1);
      }
    }
    return encoder.toBytes();
  }

  /**
   * The buffered numbers of a column as their bit patterns, which is what a dictionary compares.
   */
  private long[] raw(Col c, int values) {
    int off = c.off;
    if (c.type == DataType.LONG && off == 0) return c.longs;
    if (bits.length < values) bits = new long[Math.max(values, bits.length * 2)];
    long[] out = bits;
    switch (c.type) {
      case LONG:
        System.arraycopy(c.longs, off, out, 0, values);
        break;
      case DOUBLE:
        for (int i = 0; i < values; i++) out[i] = Double.doubleToRawLongBits(c.doubles[off + i]);
        break;
      case FLOAT:
        for (int i = 0; i < values; i++) out[i] = Float.floatToRawIntBits(c.floats[off + i]);
        break;
      default:
        for (int i = 0; i < values; i++) out[i] = c.ints[off + i];
    }
    return out;
  }

  /**
   * Builds the dictionary of a numeric column chunk and the index of every value in {@link #ids}.
   *
   * @return the bytes the chunk needs with the dictionary, or Long.MAX_VALUE if none is worthwhile
   */
  private long numberDictionary(Col c, long[] raw, int values, int valueWidth) {
    if (c.skipDictionary > 0) {
      c.skipDictionary--;
      return Long.MAX_VALUE;
    }
    if (ids.length < values) ids = new int[Math.max(values, ids.length * 2)];
    int[] out = ids;
    LongDictionary dictionary = numbers;
    dictionary.clear();
    int sample = Math.min(values, SAMPLE);
    // Sensor values often stay the same for a while: look a value up only when it changes.
    long previous = raw[0];
    int id = dictionary.add(previous);
    out[0] = id;
    for (int i = 1; i < sample; i++) {
      long value = raw[i];
      if (value != previous) id = dictionary.add(previous = value);
      out[i] = id;
    }
    // Values that hardly repeat within a few hundred rows will not repeat enough later either.
    if (sample == SAMPLE && dictionary.size > SAMPLE * 3 / 4) {
      c.skipDictionary = 7;
      return Long.MAX_VALUE;
    }
    int limit = Math.max(SAMPLE, values / 2);
    for (int i = sample; i < values; i++) {
      long value = raw[i];
      if (value != previous) {
        id = dictionary.add(previous = value);
        if (dictionary.size > limit) {
          c.skipDictionary = 3;
          return Long.MAX_VALUE;
        }
      }
      out[i] = id;
    }
    int width = BytesUtils.getWidthFromMaxInt(dictionary.size - 1);
    return (long) dictionary.size * valueWidth + ((long) values * width + 7) / 8;
  }

  private boolean binaryDictionary(Col c, int values) {
    if (c.skipDictionary > 0) {
      c.skipDictionary--;
      return false;
    }
    if (ids.length < values) ids = new int[Math.max(values, ids.length * 2)];
    int[] out = ids;
    BinaryDictionary dictionary = strings;
    dictionary.clear();
    byte[][] cells = c.binaries;
    int off = c.off;
    int sample = Math.min(values, SAMPLE);
    byte[] previous = cells[off];
    int id = dictionary.add(previous);
    out[0] = id;
    for (int i = 1; i < sample; i++) {
      byte[] value = cells[off + i];
      if (value != previous && !Arrays.equals(value, previous)) id = dictionary.add(value);
      previous = value;
      out[i] = id;
    }
    if (sample == SAMPLE && dictionary.size > SAMPLE * 3 / 4) {
      c.skipDictionary = 7;
      return false;
    }
    int limit = Math.max(SAMPLE, values / 2);
    for (int i = sample; i < values; i++) {
      byte[] value = cells[off + i];
      if (value != previous && !Arrays.equals(value, previous)) {
        id = dictionary.add(value);
        if (dictionary.size > limit || dictionary.bytes > (1 << 20)) {
          c.skipDictionary = 3;
          return false;
        }
      }
      previous = value;
      out[i] = id;
    }
    return true;
  }

  /** An upper bound of the delta-packed size: every difference at the width of the widest one. */
  private static long deltaBytes(long[] raw, int values) {
    if (values < 2) return Long.MAX_VALUE;
    long low = Long.MAX_VALUE, high = Long.MIN_VALUE, previous = raw[0];
    for (int i = 1; i < values; i++) {
      long value = raw[i], delta = value - previous;
      // A difference that overflows would need the full width anyway.
      if (((value ^ previous) & (value ^ delta)) < 0) return Long.MAX_VALUE;
      if (delta < low) low = delta;
      if (delta > high) high = delta;
      previous = value;
    }
    long span = high - low;
    if (span < 0) return Long.MAX_VALUE;
    int width = 64 - Long.numberOfLeadingZeros(span);
    return ((long) values * width + 7) / 8 + values / 32 + 16;
  }

  /** Sets the smallest and largest of {@code n} values from {@code from}. */
  private void bounds(Col c, int first, int n, Statistics<?> statistics, boolean dictionary) {
    int from = c.off + first, end = from + n;
    switch (c.type) {
      case DOUBLE:
        {
          double[] a = c.doubles;
          double low = a[from], high = low;
          boolean nan = low != low;
          for (int i = from + 1; i < end; i++) {
            double v = a[i];
            if (v < low) low = v;
            else if (v > high) high = v;
            else if (v != v) nan = true;
          }
          if (nan) {
            // The library decides what to do with a NaN. Give it one, plus the real bounds.
            statistics.updateStats(Double.NaN);
            for (int i = from; i < end; i++) if (a[i] == a[i]) statistics.updateStats(a[i]);
          } else {
            statistics.updateStats(low);
            statistics.updateStats(high);
          }
          break;
        }
      case FLOAT:
        {
          float[] a = c.floats;
          float low = a[from], high = low;
          boolean nan = low != low;
          for (int i = from + 1; i < end; i++) {
            float v = a[i];
            if (v < low) low = v;
            else if (v > high) high = v;
            else if (v != v) nan = true;
          }
          if (nan) {
            statistics.updateStats(Float.NaN);
            for (int i = from; i < end; i++) if (a[i] == a[i]) statistics.updateStats(a[i]);
          } else {
            statistics.updateStats(low);
            statistics.updateStats(high);
          }
          break;
        }
      case LONG:
        {
          long[] a = c.longs;
          long low = a[from], high = low;
          for (int i = from + 1; i < end; i++) {
            long v = a[i];
            if (v < low) low = v;
            else if (v > high) high = v;
          }
          statistics.updateStats(low);
          statistics.updateStats(high);
          break;
        }
      case INTEGER:
        {
          int[] a = c.ints;
          int low = a[from], high = low;
          for (int i = from + 1; i < end; i++) {
            int v = a[i];
            if (v < low) low = v;
            else if (v > high) high = v;
          }
          statistics.updateStats(low);
          statistics.updateStats(high);
          break;
        }
      case BOOLEAN:
        {
          boolean[] a = c.booleans;
          boolean any = false, all = true;
          for (int i = from; i < end; i++) {
            any |= a[i];
            all &= a[i];
          }
          statistics.updateStats(all);
          statistics.updateStats(any);
          break;
        }
      default:
        {
          byte[] low, high;
          if (dictionary) {
            // Compare each distinct value of the page once.
            boolean[] used = new boolean[strings.size];
            for (int i = first, last = first + n; i < last; i++) used[ids[i]] = true;
            low = high = null;
            for (int i = 0; i < used.length; i++) {
              if (!used[i]) continue;
              byte[] v = strings.entries[i];
              if (low == null) low = high = v;
              else if (compare(v, low) < 0) low = v;
              else if (compare(v, high) > 0) high = v;
            }
          } else {
            byte[][] a = c.binaries;
            low = high = a[from];
            for (int i = from + 1; i < end; i++) {
              byte[] v = a[i];
              if (compare(v, low) < 0) low = v;
              else if (compare(v, high) > 0) high = v;
            }
          }
          statistics.updateStats(Binary.fromConstantByteArray(low));
          statistics.updateStats(Binary.fromConstantByteArray(high));
        }
    }
  }

  /** Unsigned byte order, the order of Parquet statistics for byte arrays. */
  private static int compare(byte[] a, byte[] b) {
    int n = Math.min(a.length, b.length);
    for (int i = 0; i < n; i++) {
      int d = (a[i] & 0xff) - (b[i] & 0xff);
      if (d != 0) return d;
    }
    return a.length - b.length;
  }

  private static byte[] plain(Col c, int from, int n) {
    switch (c.type) {
      case DOUBLE:
        {
          ByteBuffer out = ByteBuffer.allocate(n * 8).order(ByteOrder.LITTLE_ENDIAN);
          out.asDoubleBuffer().put(c.doubles, from, n);
          return out.array();
        }
      case LONG:
        {
          ByteBuffer out = ByteBuffer.allocate(n * 8).order(ByteOrder.LITTLE_ENDIAN);
          out.asLongBuffer().put(c.longs, from, n);
          return out.array();
        }
      case FLOAT:
        {
          ByteBuffer out = ByteBuffer.allocate(n * 4).order(ByteOrder.LITTLE_ENDIAN);
          out.asFloatBuffer().put(c.floats, from, n);
          return out.array();
        }
      case INTEGER:
        {
          ByteBuffer out = ByteBuffer.allocate(n * 4).order(ByteOrder.LITTLE_ENDIAN);
          out.asIntBuffer().put(c.ints, from, n);
          return out.array();
        }
      case BOOLEAN:
        {
          byte[] out = new byte[(n + 7) / 8];
          for (int i = 0; i < n; i++) if (c.booleans[from + i]) out[i >> 3] |= 1 << (i & 7);
          return out;
        }
      default:
        return plain(c.binaries, from, n);
    }
  }

  /** Byte arrays, each after its length as four little-endian bytes. */
  private static byte[] plain(byte[][] cells, int from, int n) {
    int size = 4 * n;
    for (int i = from, end = from + n; i < end; i++) size += cells[i].length;
    byte[] out = new byte[size];
    int at = 0;
    for (int i = from, end = from + n; i < end; i++) {
      byte[] cell = cells[i];
      int length = cell.length;
      out[at] = (byte) length;
      out[at + 1] = (byte) (length >>> 8);
      out[at + 2] = (byte) (length >>> 16);
      out[at + 3] = (byte) (length >>> 24);
      System.arraycopy(cell, 0, out, at + 4, length);
      at += 4 + length;
    }
    return out;
  }

  /**
   * Distinct bit patterns in the order they were first seen. Open addressing with linear probing; a
   * slot is the pattern followed by its index plus one, so that a probe reads one cache line.
   */
  private static final class LongDictionary {
    long[] values = new long[128];
    int size;
    private long[] table = new long[512];

    void clear() {
      // A table that grew for one column must not slow down the clearing for all the others.
      if (table.length > 8192 && size < 512) table = new long[512];
      else Arrays.fill(table, 0);
      size = 0;
    }

    int add(long value) {
      long[] slots = table;
      int mask = (slots.length >> 1) - 1;
      int h = hash(value) & mask;
      for (long at; (at = slots[2 * h + 1]) != 0; h = (h + 1) & mask)
        if (slots[2 * h] == value) return (int) at - 1;
      if (size == values.length) values = Arrays.copyOf(values, size * 2);
      values[size] = value;
      slots[2 * h] = value;
      slots[2 * h + 1] = size + 1;
      if (++size * 4 > slots.length) grow();
      return size - 1;
    }

    /**
     * Sensor readings with a fixed number of decimals are evenly spaced bit patterns. A full
     * avalanche keeps them from piling up in neighbouring slots.
     */
    private static int hash(long x) {
      x ^= x >>> 33;
      x *= 0xff51afd7ed558ccdL;
      x ^= x >>> 33;
      x *= 0xc4ceb9fe1a85ec53L;
      return (int) (x ^ (x >>> 33));
    }

    private void grow() {
      long[] next = new long[table.length * 2];
      int mask = (next.length >> 1) - 1;
      for (int i = 0; i < size; i++) {
        long value = values[i];
        int h = hash(value) & mask;
        while (next[2 * h + 1] != 0) h = (h + 1) & mask;
        next[2 * h] = value;
        next[2 * h + 1] = i + 1;
      }
      table = next;
    }
  }

  private static final class BinaryDictionary {
    byte[][] entries = new byte[64][];
    int size;
    long bytes;
    private int[] hashes = new int[64];
    private int[] index = new int[128];

    void clear() {
      if (index.length > 4096 && size < 512) index = new int[128];
      Arrays.fill(index, -1);
      Arrays.fill(entries, 0, size, null);
      size = 0;
      bytes = 0;
    }

    int add(byte[] value) {
      int mask = index.length - 1, hash = Arrays.hashCode(value);
      int h = (hash ^ (hash >>> 16)) & mask;
      for (int at; (at = index[h]) >= 0; h = (h + 1) & mask)
        if (hashes[at] == hash && Arrays.equals(entries[at], value)) return at;
      if (size == entries.length) {
        entries = Arrays.copyOf(entries, size * 2);
        hashes = Arrays.copyOf(hashes, size * 2);
      }
      entries[size] = value;
      hashes[size] = hash;
      index[h] = size;
      bytes += 4 + value.length;
      if (++size * 2 > index.length) grow();
      return size - 1;
    }

    private void grow() {
      int capacity = index.length * 2, mask = capacity - 1;
      int[] next = new int[capacity];
      Arrays.fill(next, -1);
      for (int i = 0; i < size; i++) {
        int h = (hashes[i] ^ (hashes[i] >>> 16)) & mask;
        while (next[h] >= 0) h = (h + 1) & mask;
        next[h] = i;
      }
      index = next;
    }
  }
}
