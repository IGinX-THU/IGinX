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

import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.filesystem.common.FileSystemException;
import cn.edu.tsinghua.iginx.filesystem.common.FileSystemRowStream;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.Buffer;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.function.Function;
import shaded.iginx.org.apache.parquet.ParquetReadOptions;
import shaded.iginx.org.apache.parquet.column.ColumnDescriptor;
import shaded.iginx.org.apache.parquet.column.Dictionary;
import shaded.iginx.org.apache.parquet.column.Encoding;
import shaded.iginx.org.apache.parquet.column.page.DataPage;
import shaded.iginx.org.apache.parquet.column.page.DictionaryPage;
import shaded.iginx.org.apache.parquet.column.page.PageReadStore;
import shaded.iginx.org.apache.parquet.column.page.PageReader;
import shaded.iginx.org.apache.parquet.column.values.ValuesReader;
import shaded.iginx.org.apache.parquet.hadoop.ParquetFileReader;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ParquetMetadata;
import shaded.iginx.org.apache.parquet.io.LocalInputFile;
import shaded.iginx.org.apache.parquet.io.api.Binary;
import shaded.iginx.org.apache.parquet.schema.MessageType;
import shaded.iginx.org.apache.parquet.schema.PrimitiveType;
import shaded.iginx.org.apache.parquet.schema.Type;

/**
 * Reads the flat columns of any Parquet file a few thousand rows at a time, one column after the
 * other, instead of assembling a record for every row.
 *
 * <p>Pages of both versions, every codec and every encoding the library can read are accepted,
 * because pages are still fetched and their values still decoded by the library. The key of a row
 * is its position in the file, and values are converted exactly as the record reader converts them.
 */
public final class ParquetBatchRows extends FileSystemRowStream {
  private static final int BATCH = 4096;
  // How a value of the file becomes a value of IGinX.
  private static final int INT = 0,
      LONG = 1,
      FLOAT = 2,
      DOUBLE = 3,
      BOOLEAN = 4,
      BYTES = 5,
      INT96 = 6,
      DECIMAL_INT = 7,
      DECIMAL_LONG = 8,
      DECIMAL_BYTES = 9;

  private final Path file;
  private final Header header;
  private final ParquetFileReader reader;
  private final Column[] columns;
  private long groupLeft; // rows of the current row group that are not decoded yet
  private long base; // position in the file of the first row of the batch
  private int size, row;
  private boolean closed;
  private Row next;

  /** Flat columns only: a repeated or nested column needs the record reader. */
  public static boolean supports(MessageType requested) {
    for (Type type : requested.getFields())
      if (!type.isPrimitive() || type.isRepetition(Type.Repetition.REPEATED)) return false;
    return true;
  }

  public ParquetBatchRows(
      Path file, ParquetMetadata footer, MessageType requested, Function<String, String> names)
      throws IOException {
    this.file = file;
    List<Field> fields = new ArrayList<>();
    for (Field field : ProjectUtils.toFields(requested))
      fields.add(new Field(names.apply(field.getName()), field.getType()));
    header = new Header(Field.KEY, fields);
    reader =
        new ParquetFileReader(
            new LocalInputFile(file),
            footer,
            ParquetReadOptions.builder().withCodecFactory(new ParquetCodecs()).build());
    try {
      reader.setRequestedSchema(requested);
      columns = new Column[requested.getFieldCount()];
      for (int i = 0; i < columns.length; i++)
        columns[i] =
            new Column(
                requested.getColumnDescription(new String[] {requested.getFieldName(i)}),
                requested.getType(i).asPrimitiveType(),
                fields.get(i).getType());
    } catch (RuntimeException e) {
      reader.close();
      throw new IOException("Cannot read Parquet file " + file, e);
    }
  }

  private final class Column {
    final ColumnDescriptor descriptor;
    final PrimitiveType type;
    final int conversion, scale, precision;
    final Object out; // int[], long[], float[], double[], boolean[] or byte[][]
    final boolean[] valid = new boolean[BATCH];
    PageReader pages;
    Dictionary dictionary;
    // The current page.
    DataPageView page;
    int left;
    ValuesReader values;
    ByteBuffer plain; // values that can be copied without decoding

    Column(ColumnDescriptor descriptor, PrimitiveType type, DataType target) {
      this.descriptor = descriptor;
      this.type = type;
      if (type.getDecimalMetadata() != null) {
        scale = type.getDecimalMetadata().getScale();
        precision = type.getDecimalMetadata().getPrecision();
        switch (type.getPrimitiveTypeName()) {
          case INT32:
            conversion = DECIMAL_INT;
            break;
          case INT64:
            conversion = DECIMAL_LONG;
            break;
          default:
            conversion = DECIMAL_BYTES;
        }
      } else {
        scale = precision = 0;
        switch (type.getPrimitiveTypeName()) {
          case INT32:
            conversion = INT;
            break;
          case INT64:
            conversion = LONG;
            break;
          case FLOAT:
            conversion = FLOAT;
            break;
          case DOUBLE:
            conversion = DOUBLE;
            break;
          case BOOLEAN:
            conversion = BOOLEAN;
            break;
          case INT96:
            conversion = INT96;
            break;
          default:
            conversion = BYTES;
        }
      }
      switch (target) {
        case INTEGER:
          out = new int[BATCH];
          break;
        case LONG:
          out = new long[BATCH];
          break;
        case FLOAT:
          out = new float[BATCH];
          break;
        case DOUBLE:
          out = new double[BATCH];
          break;
        case BOOLEAN:
          out = new boolean[BATCH];
          break;
        default:
          out = new byte[BATCH][];
      }
    }

    void open(PageReadStore group) throws IOException {
      pages = group.getPageReader(descriptor);
      DictionaryPage page = pages.readDictionaryPage();
      dictionary = page == null ? null : page.getEncoding().initDictionary(descriptor, page);
      left = 0;
    }

    private void nextPage() throws IOException {
      DataPage next = pages.readPage();
      if (next == null) throw new IOException("Truncated column " + descriptor + " in " + file);
      page = new DataPageView(descriptor, next, file);
      left = page.rows;
      plain = null;
      values = null;
      boolean fixed =
          conversion == INT || conversion == LONG || conversion == FLOAT || conversion == DOUBLE;
      if (page.encoding == Encoding.PLAIN && fixed && !page.levels) plain = page.plain();
      else values = page.values(dictionary);
    }

    /** Decodes the next {@code rows} rows into the first rows of the batch. */
    void read(int rows) throws IOException {
      for (int at = 0; at < rows; ) {
        if (left == 0) nextPage();
        int n = Math.min(rows - at, left);
        if (plain != null) copy(at, n);
        else if (!page.levels) decode(at, n);
        else decodeNullable(at, n);
        left -= n;
        at += n;
      }
    }

    private void copy(int at, int n) {
      Arrays.fill(valid, at, at + n, true);
      switch (conversion) {
        case INT:
          plain.asIntBuffer().get((int[]) out, at, n);
          skip(4 * n);
          break;
        case LONG:
          plain.asLongBuffer().get((long[]) out, at, n);
          skip(8 * n);
          break;
        case FLOAT:
          plain.asFloatBuffer().get((float[]) out, at, n);
          skip(4 * n);
          break;
        default:
          plain.asDoubleBuffer().get((double[]) out, at, n);
          skip(8 * n);
      }
    }

    // Buffer.position, because ByteBuffer.position only exists in classes built for Java 9.
    private void skip(int bytes) {
      ((Buffer) plain).position(plain.position() + bytes);
    }

    private void decode(int at, int n) throws IOException {
      Arrays.fill(valid, at, at + n, true);
      int end = at + n;
      ValuesReader in = values;
      switch (conversion) {
        case INT:
          {
            int[] a = (int[]) out;
            for (int i = at; i < end; i++) a[i] = in.readInteger();
            break;
          }
        case LONG:
          {
            long[] a = (long[]) out;
            for (int i = at; i < end; i++) a[i] = in.readLong();
            break;
          }
        case FLOAT:
          {
            float[] a = (float[]) out;
            for (int i = at; i < end; i++) a[i] = in.readFloat();
            break;
          }
        case DOUBLE:
          {
            double[] a = (double[]) out;
            for (int i = at; i < end; i++) a[i] = in.readDouble();
            break;
          }
        case BOOLEAN:
          {
            boolean[] a = (boolean[]) out;
            for (int i = at; i < end; i++) a[i] = in.readBoolean();
            break;
          }
        case BYTES:
          {
            byte[][] a = (byte[][]) out;
            for (int i = at; i < end; i++) a[i] = in.readBytes().getBytes();
            break;
          }
        default:
          for (int i = at; i < end; i++) convert(i);
      }
    }

    private void decodeNullable(int at, int n) throws IOException {
      int end = at + n;
      for (int i = at; i < end; i++) {
        if (!(valid[i] = page.present())) continue;
        switch (conversion) {
          case INT:
            ((int[]) out)[i] = values.readInteger();
            break;
          case LONG:
            ((long[]) out)[i] = values.readLong();
            break;
          case FLOAT:
            ((float[]) out)[i] = values.readFloat();
            break;
          case DOUBLE:
            ((double[]) out)[i] = values.readDouble();
            break;
          case BOOLEAN:
            ((boolean[]) out)[i] = values.readBoolean();
            break;
          case BYTES:
            ((byte[][]) out)[i] = values.readBytes().getBytes();
            break;
          default:
            convert(i);
        }
      }
    }

    /** The conversions of the record reader, value for value. */
    private void convert(int i) throws IOException {
      switch (conversion) {
        case INT96:
          {
            ByteBuffer encoded =
                ByteBuffer.wrap(values.readBytes().getBytes()).order(ByteOrder.LITTLE_ENDIAN);
            long nanos = encoded.getLong();
            long days = encoded.getInt() - 2440588L;
            ((long[]) out)[i] = Math.addExact(Math.multiplyExact(days, 86400000000000L), nanos);
            break;
          }
        case DECIMAL_INT:
          decimal(i, BigInteger.valueOf(values.readInteger()));
          break;
        case DECIMAL_LONG:
          decimal(i, BigInteger.valueOf(values.readLong()));
          break;
        default:
          {
            Binary value = values.readBytes();
            decimal(i, new BigInteger(value.getBytes()));
          }
      }
    }

    private void decimal(int i, BigInteger unscaled) {
      BigDecimal number = new BigDecimal(unscaled, scale);
      if (precision <= 15) ((double[]) out)[i] = number.doubleValue();
      else ((byte[][]) out)[i] = number.toPlainString().getBytes(StandardCharsets.UTF_8);
    }

    Object value(int i) {
      if (!valid[i]) return null;
      if (out instanceof double[]) return ((double[]) out)[i];
      if (out instanceof long[]) return ((long[]) out)[i];
      if (out instanceof int[]) return ((int[]) out)[i];
      if (out instanceof byte[][]) return ((byte[][]) out)[i];
      if (out instanceof float[]) return ((float[]) out)[i];
      return ((boolean[]) out)[i];
    }
  }

  private boolean nextBatch() throws IOException {
    base += size;
    size = row = 0;
    while (groupLeft == 0) {
      if (Thread.currentThread().isInterrupted())
        throw new InterruptedIOException("Parquet read interrupted");
      PageReadStore group = reader.readNextRowGroup();
      if (group == null) return false;
      groupLeft = group.getRowCount();
      for (Column column : columns) column.open(group);
    }
    int rows = (int) Math.min(BATCH, groupLeft);
    for (Column column : columns) column.read(rows);
    groupLeft -= rows;
    size = rows;
    return true;
  }

  private Row fetch() throws IOException {
    if (row == size && !nextBatch()) return null;
    int r = row++;
    Object[] cells = new Object[columns.length];
    for (int i = 0; i < cells.length; i++) cells[i] = columns[i].value(r);
    return new Row(header, base + r, cells);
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
      throw new FileSystemException("Cannot read Parquet file " + file, e);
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
      reader.close();
    } catch (IOException e) {
      throw new FileSystemException(e);
    }
  }
}
