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

import cn.edu.tsinghua.iginx.thrift.DataType;
import java.io.*;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import org.apache.arrow.compression.CommonsCompressionFactory;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.ipc.*;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;

final class ArrowInput implements Closeable {
  private final RootAllocator allocator = new RootAllocator(256L << 20);
  private final FileChannel channel;
  final ArrowReader reader;
  final VectorSchemaRoot root;

  ArrowInput(Path path) throws IOException {
    ArrowReader opened = null;
    try {
      channel = FileChannel.open(path, StandardOpenOption.READ);
      try {
        ByteBuffer magic = ByteBuffer.allocate(6);
        while (magic.hasRemaining() && channel.read(magic) >= 0) {}
        String text = new String(magic.array(), StandardCharsets.US_ASCII);
        if (text.startsWith("FEA1")) throw new IOException("Feather v1 is unsupported: " + path);
        channel.position(0);
        // A bogus IPC length must not trigger an unbounded allocation by the stream reader.
        if (!text.equals("ARROW1")) {
          int size = magic.order(java.nio.ByteOrder.LITTLE_ENDIAN).getInt(0);
          if (size != -1 && (size <= 0 || size > Math.min(channel.size(), 16L << 20))) {
            throw new IOException("Invalid Arrow IPC header in " + path);
          }
        }
        opened =
            text.equals("ARROW1")
                ? new IndexedIpcReader(channel, allocator)
                : new ArrowStreamReader(channel, allocator, CommonsCompressionFactory.INSTANCE);
        root = opened.getVectorSchemaRoot();
        reader = opened;
      } catch (IOException | RuntimeException e) {
        try {
          if (opened != null) opened.close();
        } finally {
          channel.close();
        }
        throw e;
      }
    } catch (IOException | RuntimeException e) {
      allocator.close();
      throw new IOException("Cannot read Arrow IPC " + path + ": " + e.getMessage(), e);
    }
  }

  private FieldVector decoded(FieldVector vector) throws IOException {
    DictionaryEncoding encoding = vector.getField().getDictionary();
    if (encoding == null) return vector;
    org.apache.arrow.vector.dictionary.Dictionary dictionary = reader.lookup(encoding.getId());
    if (dictionary == null) throw new IOException("Missing dictionary for " + vector.getName());
    return dictionary.getVector();
  }

  DataType type(FieldVector vector) throws IOException {
    ArrowType type = decoded(vector).getField().getType();
    switch (type.getTypeID()) {
      case Bool:
        return DataType.BOOLEAN;
      case Int:
        ArrowType.Int integer = (ArrowType.Int) type;
        return integer.getBitWidth() > (integer.getIsSigned() ? 32 : 16)
            ? DataType.LONG
            : DataType.INTEGER;
      case FloatingPoint:
        return ((ArrowType.FloatingPoint) type).getPrecision()
                == org.apache.arrow.vector.types.FloatingPointPrecision.DOUBLE
            ? DataType.DOUBLE
            : DataType.FLOAT;
      case Utf8:
      case LargeUtf8:
      case Binary:
      case LargeBinary:
      case FixedSizeBinary:
        return DataType.BINARY;
      case Date:
      case Time:
      case Timestamp:
      case Duration:
        return DataType.LONG;
      case Decimal:
        return ((ArrowType.Decimal) type).getPrecision() <= 15 ? DataType.DOUBLE : DataType.BINARY;
      default:
        return null;
    }
  }

  /** The cells of one vector of {@link #root}, whatever batch is loaded. */
  interface Cells {
    Object get(int row) throws IOException;
  }

  /**
   * How to read the cells of a vector. The plain vectors of a FileLsm segment are read from their
   * buffers. Anything else, such as a dictionary, an unsigned integer or a decimal, takes the
   * general way of {@link #value}.
   */
  Cells cells(FieldVector vector) {
    if (vector.getField().getDictionary() == null) {
      if (vector instanceof BigIntVector)
        return row -> vector.isNull(row) ? null : vector.getDataBuffer().getLong(row * 8L);
      if (vector instanceof Float8Vector)
        return row -> vector.isNull(row) ? null : vector.getDataBuffer().getDouble(row * 8L);
      if (vector instanceof IntVector)
        return row -> vector.isNull(row) ? null : vector.getDataBuffer().getInt(row * 4L);
      if (vector instanceof Float4Vector)
        return row -> vector.isNull(row) ? null : vector.getDataBuffer().getFloat(row * 4L);
      if (vector instanceof BitVector)
        return row -> vector.isNull(row) ? null : ((BitVector) vector).get(row) != 0;
      if (vector instanceof VarBinaryVector)
        return row -> vector.isNull(row) ? null : ((VarBinaryVector) vector).get(row);
      if (vector instanceof VarCharVector)
        return row -> vector.isNull(row) ? null : ((VarCharVector) vector).get(row);
    }
    return row -> value(vector, row);
  }

  Object value(FieldVector input, int row) throws IOException {
    if (input.isNull(row)) return null;
    FieldVector v = decoded(input);
    if (v != input) {
      row = ((Number) input.getObject(row)).intValue();
      if (row < 0 || row >= v.getValueCount())
        throw new IOException("Invalid dictionary index for " + input.getName());
      if (v.isNull(row)) return null;
    }
    ArrowType t = v.getField().getType();
    switch (t.getTypeID()) {
      case Date:
      case Time:
      case Timestamp:
      case Duration:
        int width = ((BaseFixedWidthVector) v).getTypeWidth();
        return width == 4
            ? (long) v.getDataBuffer().getInt(row * 4L)
            : v.getDataBuffer().getLong(row * 8L);
      case Int:
        ArrowType.Int i = (ArrowType.Int) t;
        if (!i.getIsSigned()) {
          switch (i.getBitWidth()) {
            case 8:
              return v.getDataBuffer().getByte(row) & 0xff;
            case 16:
              return v.getDataBuffer().getShort(row * 2L) & 0xffff;
            case 32:
              return Integer.toUnsignedLong(v.getDataBuffer().getInt(row * 4L));
            case 64:
              long value = v.getDataBuffer().getLong(row * 8L);
              if (value < 0) throw new IOException("UInt64 exceeds LONG for " + input.getName());
              return value;
          }
        }
        if (i.getBitWidth() < 64) return ((Number) v.getObject(row)).intValue();
        return v.getObject(row);
      case FloatingPoint:
        if (v instanceof Float2Vector) return ((Float2Vector) v).getValueAsFloat(row);
        return v.getObject(row);
      case Decimal:
        BigDecimal d = (BigDecimal) v.getObject(row);
        if (((ArrowType.Decimal) t).getPrecision() <= 15) return d.doubleValue();
        return d.toPlainString().getBytes(StandardCharsets.UTF_8);
      case Utf8:
        return ((VarCharVector) v).get(row);
      case LargeUtf8:
        return ((LargeVarCharVector) v).get(row);
      default:
        return v.getObject(row);
    }
  }

  @Override
  public void close() throws IOException {
    try {
      reader.close();
    } finally {
      allocator.close();
    }
  }
}
