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

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.filesystem.common.Filters;
import cn.edu.tsinghua.iginx.filesystem.format.FileFormat;
import com.typesafe.config.ConfigFactory;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import org.apache.arrow.compression.CommonsCompressionFactory;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.compression.CompressionUtil.CodecType;
import org.apache.arrow.vector.ipc.*;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class ArrowFormatTest {
  @TempDir Path temp;

  private Path write(boolean stream, CodecType codec) throws Exception {
    Path file = Files.createTempFile(temp, null, null);
    try (RootAllocator allocator = new RootAllocator(16L << 20);
        VectorSchemaRoot root =
            VectorSchemaRoot.of(
                new BigIntVector("id", allocator), new VarBinaryVector("bytes", allocator));
        FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE);
        ArrowWriter writer =
            codec == CodecType.NO_COMPRESSION
                ? (stream
                    ? new ArrowStreamWriter(root, null, channel)
                    : new ArrowFileWriter(root, null, channel))
                : stream
                    ? new ArrowStreamWriter(
                        root,
                        null,
                        channel,
                        IpcOption.DEFAULT,
                        CommonsCompressionFactory.INSTANCE,
                        codec)
                    : new ArrowFileWriter(
                        root,
                        null,
                        channel,
                        Collections.emptyMap(),
                        IpcOption.DEFAULT,
                        CommonsCompressionFactory.INSTANCE,
                        codec)) {
      writer.start();
      for (int b = 0; b < 2; b++) {
        root.allocateNew();
        BigIntVector keys = (BigIntVector) root.getVector(0);
        for (int i = 0; i < 3; i++) keys.setSafe(i, (b * 3 + i + 1) * 10L);
        VarBinaryVector bytes = (VarBinaryVector) root.getVector(1);
        bytes.setSafe(1, new byte[0]);
        bytes.setSafe(2, new byte[] {0, (byte) 255});
        root.setRowCount(3);
        writer.writeBatch();
        root.clear();
      }
      writer.end();
    }
    return file;
  }

  @Test
  public void ipcFilesAndStreams() throws Exception {
    for (CodecType codec :
        new CodecType[] {CodecType.NO_COMPRESSION, CodecType.LZ4_FRAME, CodecType.ZSTD}) {
      for (boolean stream : new boolean[] {false, true}) {
        Path file = write(stream, codec);
        try (FileFormat.Reader reader =
                new ArrowFormat().newReader("f", file, ConfigFactory.empty());
            RowStream rows =
                reader.read(Collections.singletonList("f.bytes"), new KeyFilter(Op.GE, 3))) {
          assertEquals(1, rows.getHeader().getFieldSize());
          Row first = rows.next();
          assertEquals(3L, first.getKey());
          assertNull(first.getValues()[0]);
          assertArrayEquals(new byte[0], (byte[]) rows.next().getValues()[0]);
          assertArrayEquals(new byte[] {0, (byte) 255}, (byte[]) rows.next().getValues()[0]);
          assertFalse(rows.hasNext());
        }
        try (FileFormat.Reader reader =
                new ArrowFormat().newReader("f", file, ConfigFactory.parseString("keyColumn=id"));
            RowStream rows =
                reader.read(Collections.singletonList("f.bytes"), new KeyFilter(Op.E, 40))) {
          assertEquals(40L, rows.next().getKey());
          assertFalse(rows.hasNext());
        }
      }
    }
  }

  /** Plain vectors of every type a segment has, with nulls, in batches of different sizes. */
  private Path writeTyped(boolean stream, int[] batches) throws Exception {
    Path file = Files.createTempFile(temp, null, null);
    try (RootAllocator allocator = new RootAllocator(64L << 20);
        VectorSchemaRoot root =
            VectorSchemaRoot.of(
                new BigIntVector("id", allocator),
                new BigIntVector("l", allocator),
                new IntVector("i", allocator),
                new Float8Vector("d", allocator),
                new Float4Vector("f", allocator),
                new BitVector("b", allocator),
                new VarBinaryVector("bytes", allocator),
                new VarCharVector("text", allocator));
        FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE);
        ArrowWriter writer =
            stream
                ? new ArrowStreamWriter(root, null, channel)
                : new ArrowFileWriter(root, null, channel)) {
      writer.start();
      int row = 0;
      for (int size : batches) {
        root.allocateNew();
        for (int n = 0; n < size; n++, row++) {
          ((BigIntVector) root.getVector(0)).setSafe(n, typedKey(row));
          Object[] cells = typedCells(row);
          if (cells[0] != null) ((BigIntVector) root.getVector(1)).setSafe(n, (Long) cells[0]);
          if (cells[1] != null) ((IntVector) root.getVector(2)).setSafe(n, (Integer) cells[1]);
          if (cells[2] != null) ((Float8Vector) root.getVector(3)).setSafe(n, (Double) cells[2]);
          if (cells[3] != null) ((Float4Vector) root.getVector(4)).setSafe(n, (Float) cells[3]);
          if (cells[4] != null)
            ((BitVector) root.getVector(5)).setSafe(n, (Boolean) cells[4] ? 1 : 0);
          if (cells[5] != null) ((VarBinaryVector) root.getVector(6)).setSafe(n, (byte[]) cells[5]);
          if (cells[6] != null) ((VarCharVector) root.getVector(7)).setSafe(n, (byte[]) cells[6]);
        }
        root.setRowCount(size);
        writer.writeBatch();
        root.clear();
      }
      writer.end();
    }
    return file;
  }

  private static long typedKey(int row) {
    return 100 + row * 3L;
  }

  private static Object[] typedCells(int row) {
    Object[] cells = new Object[7];
    if (row % 5 != 0) cells[0] = row * 1_000_000_007L;
    if (row % 3 != 0) cells[1] = -row;
    if (row % 4 != 0) cells[2] = row % 7 == 0 ? Double.NaN : row / 8.0;
    if (row % 6 != 0) cells[3] = row / 2f;
    if (row % 7 != 1) cells[4] = row % 2 == 0;
    if (row % 4 != 2) cells[5] = row % 9 == 0 ? new byte[0] : new byte[] {(byte) row, 0, -1};
    if (row % 5 != 3) cells[6] = ("t" + row).getBytes(StandardCharsets.UTF_8);
    return cells;
  }

  private static void assertTyped(
      String what, FileFormat.Reader reader, Filter filter, boolean keyed, int rows)
      throws Exception {
    List<String> fields = Arrays.asList("f.l", "f.i", "f.d", "f.f", "f.b", "f.bytes", "f.text");
    try (RowStream stream = reader.read(fields, filter)) {
      for (int row = 0; row < rows; row++) {
        long key = keyed ? typedKey(row) : row;
        if (!Filters.toRangeSet(filter).contains(key)) continue;
        assertTrue(stream.hasNext(), what + ": missing key " + key);
        Row actual = stream.next();
        assertEquals(key, actual.getKey(), what);
        Object[] expected = typedCells(row);
        for (int i = 0; i < expected.length; i++) {
          if (expected[i] instanceof byte[])
            assertArrayEquals(
                (byte[]) expected[i],
                (byte[]) actual.getValues()[i],
                what + ": key " + key + " cell " + i);
          else
            assertEquals(expected[i], actual.getValues()[i], what + ": key " + key + " cell " + i);
        }
      }
      assertFalse(stream.hasNext(), what + ": more rows than expected");
    }
  }

  @Test
  public void plainVectorsAndKeyRangesAcrossBatches() throws Exception {
    int[] batches = {5, 1, 300, 0, 44};
    int rows = 350;
    for (boolean stream : new boolean[] {false, true}) {
      Path file = writeTyped(stream, batches);
      for (boolean keyed : new boolean[] {false, true}) {
        long first = keyed ? typedKey(0) : 0, last = keyed ? typedKey(rows - 1) : rows - 1;
        long inside = keyed ? typedKey(123) : 123, between = keyed ? typedKey(200) + 1 : 200;
        List<Filter> filters =
            Arrays.asList(
                new BoolFilter(true),
                new KeyFilter(Op.E, inside),
                new KeyFilter(Op.E, first),
                new KeyFilter(Op.E, last),
                new KeyFilter(Op.E, last + 1),
                new KeyFilter(Op.G, inside),
                new KeyFilter(Op.GE, between),
                new KeyFilter(Op.L, inside),
                new KeyFilter(Op.LE, first),
                new KeyFilter(Op.L, first),
                new KeyFilter(Op.G, last),
                new KeyFilter(Op.GE, Long.MIN_VALUE),
                new KeyFilter(Op.LE, Long.MAX_VALUE),
                new AndFilter(
                    Arrays.asList(new KeyFilter(Op.G, first + 2), new KeyFilter(Op.LE, between))),
                new OrFilter(
                    Arrays.asList(
                        new KeyFilter(Op.LE, first + 9),
                        new KeyFilter(Op.E, inside),
                        new KeyFilter(Op.G, last - 20))));
        for (Filter filter : filters) {
          try (FileFormat.Reader reader =
              new ArrowFormat()
                  .newReader(
                      "f",
                      file,
                      keyed ? ConfigFactory.parseString("keyColumn=id") : ConfigFactory.empty())) {
            assertTyped(
                (stream ? "stream" : "file") + (keyed ? " keyed " : " ") + filter,
                reader,
                filter,
                keyed,
                rows);
          }
        }
      }
    }
  }

  @Test
  public void keysOfAKeyColumnAreCheckedEvenIfNoneIsWanted() throws Exception {
    for (boolean stream : new boolean[] {false, true}) {
      Path file = Files.createTempFile(temp, null, null);
      try (RootAllocator allocator = new RootAllocator(16L << 20);
          VectorSchemaRoot root =
              VectorSchemaRoot.of(
                  new BigIntVector("id", allocator), new BigIntVector("l", allocator));
          FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE);
          ArrowWriter writer =
              stream
                  ? new ArrowStreamWriter(root, null, channel)
                  : new ArrowFileWriter(root, null, channel)) {
        writer.start();
        root.allocateNew();
        long[] keys = {10, 30, 20}; // not ascending
        for (int n = 0; n < keys.length; n++) {
          ((BigIntVector) root.getVector(0)).setSafe(n, keys[n]);
          ((BigIntVector) root.getVector(1)).setSafe(n, n);
        }
        root.setRowCount(keys.length);
        writer.writeBatch();
        writer.end();
      }
      List<Filter> filters =
          Arrays.asList(
              new BoolFilter(true),
              new KeyFilter(Op.E, 10),
              // No key can match, but the file is still not one with an ordered key.
              new AndFilter(Arrays.asList(new KeyFilter(Op.G, 50), new KeyFilter(Op.L, 40))));
      for (Filter filter : filters) {
        try (FileFormat.Reader reader =
            new ArrowFormat().newReader("f", file, ConfigFactory.parseString("keyColumn=id"))) {
          assertThrows(
              Exception.class,
              () -> {
                try (RowStream rows = reader.read(Collections.singletonList("f.l"), filter)) {
                  while (rows.hasNext()) rows.next();
                }
              },
              (stream ? "stream " : "file ") + filter);
        }
      }
    }
  }
}
