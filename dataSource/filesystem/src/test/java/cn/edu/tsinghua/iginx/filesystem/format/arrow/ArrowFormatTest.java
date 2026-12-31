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
import cn.edu.tsinghua.iginx.filesystem.format.FileFormat;
import com.typesafe.config.ConfigFactory;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import org.apache.arrow.compression.CommonsCompressionFactory;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarBinaryVector;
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
}
