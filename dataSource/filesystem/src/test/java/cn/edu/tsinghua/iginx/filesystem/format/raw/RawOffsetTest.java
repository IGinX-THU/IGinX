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
package cn.edu.tsinghua.iginx.filesystem.format.raw;

import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.google.common.collect.*;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class RawOffsetTest {
  private static final int CHUNK = 1024 * 1024;
  private static final Header HEADER =
      new Header(Field.KEY, Collections.singletonList(new Field("file", DataType.BINARY)));
  @TempDir Path dir;

  private static byte[] read(File f, long begin, long end) throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (RowStream rows =
        new RawFormatRowStream(
            HEADER, f.toPath(), CHUNK, ImmutableRangeSet.of(Range.closedOpen(begin, end)))) {
      while (rows.hasNext()) {
        Row row = rows.next();
        Assertions.assertEquals(begin + out.size(), row.getKey());
        out.write((byte[]) row.getValues()[0]);
      }
    }
    return out.toByteArray();
  }

  @Test
  public void disjointRangesAndEof() throws Exception {
    File f = Files.createTempFile(dir, null, null).toFile();
    Assertions.assertArrayEquals(new byte[0], read(f, 0, 10));
    Files.write(f.toPath(), new byte[] {0, 1, 2, 3, 4, 5, 6});
    RangeSet<Long> ranges = TreeRangeSet.create();
    ranges.add(Range.closed(1L, 2L));
    ranges.add(Range.closed(4L, 20L));
    try (RowStream rows = new RawFormatRowStream(HEADER, f.toPath(), 2, ranges)) {
      for (int offset : new int[] {1, 4, 6}) {
        Row row = rows.next();
        Assertions.assertEquals(offset, row.getKey());
        Assertions.assertArrayEquals(
            offset == 6 ? new byte[] {6} : new byte[] {(byte) offset, (byte) (offset + 1)},
            (byte[]) row.getValues()[0]);
      }
      Assertions.assertFalse(rows.hasNext());
    }
  }

  @Test
  public void lastBlockIsReadWhenRangeIsOnePastABlock() throws Exception {
    long[] sizes = {1, 2, CHUNK - 1, CHUNK, CHUNK + 1L, 2L * CHUNK + 1, 3L * CHUNK};
    for (long size : sizes) {
      byte[] data = new byte[(int) size];
      for (int i = 0; i < data.length; i++) {
        data[i] = (byte) (i % 251);
      }
      File f = Files.createFile(dir.resolve("f" + size)).toFile();
      Files.write(f.toPath(), data);
      long[][] ranges = {
        {0, size}, {size - 1, size}, {0, Math.min(size, CHUNK + 1L)}, {CHUNK, size}
      };
      for (long[] r : ranges) {
        if (r[0] >= r[1] || r[1] > size) {
          continue;
        }
        byte[] want = java.util.Arrays.copyOfRange(data, (int) r[0], (int) r[1]);
        Assertions.assertArrayEquals(
            want, read(f, r[0], r[1]), "size " + size + " range " + r[0] + ".." + r[1]);
      }
    }
  }
}
