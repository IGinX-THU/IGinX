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
package cn.edu.tsinghua.iginx.filesystem.struct.legacy.filesystem.exec;

import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.filesystem.query.entity.FileSystemResultTable;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.filesystem.query.entity.Record;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.nio.file.Files;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Dummy reads must return every byte of [begin, end), whatever the block alignment. */
public class FileSystemManagerDummyRangeTest {

  private static final int CHUNK = 1024 * 1024;

  @Rule public TemporaryFolder dir = new TemporaryFolder();

  private static byte[] read(FileSystemManager m, File f, long begin, long end) throws Exception {
    List<FileSystemResultTable> tables =
        m.readFile(f, null, Collections.singletonList(new KeyRange(begin, end)), true);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    long next = begin;
    for (Record r : tables.get(0).getRecords()) {
      byte[] bytes = (byte[]) r.getRawData();
      long from = Math.max(next, r.getKey());
      long to = Math.min(end, r.getKey() + bytes.length);
      if (r.getKey() > next) {
        throw new AssertionError("gap at " + next);
      }
      if (to > from) {
        out.write(bytes, (int) (from - r.getKey()), (int) (to - from));
        next = to;
      }
    }
    return out.toByteArray();
  }

  @Test
  public void lastBlockIsReadWhenRangeIsOnePastABlock() throws Exception {
    FileSystemManager m = new FileSystemManager(new HashMap<>());
    long[] sizes = {1, 2, CHUNK, CHUNK + 1L, 2L * CHUNK + 1, 3L * CHUNK};
    for (long size : sizes) {
      byte[] data = new byte[(int) size];
      for (int i = 0; i < data.length; i++) {
        data[i] = (byte) (i % 251);
      }
      File f = dir.newFile("f" + size);
      Files.write(f.toPath(), data);
      long[][] ranges = {
        {0, size}, {size - 1, size}, {0, Math.min(size, CHUNK + 1L)}, {CHUNK, size}
      };
      for (long[] r : ranges) {
        if (r[0] >= r[1] || r[1] > size) {
          continue;
        }
        byte[] want = java.util.Arrays.copyOfRange(data, (int) r[0], (int) r[1]);
        Assert.assertArrayEquals(
            "size " + size + " range " + r[0] + ".." + r[1], want, read(m, f, r[0], r[1]));
      }
    }
  }
}
