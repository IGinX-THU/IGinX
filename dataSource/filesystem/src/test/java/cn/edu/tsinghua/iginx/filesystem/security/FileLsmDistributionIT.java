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
package cn.edu.tsinghua.iginx.filesystem.security;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.thrift.ExecuteSqlResp;
import cn.edu.tsinghua.iginx.utils.ByteUtils;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Launch server JVMs exclusively from an unpacked distribution. */
public class FileLsmDistributionIT {
  @Test
  @Timeout(value = 240, threadMode = SEPARATE_THREAD)
  public void packagedDriverCanWriteReadAndResume() throws Exception {
    Path release =
        Paths.get(Objects.requireNonNull(System.getProperty("iginx.release.root")))
            .toAbsolutePath();
    assertTrue(Files.isDirectory(release.resolve("lib")));
    String property = "iginx.acceptance.server.classpath";
    String saved = System.getProperty(property);
    try {
      System.setProperty(property, release.resolve("lib") + java.io.File.separator + "*");
      for (boolean allDrivers : Arrays.asList(false, true)) {
        try (SecurityTestEnvironment env = new SecurityTestEnvironment()) {
          SecurityTestEnvironment.Node node = env.node(0, null);
          Path source = release.resolve("driver");
          Path selected = allDrivers ? source : source.resolve("filesystem");
          try (Stream<Path> files = Files.walk(selected)) {
            for (Path p : (Iterable<Path>) files::iterator) {
              Path dest = node.home.resolve("driver").resolve(source.relativize(p));
              if (Files.isDirectory(p)) Files.createDirectories(dest);
              else Files.copy(p, dest);
            }
          }
          String format = allDrivers ? "ARROW" : "PARQUET";
          node.config.setProperty(
              "storageEngineList",
              "127.0.0.1#"
                  + node.filesystem
                  + "#filesystem#iginx_port="
                  + node.rpc
                  + "#dir="
                  + node.home.resolve("data").toString().replace('\\', '/')
                  + (allDrivers
                      ? "#data.struct=FileLsm#data.config.db.storage.fileFormat=ARROW"
                      : "")
                  + "#data.config.db.memtable.timeout=0s");
          node.start();
          node.admin.execute("INSERT INTO release_probe (key,x) VALUES (10,41),(20,42);");
          for (int pass = 0; pass < 2; pass++) {
            if (pass == 1) {
              node.stop();
              node.start();
            }
            ExecuteSqlResp result = node.admin.execute("SELECT x FROM release_probe;");
            assertArrayEquals(
                new long[] {10, 20},
                ByteUtils.getLongArrayFromByteBuffer(result.queryDataSet.keys));
            List<List<Object>> data =
                ByteUtils.getValuesFromBufferAndBitmaps(
                    result.dataTypeList,
                    result.queryDataSet.valuesList,
                    result.queryDataSet.bitmapList);
            assertEquals(41L, ((Number) data.get(0).get(0)).longValue());
            assertEquals(42L, ((Number) data.get(1).get(0)).longValue());
          }
          try (Stream<Path> files = Files.walk(node.home.resolve("data"))) {
            assertTrue(
                files.anyMatch(p -> p.toString().endsWith(allDrivers ? ".arrow" : ".parquet")));
          }
          try (Stream<Path> files = Files.walk(node.home.resolve("data"))) {
            assertTrue(files.anyMatch(p -> p.getFileName().toString().equals("MANIFEST")));
          }
          System.out.println(
              "Packaged server verified with allDrivers=" + allDrivers + " format=" + format);
        }
      }
    } finally {
      if (saved == null) System.clearProperty(property);
      else System.setProperty(property, saved);
    }
  }
}
