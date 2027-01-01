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
package cn.edu.tsinghua.iginx.integration.expansion.filesystem;

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.filesystem.service.storage.*;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataUnit;
import cn.edu.tsinghua.iginx.integration.expansion.filesystem.FileSystemHistoryDataGenerator.Layout;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.typesafe.config.ConfigFactory;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Stream;
import org.junit.*;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

@RunWith(Parameterized.class)
public class FileSystemHistoryLayoutTest {
  @Parameterized.Parameters(name = "{0}")
  public static Object[] layouts() {
    return Layout.values();
  }

  @Rule public TemporaryFolder folder = new TemporaryFolder();
  private final Layout layout;

  public FileSystemHistoryLayoutTest(Layout layout) {
    this.layout = layout;
  }

  @Test
  public void historyIsReadableAfterTwoMounts() throws Exception {
    Path root = folder.newFolder("mn").toPath();
    Path live = folder.newFolder("iginx_mn").toPath().resolve("MANIFEST");
    Files.write(live, new byte[] {1, 2, 3});
    List<Long> keys = Arrays.asList(10L, 30L, 40L);
    List<List<Object>> values = new ArrayList<>();
    for (long key : keys) values.add(Arrays.asList(key, 100L + key));
    FileSystemHistoryDataGenerator.write(
        root,
        layout,
        Arrays.asList("x.a", "x.b"),
        Arrays.asList(DataType.LONG, DataType.LONG),
        keys,
        values);
    try (Stream<Path> files = Files.walk(root)) {
      List<String> names = new ArrayList<>();
      files.forEach(p -> names.add(p.getFileName().toString()));
      assertEquals(
          layout != Layout.ARROW && layout != Layout.TSFILE,
          names.stream().anyMatch(n -> n.endsWith(".parquet")));
      assertEquals(
          layout == Layout.ARROW || layout == Layout.MIXED,
          names.stream().anyMatch(n -> n.endsWith(".arrow")));
      assertEquals(layout == Layout.TSFILE, names.stream().anyMatch(n -> n.endsWith(".tsfile")));
      assertEquals("FileLsm", layout.structure());
      assertTrue(names.contains("MANIFEST"));
    }
    StorageConfig config =
        new StorageConfig(root.toString(), layout.structure(), ConfigFactory.empty());
    for (int i = 0; i < 2; i++) {
      try (StorageService service = new StorageService(null, config);
          RowStream rows =
              service.query(new DataUnit(true), new DataTarget(null, null, null), null)) {
        for (long key : keys) {
          Row row = rows.next();
          assertEquals(key, row.getKey());
          assertEquals(key, row.getValue("x.a"));
          assertEquals(100L + key, row.getValue("x.b"));
        }
        assertFalse(rows.hasNext());
      }
    }
    try (StorageService liveView = new StorageService(null, config)) {
      FileSystemHistoryDataGenerator.clearManagedHistory(root, layout);
      try (RowStream empty =
          liveView.query(new DataUnit(true), new DataTarget(null, null, null), null)) {
        assertFalse(empty.hasNext());
      }
      FileSystemHistoryDataGenerator.write(
          root,
          layout,
          Arrays.asList("x.a", "x.b"),
          Arrays.asList(DataType.LONG, DataType.LONG),
          keys,
          values);
      try (RowStream updated =
          liveView.query(new DataUnit(true), new DataTarget(null, null, null), null)) {
        for (long k : keys) {
          Row row = updated.next();
          assertEquals(k, row.getKey());
          assertEquals(100L + k, row.getValue("x.b"));
        }
        assertFalse(updated.hasNext());
      }
    }
    FileSystemHistoryDataGenerator.clearHistoryDirectory(root);
    assertFalse(Files.exists(root));
    assertArrayEquals(new byte[] {1, 2, 3}, Files.readAllBytes(live));
  }
}
