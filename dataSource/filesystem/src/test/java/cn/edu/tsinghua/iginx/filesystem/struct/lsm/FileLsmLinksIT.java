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
package cn.edu.tsinghua.iginx.filesystem.struct.lsm;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.BoolFilter;
import cn.edu.tsinghua.iginx.filesystem.service.storage.*;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataUnit;
import com.typesafe.config.ConfigFactory;
import java.nio.file.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Requires a runner permitted to create directory symlinks. */
public class FileLsmLinksIT {
  @TempDir Path folder;

  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void followInRootDirectoriesButNeverCyclesOrEscapes() throws Exception {
    Path root = Files.createDirectory(folder.resolve("tree"));
    Path data = Files.createDirectory(root.resolve("data"));
    Files.write(data.resolve("sample"), new byte[] {42});
    Path outside = Files.createDirectory(folder.resolve("outside"));
    Files.write(outside.resolve("secret"), new byte[] {3});
    try {
      Files.createSymbolicLink(root.resolve("alias"), data);
      Files.createSymbolicLink(data.resolve("parent"), root);
      Files.createSymbolicLink(root.resolve("escape"), outside);
      Files.createSymbolicLink(root.resolve("missing"), root.resolve("absent"));
      try (StorageService fs =
              new StorageService(
                  null, new StorageConfig(root.toString(), "FileTree", ConfigFactory.empty()));
          RowStream rows =
              fs.query(
                  new DataUnit(true), new DataTarget(new BoolFilter(false), null, null), null)) {
        List<String> names =
            rows.getHeader().getFields().stream()
                .map(f -> f.getName())
                .sorted()
                .collect(Collectors.toList());
        assertEquals(Arrays.asList("tree.alias.sample", "tree.data.sample"), names);
      }
    } finally {
      // Unlink only the fixture links, before JUnit deletes the temporary tree.
      for (Path link :
          Arrays.asList(
              root.resolve("alias"),
              data.resolve("parent"),
              root.resolve("escape"),
              root.resolve("missing"))) Files.deleteIfExists(link);
    }
  }
}
