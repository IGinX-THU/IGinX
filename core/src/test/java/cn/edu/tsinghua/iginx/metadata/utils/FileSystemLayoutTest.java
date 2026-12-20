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
package cn.edu.tsinghua.iginx.metadata.utils;

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.conf.Constants;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import java.nio.file.*;
import java.util.*;
import org.junit.*;
import org.junit.rules.TemporaryFolder;

public class FileSystemLayoutTest {
  @Rule public TemporaryFolder temp = new TemporaryFolder();

  @Test
  public void rejectsBothDirectionsBeforeCreatingData() throws Exception {
    Path root = temp.getRoot().toPath();
    Path dummy = Files.createDirectory(root.resolve("existing"));
    Map<String, String> params = new HashMap<>();
    params.put("has_data", "true");
    params.put("iginx_port", "6888");
    params.put("dummy_dir", dummy.toString());
    for (Path data : Arrays.asList(root, dummy, dummy.resolve("nested"))) {
      params.put("dir", data.toString());
      assertFalse(
          StorageEngineUtils.checkEmbeddedStorageExtraParams(StorageEngineType.filesystem, params));
    }
    assertFalse(Files.exists(dummy.resolve("nested")));
    params.put("dir", root.resolve("existing-other").toString());
    assertTrue(
        StorageEngineUtils.checkEmbeddedStorageExtraParams(StorageEngineType.filesystem, params));
  }

  @Test
  public void layoutOptionsCannotChangeInPlace() {
    for (String key :
        Arrays.asList(
            "data.struct",
            "dummy.struct",
            "data.config.db.storage.fileFormat",
            "dummy.config.formats.RawChunk.pageSize",
            "dummy.config.dot"))
      assertTrue(
          key, Constants.ALTER_ENGINE_IMMUTABLE_PARAMS.contains(key.toLowerCase(Locale.ROOT)));
  }
}
