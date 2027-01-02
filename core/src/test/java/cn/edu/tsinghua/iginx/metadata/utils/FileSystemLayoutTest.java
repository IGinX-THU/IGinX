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

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.conf.Constants;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import cn.edu.tsinghua.iginx.utils.JsonUtils;
import java.nio.file.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.opentest4j.TestAbortedException;

public class FileSystemLayoutTest {
  @TempDir Path temp;

  @Test
  public void rejectsBothDirectionsBeforeCreatingData() throws Exception {
    Path root = temp;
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
    Path writable = root.resolve("existing-other").resolve("child");
    params.put("dir", writable.toString());
    assertTrue(
        StorageEngineUtils.checkEmbeddedStorageExtraParams(StorageEngineType.filesystem, params));
    assertFalse(Files.exists(writable.getParent()));
    params.remove("dummy_dir");
    params.put("has_data", "false");
    assertTrue(
        StorageEngineUtils.checkEmbeddedStorageExtraParams(StorageEngineType.filesystem, params));
    assertFalse(Files.exists(writable.getParent()));
  }

  @Test
  public void rejectsTraversalAndDeniedPathsWithoutCreatingAnything() throws Exception {
    Path root = temp;
    Path forbidden = root.resolve("forbidden");
    assertNull(
        StorageEngineUtils.checkedDirectory(forbidden.toString(), path -> false, false, true));
    Map<String, String> params = new HashMap<>();
    params.put("iginx_port", "6888");
    for (String dir :
        Arrays.asList(
            root.resolve("child/../forbidden").toString(),
            root.getRoot().toString(),
            root + "\0invalid")) {
      params.put("dir", dir);
      assertFalse(
          StorageEngineUtils.checkEmbeddedStorageExtraParams(StorageEngineType.filesystem, params));
    }
    assertFalse(Files.exists(forbidden));
    params.put("dir", forbidden.toString());
    params.put("dummy_dir", Files.createTempDirectory(temp, null).toString());
    params.put("has_data", "true");
    params.put("is_read_only", "true");
    assertTrue(
        StorageEngineUtils.checkEmbeddedStorageExtraParams(StorageEngineType.filesystem, params));
    assertFalse(Files.exists(forbidden));
  }

  @Test
  public void checksRealPathBeforeCreatingMissingDescendants() throws Exception {
    Path root = temp;
    Path dummy = Files.createTempDirectory(temp, null).toRealPath();
    Path alias = root.resolve("alias");
    try {
      Files.createSymbolicLink(alias, dummy);
    } catch (UnsupportedOperationException | java.io.IOException | SecurityException e) {
      throw new TestAbortedException("Symlinks unavailable on this host", e);
    }
    Path nested = alias.resolve("new/child");
    assertNull(
        StorageEngineUtils.checkedDirectory(
            nested.toString(), path -> !path.startsWith(dummy), false, true));
    Map<String, String> params = new HashMap<>();
    params.put("iginx_port", "6888");
    params.put("has_data", "true");
    params.put("dummy_dir", dummy.toString());
    params.put("dir", nested.toString());
    assertFalse(
        StorageEngineUtils.checkEmbeddedStorageExtraParams(StorageEngineType.filesystem, params));
    assertFalse(Files.exists(dummy.resolve("new")));
  }

  @Test
  public void onlyIdentityAndMountModeAreImmutable() {
    assertEquals(
        new java.util.HashSet<>(
            Arrays.asList(
                "ip",
                "port",
                "data_prefix",
                "schema_prefix",
                "has_data",
                "is_read_only",
                "engine")),
        Constants.ALTER_ENGINE_IMMUTABLE_PARAMS);
  }

  @Test
  public void reloadRevisionSurvivesMetadataRoundTrip() {
    StorageEngineMeta before =
        new StorageEngineMeta(
            7L,
            "127.0.0.1",
            21001,
            true,
            null,
            null,
            true,
            new HashMap<>(),
            StorageEngineType.filesystem,
            0);
    Map<String, String> options = new HashMap<>();
    options.put("dummy_dir", "other");
    StorageEngineMeta changed = before.newMount(options);
    changed.setDummyStorageUnit(new StorageUnitMeta("dummy0000000007", 7));
    StorageEngineMeta restored =
        JsonUtils.fromJson(JsonUtils.toJson(changed), StorageEngineMeta.class);
    assertEquals(1, restored.getMountRevision());
    assertEquals(2, restored.newMount(options).getMountRevision());
    assertEquals(0, before.getMountRevision());
    assertTrue(before.getExtraParams().isEmpty());
  }
}
