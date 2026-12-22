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

import static cn.edu.tsinghua.iginx.conf.Constants.*;
import static cn.edu.tsinghua.iginx.utils.HostUtils.isLocalHost;

import cn.edu.tsinghua.iginx.auth.FilePermissionManager;
import cn.edu.tsinghua.iginx.auth.entity.FileAccessType;
import cn.edu.tsinghua.iginx.auth.utils.FilePermissionRuleNameFilters;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.conf.Constants;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Map;

public class StorageEngineUtils {

  public static boolean isEmbeddedStorageEngine(StorageEngineType type) {
    return type.equals(StorageEngineType.filesystem);
  }

  // Validation must not create directories. Only the writable storage service initializes its root.
  public static boolean checkEmbeddedStorageExtraParams(
      StorageEngineType type, Map<String, String> extraParams) {
    if (!isEmbeddedStorageEngine(type)) return true;
    String iginxPort = extraParams.get("iginx_port");
    boolean hasData = Boolean.parseBoolean(extraParams.get(Constants.HAS_DATA));
    boolean readOnly = Boolean.parseBoolean(extraParams.get(Constants.IS_READ_ONLY));
    if (iginxPort == null || iginxPort.isEmpty() || (readOnly && !hasData)) return false;

    try {
      FilePermissionManager permissions = FilePermissionManager.getInstance();
      Path dummy = null;
      if (hasData) {
        dummy =
            checkedDirectory(
                extraParams.get("dummy_dir"),
                permissions.getChecker(
                    null,
                    FilePermissionRuleNameFilters.filesystemRulesWithDefault(),
                    FileAccessType.READ),
                true,
                false);
        if (dummy == null) return false;
      }
      if (!readOnly || extraParams.containsKey("dir")) {
        Path data =
            checkedDirectory(
                extraParams.get("dir"),
                permissions.getChecker(
                    null,
                    FilePermissionRuleNameFilters.filesystemRulesWithDefault(),
                    readOnly ? FileAccessType.READ : FileAccessType.WRITE),
                false,
                !readOnly);
        if (data == null || (dummy != null && (data.startsWith(dummy) || dummy.startsWith(data)))) {
          return false;
        }
      }
      if (dummy != null) {
        extraParams.putIfAbsent(
            EMBEDDED_PREFIX, StorageEngineMeta.extractEmbeddedPrefix(dummy.toString()));
      }
      return true;
    } catch (IOException | InvalidPathException | SecurityException e) {
      return false;
    }
  }

  static Path checkedDirectory(
      String value, FilePermissionManager.Checker checker, boolean mustExist, boolean writable)
      throws IOException {
    if (value == null || value.isEmpty()) return null;
    // Never collapse a parent traversal across a symlink before checking permission.
    for (Path part : Paths.get(value)) {
      if (part.toString().equals("..")) return null;
    }
    Path requested = checker.normalize(value).orElse(null);
    if (requested == null || requested.getParent() == null) return null;

    // Resolve aliases even when a writable directory has a not-yet-created suffix.
    for (Path parent = requested; parent != null; parent = parent.getParent()) {
      Path real;
      try {
        real = parent.toRealPath();
      } catch (NoSuchFileException e) {
        if (mustExist || Files.isSymbolicLink(parent)) return null;
        continue;
      }
      Path target = real.resolve(parent.relativize(requested));
      if (target.getParent() == null || !checker.test(target) || !Files.isDirectory(real))
        return null;
      if (writable && !Files.isWritable(real)) return null;
      return target;
    }
    return null;
  }

  public static boolean isLocal(StorageEngineMeta meta) {
    int port = ConfigDescriptor.getInstance().getConfig().getPort();
    int storageIginxPort = Integer.parseInt(meta.getExtraParams().getOrDefault("iginx_port", "-1"));
    return isLocalHost(meta.getIp()) && storageIginxPort == port;
  }
}
