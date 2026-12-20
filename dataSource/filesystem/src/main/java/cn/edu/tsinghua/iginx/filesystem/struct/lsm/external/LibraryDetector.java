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
package cn.edu.tsinghua.iginx.filesystem.struct.lsm.external;

import cn.edu.tsinghua.iginx.filesystem.struct.lsm.FileLsmReadOnlyManager;
import java.io.IOException;
import java.nio.file.*;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.LoggerFactory;

final class LibraryDetector {
  private final Set<Path> warned = ConcurrentHashMap.newKeySet();

  FileLsmReadOnlyManager detect(Path path) {
    if (!path.getFileName().toString().startsWith("iginx_") || !Files.isDirectory(path))
      return null;
    try {
      return new FileLsmReadOnlyManager(path);
    } catch (IOException e) {
      if (warned.add(path))
        LoggerFactory.getLogger(LibraryDetector.class)
            .warn(
                "Reading {} as ordinary files because it is not a complete FileLsm unit: {}",
                path,
                e.getMessage());
      return null;
    }
  }
}
