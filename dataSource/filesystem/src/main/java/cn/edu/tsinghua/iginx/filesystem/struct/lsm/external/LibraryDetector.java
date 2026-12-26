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

import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest.ManifestStore;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest.ManifestStore.Catalog;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import java.io.IOException;
import java.nio.file.*;

/**
 * Only catalogs are cached. Recheck permissions, layout and exact manifest bytes on every visit.
 */
final class LibraryDetector {
  private final Cache<Path, Catalog> catalogs =
      Caffeine.newBuilder()
          .maximumWeight(8L << 20)
          .weigher((Path path, Catalog catalog) -> catalog.weight())
          .build();

  Catalog detect(Path path) throws IOException {
    if (!path.getFileName().toString().startsWith("iginx_") || !Files.isDirectory(path))
      return null;
    if (Files.notExists(path.resolve("LAYOUT"), LinkOption.NOFOLLOW_LINKS)
        && Files.notExists(path.resolve(ManifestStore.CURRENT), LinkOption.NOFOLLOW_LINKS)
        && Files.notExists(path.resolve("MANIFEST.previous"), LinkOption.NOFOLLOW_LINKS))
      return null;
    Path real = path.toRealPath();
    try {
      Catalog catalog = new ManifestStore(path, stage -> {}).catalog(catalogs.getIfPresent(real));
      catalogs.put(real, catalog);
      return catalog;
    } catch (IOException e) {
      catalogs.invalidate(real);
      throw e;
    }
  }
}
