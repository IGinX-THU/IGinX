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
package cn.edu.tsinghua.iginx.filesystem.service.storage;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MAX_VAL;
import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MIN_VAL;

import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.filesystem.common.DataUnits;
import cn.edu.tsinghua.iginx.filesystem.common.FileSystemException;
import cn.edu.tsinghua.iginx.filesystem.service.Service;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.struct.FileManager;
import cn.edu.tsinghua.iginx.filesystem.struct.FileStructure;
import cn.edu.tsinghua.iginx.filesystem.struct.FileStructureManager;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.FileLsm;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.FileLsmLibrary;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest.ManifestStore;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.external.FileTree;
import cn.edu.tsinghua.iginx.filesystem.struct.units.UnitsMerger;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataBoundary;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataUnit;
import cn.edu.tsinghua.iginx.thrift.AggregateType;
import java.io.Closeable;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class StorageService implements Service {

  private static final Logger LOGGER = LoggerFactory.getLogger(StorageService.class);

  private static final String IGINX_DATA_PREFIX = "iginx_";

  private final StorageConfig dataConfig;
  private final StorageConfig dummyConfig;

  private final FileStructure dataStructure;
  private final FileStructure dummyStructure;

  private final Closeable dataShared;
  private final Closeable dummyShared;

  @GuardedBy("this")
  private final ConcurrentHashMap<DataUnit, FileManager> managers = new ConcurrentHashMap<>();

  private volatile boolean closed = false;

  public StorageService(@Nullable StorageConfig dataConfig, @Nullable StorageConfig dummyConfig)
      throws FileSystemException {
    this.dataConfig = dataConfig;
    this.dummyConfig = dummyConfig;

    LOGGER.debug("dataConfig: {}", dataConfig);
    LOGGER.debug("dummyConfig: {}", dummyConfig);

    this.dataStructure = getFileStructure(dataConfig);
    this.dummyStructure = getFileStructure(dummyConfig);

    LOGGER.debug("dataStructure: {}", dataStructure);
    LOGGER.debug("dummyStructure: {}", dummyStructure);

    this.dataShared = getShared(dataConfig, dataStructure);
    this.dummyShared = getShared(dummyConfig, dummyStructure);

    try {
      initManager();
    } catch (IOException | RuntimeException e) {
      try {
        close();
      } catch (FileSystemException failure) {
        e.addSuppressed(failure);
      }
      throw new FileSystemException("failed to initialize storage service: " + e.getMessage(), e);
    }
  }

  @Nullable
  private static FileStructure getFileStructure(@Nullable StorageConfig config)
      throws FileSystemException {
    if (config == null) {
      return null;
    }
    FileStructure structure = FileStructureManager.getInstance().getByName(config.getStruct());
    if (structure == null) {
      String message = String.format("unknown file structure %s", config.getStruct());
      throw new FileSystemException(message);
    }
    return structure;
  }

  @Nullable
  private static Closeable getShared(@Nullable StorageConfig config, FileStructure structure)
      throws FileSystemException {
    if (config == null) {
      return null;
    }
    try {
      return structure.newShared(config.getConfig());
    } catch (IOException e) {
      String message = String.format("failed to create shared for %s", config.getStruct());
      throw new FileSystemException(message, e);
    }
  }

  private void initManager() throws IOException {
    if (dataConfig != null) {
      if (!dataStructure.supportWrite())
        throw new IOException("Read-only data.struct " + dataConfig.getStruct());
      Path root = Paths.get(dataConfig.getRoot());
      List<String> units = getUnitsIn(root, true);
      // Reject incompatible roots before opening the first writer or doing any orphan cleanup.
      if (FileLsm.NAME.equals(dataConfig.getStruct())) {
        if (Files.isSymbolicLink(root)) throw new IOException("Linked storage root " + root);
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(root)) {
          for (Path path : entries) {
            if (!path.getFileName().toString().startsWith(IGINX_DATA_PREFIX))
              throw new IOException("Expected an empty directory or a FileLsm library at " + root);
            ManifestStore.checkWriterLayout(path);
          }
        }
      } else {
        for (String unitName : units)
          if (Files.exists(getPathOf(root, unitName).resolve("LAYOUT"), LinkOption.NOFOLLOW_LINKS))
            throw new IOException("FileLsm library " + root + " requires data.struct=FileLsm");
      }
      for (String unitName : units) {
        getOrCreateManager(DataUnits.of(false, unitName));
      }
    }

    if (dummyConfig != null) {
      if (!FileTree.NAME.equals(dummyConfig.getStruct())) {
        FileManager mergedDummyManager;
        if (FileLsm.NAME.equals(dummyConfig.getStruct())) {
          Path root = Paths.get(dummyConfig.getRoot());
          if (!Files.isDirectory(root)) throw new IOException("Missing FileLsm library " + root);
          mergedDummyManager = new FileLsmLibrary(root);
        } else {
          mergedDummyManager = new UnitsMerger(this::getNamedDummyUnits);
        }
        managers.put(DataUnits.of(true, null), mergedDummyManager);
      } else {
        getOrCreateManager(DataUnits.of(true, null));
      }
    }
  }

  private TreeMap<DataUnit, FileManager> getNamedDummyUnits() throws IOException {
    for (String unitName : getUnitsIn(Paths.get(dummyConfig.getRoot()), false)) {
      getOrCreateManager(DataUnits.of(true, unitName));
    }
    TreeMap<DataUnit, FileManager> dummyManagers =
        new TreeMap<>(Comparator.comparing(DataUnit::getName));
    managers.forEach(
        (unit, manager) -> {
          if (unit.isDummy() && unit.getName() != null) {
            dummyManagers.put(unit, manager);
          }
        });
    return dummyManagers;
  }

  private static List<String> getUnitsIn(Path root, boolean create) throws IOException {
    List<String> units = new ArrayList<>();
    try (DirectoryStream<Path> stream =
        Files.newDirectoryStream(
            root, path -> path.getFileName().toString().startsWith(IGINX_DATA_PREFIX))) {
      for (Path path : stream) {
        String unitNameWithPrefix = path.getFileName().toString();
        String unitName = unitNameWithPrefix.substring(IGINX_DATA_PREFIX.length());
        units.add(unitName);
      }
    } catch (NoSuchFileException e) {
      if (!create) throw e;
      LOGGER.info("creating directory {} because it does not exist", root);
      Files.createDirectories(root);
    }
    return units;
  }

  private synchronized FileManager getOrCreateManager(DataUnit unit) throws IOException {
    if (closed) throw new IOException("Storage service is closed");
    FileManager manager = managers.get(unit);
    if (manager == null) {
      manager = createManager(unit);
      managers.put(unit, manager);
    }
    return manager;
  }

  private FileManager createManager(DataUnit unit) throws IOException {
    if (unit.isDummy()) {
      if (dummyConfig == null) {
        throw new IllegalStateException("dummy Unit data is requested but is not configured");
      }

      Path dummyRoot = Paths.get(dummyConfig.getRoot());
      if (unit.getName() != null) {
        dummyRoot = getPathOf(dummyRoot, unit.getName());
      }

      LOGGER.info("creating {} reader for {} in {}", dummyStructure, unit, dummyRoot);
      return dummyStructure.newReader(dummyRoot, dummyShared);
    } else {
      if (dataConfig == null) {
        throw new IllegalStateException("data Unit is requested but is not configured");
      }

      Path dataRoot = Paths.get(dataConfig.getRoot());
      Path dataUnitRoot = getPathOf(dataRoot, unit.getName());

      LOGGER.info("creating {} writer for {} in {}", dataStructure, unit, dataUnitRoot);
      if (!FileLsm.NAME.equals(dataConfig.getStruct())
          && Files.exists(dataUnitRoot.resolve("LAYOUT"))) {
        throw new IOException("FileLsm unit " + dataUnitRoot + " requires data.struct=FileLsm");
      }
      return dataStructure.newWriter(dataUnitRoot, dataShared);
    }
  }

  private static Path getPathOf(Path root, String unitName) {
    if (unitName == null) {
      return root;
    } else {
      if (unitName.contains("..") || unitName.contains("/") || unitName.contains("\\")) {
        throw new IllegalArgumentException("Invalid unit name: " + unitName);
      }
      return root.resolve(IGINX_DATA_PREFIX + unitName);
    }
  }

  @Override
  public Map<DataUnit, DataBoundary> getUnits(@Nullable String prefix) throws FileSystemException {
    Map<DataUnit, DataBoundary> boundariesForEachUnit = new HashMap<>();
    for (DataUnit unit : managers.keySet()) {
      if (unit.isDummy() && unit.getName() != null) {
        continue;
      }
      DataBoundary boundary = getBoundary(unit, prefix);
      boundariesForEachUnit.put(unit, boundary);
    }
    return boundariesForEachUnit;
  }

  private static final DataBoundary DATA_BOUNDARY = new DataBoundary(KEY_MIN_VAL, KEY_MAX_VAL);
  private volatile DataBoundary dummyBoundary = null;
  private volatile String lastPrefix = null;

  // TODO: use lock and cache in better way
  private DataBoundary getBoundary(DataUnit unit, @Nullable String prefix)
      throws FileSystemException {
    if (unit.isDummy()) {
      try {
        if (dummyConfig != null && FileLsm.NAME.equals(dummyConfig.getStruct()))
          return getOrCreateManager(unit).getBoundary(prefix);
        if (dummyBoundary == null || !Objects.equals(prefix, lastPrefix))
          synchronized (this) {
            FileManager manager = getOrCreateManager(unit);
            dummyBoundary = manager.getBoundary(prefix);
            lastPrefix = prefix;
          }
        return dummyBoundary;
      } catch (IOException e) {
        String message =
            String.format("failed to get boundary for unit %s with prefix %s", unit, prefix);
        throw new FileSystemException(message, e);
      }
    } else {
      return DATA_BOUNDARY;
    }
  }

  @Override
  public RowStream query(DataUnit unit, DataTarget target, @Nullable AggregateType aggregate)
      throws FileSystemException {
    try {
      FileManager manager = getOrCreateManager(unit);
      return manager.query(target, aggregate);
    } catch (IOException e) {
      String msg;
      if (LOGGER.isDebugEnabled()) {
        msg =
            String.format(
                "failed to query data from %s with target %s and aggregate %s",
                unit, target, aggregate);
      } else {
        msg = "Failed to query data";
      }
      throw new FileSystemException(msg, e);
    }
  }

  // TODO: close and remove manager after clear all data
  @Override
  public void delete(DataUnit unit, DataTarget target) throws FileSystemException {
    if (unit.isDummy()) {
      throw new IllegalStateException("cannot delete data from dummy unit");
    }
    try {
      FileManager manager = getOrCreateManager(unit);
      manager.delete(target);
    } catch (IOException e) {
      String msg;
      if (LOGGER.isDebugEnabled()) {
        msg = String.format("failed to delete unit %s with target %s", unit, target);
      } else {
        msg = "failed to delete data";
      }
      throw new FileSystemException(msg, e);
    }
  }

  @Override
  public void insert(DataUnit unit, DataView dataView) throws FileSystemException {
    if (unit.isDummy()) {
      throw new IllegalStateException("cannot insert data into dummy unit");
    }
    try {
      FileManager manager = getOrCreateManager(unit);
      manager.insert(dataView);
    } catch (IOException e) {
      String msg;
      if (LOGGER.isDebugEnabled()) {
        msg = String.format("failed to insert data to %s", unit);
      } else {
        msg = "failed to insert data";
      }
      throw new FileSystemException(msg, e);
    }
  }

  @Override
  public synchronized void close() throws FileSystemException {
    if (closed && managers.isEmpty()) return;
    closed = true;
    FileSystemException exception = new FileSystemException("Failed to close storage service");
    for (Map.Entry<DataUnit, FileManager> entry : managers.entrySet()) {
      try {
        entry.getValue().close();
        managers.remove(entry.getKey(), entry.getValue());
      } catch (IOException e) {
        exception.addSuppressed(e);
      }
    }
    // A failed checkpoint owns a frozen table and the writer lock. Let close retry it.
    if (!managers.isEmpty()) throw exception;
    if (dataShared != null) {
      try {
        dataShared.close();
      } catch (IOException e) {
        exception.addSuppressed(e);
      }
    }
    if (dummyShared != null) {
      try {
        dummyShared.close();
      } catch (IOException e) {
        exception.addSuppressed(e);
      }
    }
    if (exception.getSuppressed().length > 0) {
      throw exception;
    }
  }
}
