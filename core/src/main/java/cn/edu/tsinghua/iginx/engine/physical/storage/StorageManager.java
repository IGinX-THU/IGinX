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
package cn.edu.tsinghua.iginx.engine.physical.storage;

import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.storage.reconnect.StorageReconnectionManager;
import cn.edu.tsinghua.iginx.metadata.DefaultMetaManager;
import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import cn.edu.tsinghua.iginx.utils.Pair;
import com.google.common.util.concurrent.Striped;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import org.quartz.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class StorageManager {

  private static final Logger LOGGER = LoggerFactory.getLogger(StorageManager.class);

  private static final Map<StorageEngineType, ClassLoader> classLoaders = new ConcurrentHashMap<>();

  private static boolean hasInitLoaders = false;

  private static final Map<StorageEngineType, String> drivers = new ConcurrentHashMap<>();

  private static final Map<Long, Pair<IStorage, ThreadPoolExecutor>> storageMap =
      new ConcurrentHashMap<>();

  // Constructing a local engine can already acquire an exclusive writer lock.
  private static final Striped<Lock> engineLocks = Striped.lock(64);

  public StorageManager(List<StorageEngineMeta> metaList) {
    initClassLoaderAndDrivers();
    List<StorageEngineMeta> successList = new ArrayList<>();
    for (StorageEngineMeta meta : metaList) {
      if (initStorage(meta)) {
        successList.add(meta);
      } else {
        StorageReconnectionManager.getInstance().addStorageEngine(meta);
      }
    }
    if (!DefaultMetaManager.getInstance().publishStorageConnections(successList)) {
      for (StorageEngineMeta meta : successList)
        StorageReconnectionManager.getInstance().addStorageEngine(meta);
    }
  }

  /** 仅适用于已经被注册的引擎 */
  public static boolean testEngineConnection(StorageEngineMeta meta) {
    long id = meta.getId();
    if (id < 0) {
      LOGGER.error("Storage engine id must be >= 0");
      return false;
    }
    LOGGER.debug("Testing connection for id={}, {}", id, meta);
    LOGGER.debug(storageMap.keySet().toString());
    // Metadata removal and local connection release can complete at different times.
    Pair<IStorage, ThreadPoolExecutor> storage = storageMap.get(id);
    if (storage == null) {
      LOGGER.debug("No local storage connection for id={}", id);
      return false;
    }
    return storage.k.testConnection(meta);
  }

  public static Pair<ColumnsInterval, KeyInterval> getBoundaryOfStorage(StorageEngineMeta meta) {
    return getBoundaryOfStorage(meta, null);
  }

  public static Pair<ColumnsInterval, KeyInterval> getBoundaryOfStorage(
      StorageEngineMeta meta, String dataPrefix) {
    StorageEngineType engine = meta.getStorageEngine();
    IStorage storage = null;
    try {
      Pair<IStorage, ThreadPoolExecutor> registered = storageMap.get(meta.getId());
      if (registered != null) {
        return registered.k.getBoundaryOfStorage(dataPrefix);
      }
      initClassLoaderAndDrivers();
      storage = createStorage(meta);
      return storage.getBoundaryOfStorage(dataPrefix);
    } catch (Exception e) {
      LOGGER.error("unexpected error when process engine {}:", engine, e);
      return null;
    } finally {
      releaseUnregisteredStorage(storage);
    }
  }

  public static void releaseUnregisteredStorage(IStorage storage) {
    if (storage != null) {
      try {
        storage.release();
      } catch (Exception e) {
        LOGGER.error("Cannot release unregistered storage", e);
      }
    }
  }

  private static IStorage createStorage(StorageEngineMeta meta)
      throws ReflectiveOperationException {
    StorageEngineType engine = meta.getStorageEngine();
    return (IStorage)
        classLoaders
            .get(engine)
            .loadClass(drivers.get(engine))
            .getConstructor(StorageEngineMeta.class)
            .newInstance(meta);
  }

  private static boolean initStorage(StorageEngineMeta meta) {
    return initStorage(meta, null);
  }

  static boolean initStorage(StorageEngineMeta meta, IStorage candidate) {
    long id = meta.getId();
    Lock lock = engineLocks.get(id);
    lock.lock();
    try {
      Pair<IStorage, ThreadPoolExecutor> current = storageMap.get(id);
      if (current != null) {
        if (candidate == current.k) {
          candidate = null;
        }
        return current.k.testConnection(meta);
      }
      if (candidate == null) {
        candidate = initStorageInstance(meta);
        if (candidate == null) {
          return false;
        }
      }
      ThreadPoolExecutor dispatcher =
          new StorageTaskThreadPoolExecutor(
              ConfigDescriptor.getInstance().getConfig().getPhysicalTaskThreadPoolSizePerStorage(),
              Integer.MAX_VALUE,
              60L,
              TimeUnit.SECONDS,
              new SynchronousQueue<>());
      storageMap.put(id, new Pair<>(candidate, dispatcher));
      candidate = null; // ownership transferred to storageMap
      return true;
    } catch (Exception e) {
      LOGGER.error("Cannot register storage {}", meta, e);
      return false;
    } finally {
      releaseUnregisteredStorage(candidate);
      lock.unlock();
    }
  }

  private static synchronized void initClassLoaderAndDrivers() {
    if (hasInitLoaders) {
      return;
    }
    String[] parts = ConfigDescriptor.getInstance().getConfig().getDatabaseClassNames().split(",");
    for (String part : parts) {
      String[] kAndV = part.split("=");
      if (kAndV.length != 2) {
        LOGGER.error("unexpected database class names: {}", part);
        System.exit(-1);
      }
      String storage = kAndV[0];
      String driver = kAndV[1];
      try {
        ClassLoader classLoader = new StorageEngineClassLoader(storage);
        StorageEngineType type = StorageEngineType.valueOf(storage.toLowerCase());
        classLoaders.put(type, classLoader);
        drivers.put(type, driver);
      } catch (IOException e) {
        LOGGER.error("encounter error when init class loader for {}: {}", storage, e);
        System.exit(-1);
      }
    }
    hasInitLoaders = true;
  }

  public Map<Long, Pair<IStorage, ThreadPoolExecutor>> getStorageMap() {
    return storageMap;
  }

  public Pair<IStorage, ThreadPoolExecutor> getStorage(long id) {
    return storageMap.get(id);
  }

  public boolean addStorage(StorageEngineMeta meta) {
    if (!initStorage(meta)) {
      LOGGER.error("add storage {} failure!", meta);
      return false;
    } else {
      LOGGER.info("add storage {} success.", meta);
    }
    return true;
  }

  public boolean addStorage(StorageEngineMeta meta, IStorage storage) {
    if (!initStorage(meta, storage)) {
      LOGGER.error("add storage {} failure!", meta);
      return false;
    } else {
      LOGGER.info("add storage {} success.", meta);
    }
    return true;
  }

  public static IStorage initStorageInstance(StorageEngineMeta meta) {
    IStorage storage = null;
    try {
      storage = createStorage(meta);
      if (storage.testConnection(meta)) {
        return storage;
      }
      LOGGER.error("Connection test for {} failed", meta);
    } catch (Exception e) {
      LOGGER.error("add storage {} failure!", meta, e);
    }
    releaseUnregisteredStorage(storage);
    return null;
  }

  public boolean releaseStorage(StorageEngineMeta meta) throws PhysicalException {
    long id = meta.getId();
    Lock lock = engineLocks.get(id);
    lock.lock();
    try {
      return releaseStorage(id);
    } finally {
      lock.unlock();
    }
  }

  private boolean releaseStorage(long id) throws PhysicalException {
    Pair<IStorage, ThreadPoolExecutor> pair = storageMap.get(id);
    if (pair == null) {
      LOGGER.warn("Storage id {} not found", id);
      return false;
    }

    ThreadPoolExecutor dispatcher = pair.getV();
    dispatcher.shutdown(); // 停止接收新任务
    try {
      if (!dispatcher.awaitTermination(60, TimeUnit.SECONDS)) { // 等待任务完成
        dispatcher.shutdownNow(); // 如果时间内未完成任务，强制关闭
        if (!dispatcher.awaitTermination(60, TimeUnit.SECONDS)) {
          LOGGER.error("Executor did not terminate");
        }
      }
    } catch (InterruptedException ie) {
      dispatcher.shutdownNow();
      LOGGER.error("unexpected exception occurred in releasing storage engine: ", ie);
      return false;
    }

    pair.getK().release();
    storageMap.remove(id);
    return true;
  }
}
