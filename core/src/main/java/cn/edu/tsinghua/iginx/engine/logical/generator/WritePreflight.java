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
package cn.edu.tsinghua.iginx.engine.logical.generator;

import cn.edu.tsinghua.iginx.engine.physical.PhysicalEngineImpl;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.exception.UnconnectedStorageException;
import cn.edu.tsinghua.iginx.engine.physical.storage.IStorage;
import cn.edu.tsinghua.iginx.engine.shared.operator.Delete;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.metadata.IMetaManager;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import java.util.function.LongFunction;

/** Check the actual destinations of a logical plan before any physical task can be submitted. */
final class WritePreflight {
  private final LongFunction<StorageEngineMeta> engines;
  private final LongFunction<IStorage> storages;

  WritePreflight(LongFunction<StorageEngineMeta> engines, LongFunction<IStorage> storages) {
    this.engines = engines;
    this.storages = storages;
  }

  static WritePreflight create(IMetaManager metaManager) {
    return new WritePreflight(
        metaManager::getStorageEngine,
        PhysicalEngineImpl.getInstance().getStoragePhysicalTaskExecutor()::getStorageForWrite);
  }

  /** The keys are the inclusive bounds of the values routed to the fragment. */
  void insert(FragmentMeta fragment, long firstKey, long lastKey) throws PhysicalException {
    checkTargets(fragment, OperatorType.Insert, storage -> storage.checkInsert(firstKey, lastKey));
  }

  void delete(FragmentMeta fragment, Delete delete) throws PhysicalException {
    checkTargets(fragment, OperatorType.Delete, storage -> storage.checkDelete(delete));
  }

  private void checkTargets(FragmentMeta fragment, OperatorType type, Check check)
      throws PhysicalException {
    StorageUnitMeta master = fragment.getMasterStorageUnit();
    if (!fragment.isValid() || fragment.isDummyFragment() || master == null) {
      throw new SQLParserException("Cannot modify a historical or unresolved fragment.");
    }
    checkTarget(master, type, check);
    for (StorageUnitMeta replica : master.getReplicas()) {
      checkTarget(replica, type, check);
    }
  }

  private void checkTarget(StorageUnitMeta unit, OperatorType type, Check check)
      throws PhysicalException {
    long id = writable(unit).getId();
    IStorage storage = storages.apply(id);
    if (storage == null) {
      throw new UnconnectedStorageException(type, id);
    }
    try {
      check.accept(storage);
    } catch (PhysicalException e) {
      throw new SQLParserException("Storage engine " + id + ": " + e.getMessage());
    }
  }

  private StorageEngineMeta writable(StorageUnitMeta unit) {
    if (unit == null || !unit.isIfValid() || unit.isDummy()) {
      throw new SQLParserException("Cannot modify an invalid or historical storage unit.");
    }
    StorageEngineMeta engine = engines.apply(unit.getStorageEngineId());
    if (engine == null
        || engine.isReadOnly()
        || engine.getStorageEngine() == null
        || engine.getStorageEngine() == StorageEngineType.unknown) {
      throw new SQLParserException(
          "Cannot modify read-only or unresolved storage: " + unit.getStorageEngineId());
    }
    return engine;
  }

  private interface Check {
    void accept(IStorage storage) throws PhysicalException;
  }
}
