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
package cn.edu.tsinghua.iginx.metadata;

import cn.edu.tsinghua.iginx.metadata.cache.IMetaCache;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.metadata.exception.MetaStorageException;
import cn.edu.tsinghua.iginx.metadata.hook.StorageUnitHook;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Applies the storage units and fragments that other IGinX nodes write to the meta storage. */
final class RemoteMetaChanges {

  private static final Logger LOGGER = LoggerFactory.getLogger(RemoteMetaChanges.class);

  /** Reads all storage units from the meta storage, replicas attached to their masters. */
  interface StorageUnitLoader {
    Map<String, StorageUnitMeta> load() throws MetaStorageException;
  }

  private final IMetaCache cache;

  private final LongSupplier localIginxId;

  private final List<StorageUnitHook> storageUnitHooks;

  private final StorageUnitLoader storageUnitLoader;

  RemoteMetaChanges(
      IMetaCache cache,
      LongSupplier localIginxId,
      List<StorageUnitHook> storageUnitHooks,
      StorageUnitLoader storageUnitLoader) {
    this.cache = cache;
    this.localIginxId = localIginxId;
    this.storageUnitHooks = storageUnitHooks;
    this.storageUnitLoader = storageUnitLoader;
  }

  /**
   * Prepares a storage unit created by resharding before it is written to the meta storage.
   *
   * <p>Policies build these units with the default {@code initialStorageUnit = true}, and other
   * nodes ignore initial storage units ({@link #onStorageUnit}). The fragments of the same
   * resharding are already marked as not initial; without the same mark on their units, the other
   * nodes never learnt the units and could not use the new fragments.
   */
  static StorageUnitMeta createdByResharding(StorageUnitMeta storageUnit) {
    storageUnit.setInitialStorageUnit(false);
    return storageUnit;
  }

  void onStorageUnit(String id, StorageUnitMeta storageUnit) {
    if (storageUnit == null) {
      return;
    }
    if (storageUnit.getCreatedBy() == localIginxId.getAsLong()) { // 本地创建的
      return;
    }
    if (storageUnit.isInitialStorageUnit()) { // 初始分片不通过异步事件更新
      return;
    }
    if (!cache.hasStorageUnit()) {
      return;
    }
    StorageUnitMeta originStorageUnitMeta = cache.getStorageUnit(id);
    if (originStorageUnitMeta == null) {
      if (!storageUnit.isMaster()) { // 需要加入到主节点的子节点列表中
        StorageUnitMeta masterStorageUnitMeta = cache.getStorageUnit(storageUnit.getMasterId());
        if (masterStorageUnitMeta == null) { // 子节点先于主节点加入系统中，不应该发生，报错
          LOGGER.error(
              "unexpected storage unit "
                  + storageUnit.toString()
                  + ", because it does not has a master storage unit");
        } else {
          masterStorageUnitMeta.addReplica(storageUnit);
        }
      }
    } else {
      if (storageUnit.isMaster()) {
        storageUnit.setReplicas(originStorageUnitMeta.getReplicas());
      } else {
        StorageUnitMeta masterStorageUnitMeta = cache.getStorageUnit(storageUnit.getMasterId());
        if (masterStorageUnitMeta == null) { // 子节点先于主节点加入系统中，不应该发生，报错
          LOGGER.error(
              "unexpected storage unit "
                  + storageUnit.toString()
                  + ", because it does not has a master storage unit");
        } else {
          masterStorageUnitMeta.removeReplica(originStorageUnitMeta);
          masterStorageUnitMeta.addReplica(storageUnit);
        }
      }
    }
    if (originStorageUnitMeta != null) {
      cache.updateStorageUnit(storageUnit);
      cache
          .getStorageEngine(storageUnit.getStorageEngineId())
          .removeStorageUnit(originStorageUnitMeta.getId());
    } else {
      cache.addStorageUnit(storageUnit);
    }
    cache.getStorageEngine(storageUnit.getStorageEngineId()).addStorageUnit(storageUnit);
    for (StorageUnitHook storageUnitHook : storageUnitHooks) {
      storageUnitHook.onChange(originStorageUnitMeta, storageUnit);
    }
  }

  void onFragment(boolean create, FragmentMeta fragment) {
    if (fragment == null) return;
    if (create && fragment.getCreatedBy() == localIginxId.getAsLong()) {
      return;
    }
    if (!create && fragment.getUpdatedBy() == localIginxId.getAsLong()) {
      return;
    }
    // 初始分片不通过异步事件创建；但它被别的节点重分片结束时，结束这一更新必须应用，
    // 否则本节点仍按未结束的旧分片读写截断点之后的数据。
    if (create && fragment.isInitialFragment()) {
      return;
    }
    if (!cache.hasFragment()) {
      return;
    }
    if (!create
        && cache.getFragmentMapByExactColumnsInterval(fragment.getColumnsInterval()).isEmpty()) {
      LOGGER.warn("ignore the update of fragment {} that this node does not know", fragment);
      return;
    }
    StorageUnitMeta masterStorageUnit = masterStorageUnitOf(fragment);
    if (masterStorageUnit == null) {
      LOGGER.error(
          "ignore fragment {}: its storage unit {} is not in the meta storage",
          fragment,
          fragment.getMasterStorageUnitId());
      return;
    }
    fragment.setMasterStorageUnit(masterStorageUnit);
    if (create) {
      cache.addFragment(fragment);
    } else {
      cache.updateFragment(fragment);
    }
  }

  /**
   * The master storage unit of a fragment. Storage units and fragments are delivered separately, so
   * the fragment may come first; the unit and its replicas are then read from the meta storage.
   */
  private StorageUnitMeta masterStorageUnitOf(FragmentMeta fragment) {
    String id = fragment.getMasterStorageUnitId();
    StorageUnitMeta masterStorageUnit = cache.getStorageUnit(id);
    if (masterStorageUnit != null) {
      return masterStorageUnit;
    }
    Map<String, StorageUnitMeta> stored;
    try {
      stored = storageUnitLoader.load();
    } catch (MetaStorageException e) {
      LOGGER.error("cannot load storage unit {} of fragment {}", id, fragment, e);
      return null;
    }
    masterStorageUnit = stored.get(id);
    if (masterStorageUnit == null) {
      return null;
    }
    addStorageUnit(masterStorageUnit);
    for (StorageUnitMeta replica : masterStorageUnit.getReplicas()) {
      if (cache.getStorageUnit(replica.getId()) == null) {
        addStorageUnit(replica);
      }
    }
    LOGGER.info("loaded storage unit {} of fragment {} ahead of its event", id, fragment);
    return masterStorageUnit;
  }

  private void addStorageUnit(StorageUnitMeta storageUnit) {
    cache.addStorageUnit(storageUnit);
    cache.getStorageEngine(storageUnit.getStorageEngineId()).addStorageUnit(storageUnit);
    for (StorageUnitHook storageUnitHook : storageUnitHooks) {
      storageUnitHook.onChange(null, storageUnit);
    }
  }
}
