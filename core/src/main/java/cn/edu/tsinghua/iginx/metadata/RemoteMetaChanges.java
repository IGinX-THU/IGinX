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
import cn.edu.tsinghua.iginx.metadata.hook.StorageUnitHook;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Applies the storage units and fragments that other IGinX nodes write to the meta storage.
 *
 * <p>Storage engines, storage units and fragments are watched separately, so a change may arrive
 * before the one it refers to. Such a change waits here and is applied as soon as the missing one
 * arrives. The meta storage is never read from a change hook: {@code IMetaStorage.loadStorageUnit}
 * and {@code loadFragment} stay reserved for the initialization of the cache, which holds the
 * distributed locks (and, for ZooKeeper, registers the listeners).
 *
 * <p>The hooks run on different threads. All of them go through the lock of this object, so the
 * units of other nodes are still applied one at a time.
 *
 * <p>A change is compared with the cached state rather than with its author: the same change may be
 * delivered twice (a ZooKeeper listener first reports what was just loaded), and changes missed
 * while a watch was down are delivered as one.
 */
final class RemoteMetaChanges {

  private static final Logger LOGGER = LoggerFactory.getLogger(RemoteMetaChanges.class);

  private final IMetaCache cache;

  private final LongSupplier localIginxId;

  private final List<StorageUnitHook> storageUnitHooks;

  /** Units whose storage engine or master unit has not arrived yet, by unit id. */
  private final Map<String, StorageUnitMeta> waitingUnits = new LinkedHashMap<>();

  /** Fragments whose storage unit has not arrived yet, by {@link #keyOf}. */
  private final Map<String, FragmentMeta> waitingFragments = new LinkedHashMap<>();

  RemoteMetaChanges(
      IMetaCache cache, LongSupplier localIginxId, List<StorageUnitHook> storageUnitHooks) {
    this.cache = cache;
    this.localIginxId = localIginxId;
    this.storageUnitHooks = storageUnitHooks;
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

  /** Must be called after a storage engine is added to the cache. */
  synchronized void onStorageEngineAdded() {
    applyWaiting();
  }

  synchronized void onStorageUnit(String id, StorageUnitMeta storageUnit) {
    if (storageUnit == null) {
      return;
    }
    // The state of a replica is the one thing of a unit that changes after it is created, and
    // any node may change it, the units this node created included. Take it over in place: the
    // fragments and the replica list of the master refer to this very object.
    StorageUnitMeta known = cache.getStorageUnit(storageUnit.getId());
    if (known != null && known.state() != storageUnit.state()) {
      LOGGER.info(
          "storage unit {} is {} (was {})", known.getId(), storageUnit.state(), known.state());
      known.setState(storageUnit.state());
      for (StorageUnitHook storageUnitHook : storageUnitHooks) {
        storageUnitHook.onChange(known, known);
      }
    }
    if (storageUnit.getCreatedBy() == localIginxId.getAsLong()) { // 本地创建的
      return;
    }
    // 缓存先初始化单元、再初始化分片，且全程持锁：未完成时，加载的结果已包含这个单元
    if (!cache.hasStorageUnit() || !cache.hasFragment()) {
      return;
    }
    // 初始单元不通过异步事件更新。初始化完成后仍未知的单元只可能来自重分片，不论它如何标记：
    // 旧版本节点重分片时创建的单元也带有初始标记（见 createdByResharding）
    if (storageUnit.isInitialStorageUnit() && cache.getStorageUnit(storageUnit.getId()) != null) {
      return;
    }
    waitingUnits.put(storageUnit.getId(), storageUnit);
    applyWaiting();
    if (waitingUnits.containsKey(storageUnit.getId())) {
      LOGGER.warn("{} waits for its storage engine or its master storage unit", storageUnit);
    }
  }

  synchronized void onFragment(boolean create, FragmentMeta fragment) {
    if (fragment == null) return;
    if (!create && fragment.getUpdatedBy() == localIginxId.getAsLong()) {
      return;
    }
    if (!cache.hasFragment()) {
      return;
    }
    String key = keyOf(fragment);
    if (cachedFragment(fragment) == null && !waitingFragments.containsKey(key)) {
      if (!create) {
        LOGGER.warn("ignore the update of fragment {} that this node does not know", fragment);
        return;
      }
      if (fragment.getCreatedBy() == localIginxId.getAsLong()) { // 本地创建、且已从本地缓存移除的
        return;
      }
      if (fragment.isInitialFragment()) { // 初始分片不通过异步事件创建
        return;
      }
    }
    // 本节点已有的分片，不论事件是创建还是更新、由谁创建，都按状态比较后应用（见 applyFragment）：
    // 监视断开期间“本节点创建、被别的节点结束”会合并成一个创建事件，按创建者跳过就会漏掉结束，
    // 本节点会继续按未结束的旧分片读写截断点之后的数据。初始分片的结束同理。
    waitingFragments.put(key, fragment);
    applyWaiting();
    if (waitingFragments.containsKey(key)) {
      LOGGER.warn(
          "fragment {} waits for its storage unit {}", fragment, fragment.getMasterStorageUnitId());
    }
  }

  /** Applies the waiting changes whose prerequisites are in the cache. */
  private void applyWaiting() {
    boolean progress = !waitingUnits.isEmpty();
    while (progress) { // a unit may unblock its replicas
      progress = false;
      for (StorageUnitMeta unit : new ArrayList<>(waitingUnits.values())) {
        if (cache.getStorageEngine(unit.getStorageEngineId()) != null
            && (unit.isMaster() || cache.getStorageUnit(unit.getMasterId()) != null)) {
          waitingUnits.remove(unit.getId());
          applyStorageUnit(unit);
          progress = true;
        }
      }
    }
    for (Map.Entry<String, FragmentMeta> entry : new ArrayList<>(waitingFragments.entrySet())) {
      StorageUnitMeta unit = cache.getStorageUnit(entry.getValue().getMasterStorageUnitId());
      if (unit != null) {
        waitingFragments.remove(entry.getKey());
        applyFragment(entry.getValue(), unit);
      }
    }
  }

  private void applyStorageUnit(StorageUnitMeta storageUnit) {
    StorageUnitMeta originStorageUnitMeta = cache.getStorageUnit(storageUnit.getId());
    if (storageUnit.isMaster()) {
      if (originStorageUnitMeta != null) {
        storageUnit.setReplicas(originStorageUnitMeta.getReplicas());
      }
    } else { // 需要加入到主节点的子节点列表中
      StorageUnitMeta masterStorageUnitMeta = cache.getStorageUnit(storageUnit.getMasterId());
      if (originStorageUnitMeta != null) {
        masterStorageUnitMeta.removeReplica(originStorageUnitMeta);
      }
      masterStorageUnitMeta.addReplica(storageUnit);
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

  private void applyFragment(FragmentMeta fragment, StorageUnitMeta masterStorageUnit) {
    FragmentMeta cached = cachedFragment(fragment);
    if (cached != null) {
      long cachedEnd = cached.getKeyInterval().getEndKey();
      long end = fragment.getKeyInterval().getEndKey();
      if (end == cachedEnd
          && fragment.getMasterStorageUnitId().equals(cached.getMasterStorageUnitId())) {
        return; // 本节点自己的写入，或重复送达
      }
      if (end == Long.MAX_VALUE && cachedEnd != Long.MAX_VALUE) {
        return; // 分片结束后不会重新打开：这是迟到的旧状态
      }
    }
    fragment.setMasterStorageUnit(masterStorageUnit);
    if (cached == null) {
      cache.addFragment(fragment);
    } else {
      cache.updateFragment(fragment);
    }
  }

  /** The cached fragment with the same columns interval and start key, or null. */
  private FragmentMeta cachedFragment(FragmentMeta fragment) {
    for (FragmentMeta cached :
        cache.getFragmentMapByExactColumnsInterval(fragment.getColumnsInterval())) {
      if (cached.getKeyInterval().getStartKey() == fragment.getKeyInterval().getStartKey()) {
        return cached;
      }
    }
    return null;
  }

  /** Identifies a fragment like its path in the meta storage: ending it does not change the key. */
  private static String keyOf(FragmentMeta fragment) {
    return fragment.getColumnsInterval() + "/" + fragment.getKeyInterval().getStartKey();
  }
}
