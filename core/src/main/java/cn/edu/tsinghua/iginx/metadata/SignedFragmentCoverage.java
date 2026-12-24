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

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MIN_VAL;

import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.metadata.exception.MetaStorageException;
import cn.edu.tsinghua.iginx.metadata.storage.IMetaStorage;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/** Upgrades the locked, complete metadata snapshot before any cache eviction. */
final class SignedFragmentCoverage {
  private SignedFragmentCoverage() {}

  static void complete(
      IMetaStorage storage,
      Map<String, StorageUnitMeta> units,
      Map<ColumnsInterval, List<FragmentMeta>> fragments,
      long creator)
      throws MetaStorageException {
    // Column cuts may have changed between the negative history and the fragment owning zero.
    TreeSet<String> cuts = new TreeSet<>();
    Set<ColumnsInterval> managed = new HashSet<>();
    List<FragmentMeta> history = new ArrayList<>();
    for (List<FragmentMeta> group : fragments.values()) {
      for (FragmentMeta fragment : group) {
        KeyInterval keys = fragment.getKeyInterval();
        if (fragment.isDummyFragment() || keys.getStartKey() >= keys.getEndKey()) {
          continue;
        }
        ColumnsInterval columns = fragment.getColumnsInterval();
        // Later splits establish managed paths, but must not split the negative backfill.
        managed.add(columns);
        if (keys.getStartKey() > 0) continue;
        history.add(fragment);
        if (columns.getStartColumn() != null) cuts.add(columns.getStartColumn());
        if (columns.getEndColumn() != null) cuts.add(columns.getEndColumn());
      }
    }
    history.sort(Comparator.comparingLong(f -> f.getKeyInterval().getStartKey()));
    List<FragmentMeta> planned = new ArrayList<>();
    List<String> ends = new ArrayList<>(cuts);
    ends.add(null);
    String start = null;
    for (String end : ends) {
      ColumnsInterval columns = new ColumnsInterval(start, end);
      long cursor = KEY_MIN_VAL;
      FragmentMeta zeroOwner = null;
      List<KeyInterval> missing = new ArrayList<>();
      for (FragmentMeta fragment : history) {
        ColumnsInterval bounds = fragment.getColumnsInterval();
        if (start == null ? bounds.getStartColumn() != null : !bounds.isContain(start)) continue;
        KeyInterval keys = fragment.getKeyInterval();
        if (cursor < keys.getStartKey()) {
          missing.add(new KeyInterval(cursor, keys.getStartKey()));
        }
        cursor = Math.max(cursor, keys.getEndKey());
        if (cursor > 0) {
          zeroOwner = fragment;
          break;
        }
      }
      if (zeroOwner == null) {
        for (ColumnsInterval range : managed) {
          if (!range.isCompletelyBefore(start)
              && !columns.isCompletelyBefore(range.getStartColumn())) {
            throw new MetaStorageException(
                "No fragment owns key 0 for " + columns.getIntersect(range));
          }
        }
      } else if (!missing.isEmpty()) {
        StorageUnitMeta owner = units.get(zeroOwner.getMasterStorageUnitId());
        if (owner == null || !owner.isMaster()) {
          throw new MetaStorageException("Missing master for legacy fragment " + zeroOwner);
        }
        for (KeyInterval gap : missing) {
          planned.add(new FragmentMeta(columns, gap, owner));
        }
      }
      start = end;
    }

    // Validate the whole snapshot before allocating any new units. Some backends read a whole unit.
    for (FragmentMeta prefix : planned) {
      StorageUnitMeta owner = prefix.getMasterStorageUnit();
      StorageUnitMeta master = copyUnit(storage, units, owner, null, creator);
      for (StorageUnitMeta replica : owner.getReplicas()) {
        master.addReplica(copyUnit(storage, units, replica, master.getId(), creator));
      }
      prefix.setMasterStorageUnit(master);
      prefix.setCreatedBy(creator);
      prefix.setInitialFragment(false);
      storage.addFragment(prefix);
      fragments
          .computeIfAbsent(prefix.getColumnsInterval(), ignored -> new ArrayList<>())
          .add(prefix);
    }
  }

  private static StorageUnitMeta copyUnit(
      IMetaStorage storage,
      Map<String, StorageUnitMeta> units,
      StorageUnitMeta source,
      String master,
      long creator)
      throws MetaStorageException {
    String id = storage.addStorageUnit();
    StorageUnitMeta unit = source.renameStorageUnitMeta(id, master == null ? id : master);
    unit.setInitialStorageUnit(false);
    unit.setCreatedBy(creator);
    storage.updateStorageUnit(unit);
    units.put(id, unit);
    return unit;
  }
}
