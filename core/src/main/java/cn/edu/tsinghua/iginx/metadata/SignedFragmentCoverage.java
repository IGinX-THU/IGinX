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
import cn.edu.tsinghua.iginx.metadata.exception.MetaStorageException;
import cn.edu.tsinghua.iginx.metadata.storage.IMetaStorage;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Extends the fragments of a cluster without negative keys, whose first fragments start at 0. */
final class SignedFragmentCoverage {
  private SignedFragmentCoverage() {}

  /** Update the metadata, which must be locked and complete, and the snapshot of it. */
  static void complete(IMetaStorage storage, Map<ColumnsInterval, List<FragmentMeta>> fragments)
      throws MetaStorageException {
    List<FragmentMeta> negative = new ArrayList<>();
    List<FragmentMeta> first = new ArrayList<>();
    for (List<FragmentMeta> group : fragments.values()) {
      for (FragmentMeta fragment : group) {
        KeyInterval keys = fragment.getKeyInterval();
        if (fragment.isDummyFragment() || keys.getStartKey() >= keys.getEndKey()) {
          continue;
        }
        if (keys.getStartKey() < 0) {
          negative.add(fragment);
        } else if (keys.getStartKey() == 0) {
          first.add(fragment);
        }
      }
    }
    for (FragmentMeta fragment : first) {
      ColumnsInterval columns = fragment.getColumnsInterval();
      FragmentMeta extended =
          fragment.withKeyInterval(
              new KeyInterval(KEY_MIN_VAL, fragment.getKeyInterval().getEndKey()));
      // an extension that stopped halfway leaves both fragments
      boolean added =
          negative.stream()
              .anyMatch(
                  other ->
                      other.equals(extended)
                          && Objects.equals(
                              other.getMasterStorageUnitId(), extended.getMasterStorageUnitId()));
      if (!added
          && negative.stream().anyMatch(other -> overlaps(columns, other.getColumnsInterval()))) {
        continue; // other fragments have the negative keys
      }
      List<FragmentMeta> group = new ArrayList<>(fragments.get(columns));
      if (!added) {
        storage.addFragment(extended);
        group.add(extended);
      }
      storage.removeFragment(fragment);
      group.removeIf(other -> other == fragment);
      fragments.put(columns, group);
    }
  }

  private static boolean overlaps(ColumnsInterval a, ColumnsInterval b) {
    return !a.isCompletelyBefore(b.getStartColumn()) && !b.isCompletelyBefore(a.getStartColumn());
  }
}
