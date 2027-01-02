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
package cn.edu.tsinghua.iginx.metadata.cache;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MIN_VAL;
import static java.util.Collections.singletonList;
import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import java.util.*;
import org.junit.jupiter.api.Test;

public class SignedFragmentCacheTest {
  @Test
  public void evictionCrossesZeroAndRetainsAllActiveColumns() {
    DefaultMetaCache cache = new DefaultMetaCache(1);
    assertFalse(cache.hasFragment());
    assertEquals(KEY_MIN_VAL.longValue(), cache.getFragmentMinKey());
    FragmentMeta first = new FragmentMeta(null, null, KEY_MIN_VAL, -1);
    FragmentMeta second = new FragmentMeta(null, null, -1, 0);
    cache.addFragment(first);
    cache.addFragment(second);
    assertEquals(-1, cache.getFragmentMinKey());
    FragmentMeta left = new FragmentMeta(null, "b", 0, Long.MAX_VALUE);
    FragmentMeta right = new FragmentMeta("b", null, 0, Long.MAX_VALUE);
    cache.addFragment(left);
    cache.addFragment(right);
    cache.addFragment(first);
    assertEquals(0, cache.getFragmentMinKey());
    assertTrue(cache.hasFragment());
    assertEquals(2, cache.getLatestFragmentMap().size());
    assertEquals(Arrays.asList(left, right), cache.getFragments());
    assertTrue(
        cache.getFragmentListByColumnNameAndKeyInterval("a", new KeyInterval(-1, 0)).isEmpty());
    assertEquals(
        singletonList(left),
        cache.getFragmentListByColumnNameAndKeyInterval("a", new KeyInterval(0, 0)));
  }

  @Test
  public void reloadDoesNotMutateSnapshotOrDuplicateFragments() {
    DefaultMetaCache cache = new DefaultMetaCache(1);
    StorageUnitMeta unit = new StorageUnitMeta("unit", 1, "unit", true);
    cache.addStorageUnit(unit);
    FragmentMeta active = new FragmentMeta(null, null, 0, Long.MAX_VALUE, unit);
    FragmentMeta old = new FragmentMeta(null, null, KEY_MIN_VAL, 0, unit);
    Map<ColumnsInterval, List<FragmentMeta>> snapshot =
        Collections.singletonMap(active.getColumnsInterval(), Arrays.asList(active, old));
    cache.initFragment(snapshot);
    cache.initFragment(snapshot);
    assertEquals(0, cache.getFragmentMinKey());
    assertEquals(singletonList(active), cache.getFragments());
    assertEquals(Arrays.asList(active, old), snapshot.get(active.getColumnsInterval()));
  }
}
