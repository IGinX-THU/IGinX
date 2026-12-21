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

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.metadata.cache.DefaultMetaCache;
import cn.edu.tsinghua.iginx.metadata.cache.IMetaCache;
import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.metadata.hook.StorageUnitHook;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import java.lang.reflect.Constructor;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.Before;
import org.junit.Test;

/**
 * Node 0 applies what node 1 wrote while resharding, in the order the meta storage delivers it: new
 * storage units, the end of the latest fragments, then the new fragments.
 */
public class RemoteMetaChangesTest {

  private static final long LOCAL = 0;

  private static final long RESHARDING_NODE = 1;

  private static final long CUT = 100;

  private IMetaCache cache;

  private final List<String> unitHookCalls = new ArrayList<>();

  private final Map<String, StorageUnitMeta> storedUnits = new HashMap<>();

  private RemoteMetaChanges changes;

  private FragmentMeta initialFragment;

  @Before
  public void setUp() throws Exception {
    Constructor<DefaultMetaCache> constructor = DefaultMetaCache.class.getDeclaredConstructor();
    constructor.setAccessible(true);
    cache = constructor.newInstance();
    for (long engine = 0; engine < 2; engine++) {
      cache.addStorageEngine(
          new StorageEngineMeta(
              engine,
              "127.0.0.1",
              6668 + (int) engine,
              new HashMap<>(),
              StorageEngineType.filesystem,
              LOCAL));
    }
    // What every node has after the first write: an initial unit and an initial fragment.
    StorageUnitMeta initialUnit = new StorageUnitMeta("unit0000000000", 0);
    initialUnit.setCreatedBy(LOCAL);
    cache.addStorageUnit(initialUnit);
    cache.getStorageEngine(0).addStorageUnit(initialUnit);
    initialFragment = new FragmentMeta(null, null, 0, Long.MAX_VALUE);
    initialFragment.setMasterStorageUnit(initialUnit);
    initialFragment.setCreatedBy(LOCAL);
    cache.addFragment(initialFragment);

    StorageUnitHook hook =
        (before, after) ->
            unitHookCalls.add((before == null ? "new " : "changed ") + after.getId());
    changes =
        new RemoteMetaChanges(
            cache,
            () -> LOCAL,
            Collections.singletonList(hook),
            () -> {
              Map<String, StorageUnitMeta> copy = new HashMap<>();
              for (StorageUnitMeta unit : storedUnits.values()) {
                copy.put(unit.getId(), copy(unit));
              }
              for (StorageUnitMeta unit : copy.values()) {
                if (!unit.isMaster()) {
                  copy.get(unit.getMasterId()).addReplica(unit);
                }
              }
              return copy;
            });
  }

  private static StorageUnitMeta copy(StorageUnitMeta unit) {
    StorageUnitMeta copy = unit.renameStorageUnitMeta(unit.getId(), unit.getMasterId());
    copy.setCreatedBy(unit.getCreatedBy());
    return copy;
  }

  /** A storage unit as DefaultMetaManager.createFragmentsAndStorageUnits writes it. */
  private StorageUnitMeta reshardUnit(String id, String masterId, long engine) {
    // Policies build the units with the default flags (NaivePolicy, HistoricalPolicy, ...).
    StorageUnitMeta template =
        new StorageUnitMeta("fake" + id, engine, "fake" + masterId, id.equals(masterId));
    template.setCreatedBy(RESHARDING_NODE);
    StorageUnitMeta unit =
        RemoteMetaChanges.createdByResharding(template.renameStorageUnitMeta(id, masterId));
    storedUnits.put(id, copy(unit));
    return copy(unit); // as another node reads it back from the meta storage
  }

  private FragmentMeta endedInitialFragment() {
    FragmentMeta ended = initialFragment.endFragmentMeta(CUT);
    ended.setUpdatedBy(RESHARDING_NODE);
    return ended;
  }

  private static FragmentMeta newFragment(String masterId) {
    FragmentMeta fragment = new FragmentMeta(null, null, CUT, Long.MAX_VALUE);
    fragment.setMasterStorageUnitId(masterId);
    fragment.setCreatedBy(RESHARDING_NODE);
    fragment.setInitialFragment(false);
    return fragment;
  }

  private List<FragmentMeta> fragmentsAt(long key) {
    Map<ColumnsInterval, List<FragmentMeta>> map =
        cache.getFragmentMapByColumnsIntervalAndKeyInterval(
            new ColumnsInterval("a", "b"), new KeyInterval(key, key));
    List<FragmentMeta> fragments = new ArrayList<>();
    map.values().forEach(fragments::addAll);
    return fragments;
  }

  @Test
  public void reshardOfAnotherNodeIsApplied() {
    StorageUnitMeta master = reshardUnit("unit0000000001", "unit0000000001", 1);
    StorageUnitMeta replica = reshardUnit("unit0000000002", "unit0000000001", 0);
    changes.onStorageUnit(master.getId(), master);
    changes.onStorageUnit(replica.getId(), replica);
    changes.onFragment(false, endedInitialFragment());
    changes.onFragment(true, newFragment("unit0000000001"));

    assertEquals(
        java.util.Arrays.asList("new unit0000000001", "new unit0000000002"), unitHookCalls);
    assertNotNull(cache.getStorageUnit("unit0000000001"));
    assertEquals(1, cache.getStorageUnit("unit0000000001").getReplicas().size());

    List<FragmentMeta> before = fragmentsAt(CUT - 1);
    assertEquals(1, before.size());
    assertEquals(new KeyInterval(0, CUT), before.get(0).getKeyInterval());
    assertEquals("unit0000000000", before.get(0).getMasterStorageUnitId());

    List<FragmentMeta> after = fragmentsAt(CUT + 1);
    assertEquals(1, after.size());
    assertEquals(new KeyInterval(CUT, Long.MAX_VALUE), after.get(0).getKeyInterval());
    assertSame(cache.getStorageUnit("unit0000000001"), after.get(0).getMasterStorageUnit());
  }

  @Test
  public void fragmentArrivingBeforeItsStorageUnitsLoadsThem() {
    StorageUnitMeta master = reshardUnit("unit0000000001", "unit0000000001", 1);
    StorageUnitMeta replica = reshardUnit("unit0000000002", "unit0000000001", 0);
    // Storage units and fragments are watched separately and may arrive in any order.
    changes.onFragment(false, endedInitialFragment());
    changes.onFragment(true, newFragment("unit0000000001"));

    List<FragmentMeta> after = fragmentsAt(CUT + 1);
    assertEquals(1, after.size());
    assertNotNull(after.get(0).getMasterStorageUnit());
    assertEquals("unit0000000001", after.get(0).getMasterStorageUnit().getId());
    assertEquals(1, cache.getStorageUnit("unit0000000001").getReplicas().size());
    assertEquals(
        java.util.Arrays.asList("new unit0000000001", "new unit0000000002"), unitHookCalls);

    // The storage unit events still arrive later and change nothing.
    changes.onStorageUnit(master.getId(), master);
    changes.onStorageUnit(replica.getId(), replica);
    assertEquals(1, cache.getStorageUnit("unit0000000001").getReplicas().size());
    assertEquals(1, fragmentsAt(CUT + 1).size());
  }

  @Test
  public void fragmentOfUnknownStorageUnitIsSkippedWithoutError() {
    changes.onFragment(true, newFragment("unit0000000009"));
    assertEquals(1, fragmentsAt(CUT + 1).size());
    assertSame(initialFragment, fragmentsAt(CUT + 1).get(0));
  }
}
