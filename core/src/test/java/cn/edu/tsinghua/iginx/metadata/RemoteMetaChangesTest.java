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

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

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
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Node 0 applies what node 1 wrote while resharding: new storage units, the end of the latest
 * fragments, then the new fragments. The three kinds are watched separately, so they may arrive in
 * any order, twice, or merged into one change.
 */
public class RemoteMetaChangesTest {

  private static final long LOCAL = 0;

  private static final long RESHARDING_NODE = 1;

  private static final long CUT = 100;

  private IMetaCache cache;

  private final List<String> unitHookCalls = new ArrayList<>();

  private RemoteMetaChanges changes;

  private FragmentMeta initialFragment;

  @BeforeEach
  public void setUp() throws Exception {
    Constructor<DefaultMetaCache> constructor = DefaultMetaCache.class.getDeclaredConstructor();
    constructor.setAccessible(true);
    cache = constructor.newInstance();
    unitHookCalls.clear();
    for (long engine = 0; engine < 2; engine++) {
      addEngine(engine);
    }
    // What every node has after the first write: an initial unit and an initial fragment.
    StorageUnitMeta initialUnit = new StorageUnitMeta("unit0000000000", 0, "unit0000000000", true);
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
    changes = new RemoteMetaChanges(cache, () -> LOCAL, Collections.singletonList(hook));
  }

  private void addEngine(long engine) {
    cache.addStorageEngine(
        new StorageEngineMeta(
            engine,
            "127.0.0.1",
            6668 + (int) engine,
            new HashMap<>(),
            StorageEngineType.filesystem,
            LOCAL));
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
    return copy( // as another node reads it back from the meta storage
        RemoteMetaChanges.createdByResharding(template.renameStorageUnitMeta(id, masterId)));
  }

  private FragmentMeta endedInitialFragment() {
    FragmentMeta ended = initialFragment.endFragmentMeta(CUT);
    ended.setUpdatedBy(RESHARDING_NODE);
    return ended;
  }

  private static FragmentMeta newFragment(String masterId) {
    return newFragment(masterId, CUT, Long.MAX_VALUE);
  }

  private static FragmentMeta newFragment(String masterId, long start, long end) {
    FragmentMeta fragment = new FragmentMeta(null, null, start, end);
    fragment.setMasterStorageUnitId(masterId);
    fragment.setCreatedBy(RESHARDING_NODE);
    fragment.setInitialFragment(false);
    return fragment;
  }

  private void deliver(StorageUnitMeta unit) {
    changes.onStorageUnit(unit.getId(), unit);
  }

  private List<FragmentMeta> fragmentsAt(long key) {
    Map<ColumnsInterval, List<FragmentMeta>> map =
        cache.getFragmentMapByColumnsIntervalAndKeyInterval(
            new ColumnsInterval("a", "b"), new KeyInterval(key, key));
    List<FragmentMeta> fragments = new ArrayList<>();
    map.values().forEach(fragments::addAll);
    return fragments;
  }

  /** The key intervals of the fragments that hold a key; a consistent node has exactly one. */
  private List<KeyInterval> intervalsAt(long key) {
    return fragmentsAt(key).stream().map(FragmentMeta::getKeyInterval).collect(Collectors.toList());
  }

  private static List<KeyInterval> interval(long start, long end) {
    return Collections.singletonList(new KeyInterval(start, end));
  }

  /** The units each storage engine lists, sorted: a unit applied twice would be listed twice. */
  private List<String> unitsOfEngines() {
    List<String> ids = new ArrayList<>();
    for (long engine = 0; engine < 2; engine++) {
      cache.getStorageEngine(engine).getStorageUnitList().forEach(unit -> ids.add(unit.getId()));
    }
    Collections.sort(ids);
    return ids;
  }

  private void assertResharded() {
    assertEquals(interval(0, CUT), intervalsAt(CUT - 1));
    assertEquals(interval(CUT, Long.MAX_VALUE), intervalsAt(CUT + 1));
    StorageUnitMeta master = fragmentsAt(CUT + 1).get(0).getMasterStorageUnit();
    assertEquals("unit0000000001", master.getId());
    assertEquals(1, master.getReplicas().size());
    assertEquals("unit0000000002", master.getReplicas().get(0).getId());
    assertEquals(1, cache.getStorageUnit("unit0000000001").getReplicas().size());
    assertEquals(
        Arrays.asList("unit0000000000", "unit0000000001", "unit0000000002"), unitsOfEngines());
  }

  @Test
  public void reshardOfAnotherNodeIsApplied() {
    deliver(reshardUnit("unit0000000001", "unit0000000001", 1));
    deliver(reshardUnit("unit0000000002", "unit0000000001", 0));
    changes.onFragment(false, endedInitialFragment());
    changes.onFragment(true, newFragment("unit0000000001"));

    assertResharded();
    assertEquals(Arrays.asList("new unit0000000001", "new unit0000000002"), unitHookCalls);
    assertEquals(
        "unit0000000000", fragmentsAt(CUT - 1).get(0).getMasterStorageUnitId()); // data stays
  }

  @Test
  public void fragmentArrivingBeforeItsStorageUnitWaitsForIt() {
    changes.onFragment(false, endedInitialFragment());
    changes.onFragment(true, newFragment("unit0000000001"));
    assertEquals(Collections.emptyList(), intervalsAt(CUT + 1));

    deliver(reshardUnit("unit0000000001", "unit0000000001", 1));
    deliver(reshardUnit("unit0000000002", "unit0000000001", 0));
    assertResharded();
    assertEquals(Arrays.asList("new unit0000000001", "new unit0000000002"), unitHookCalls);
  }

  /** E.g. the end failed to apply and is retried: it must not overwrite the later fragment. */
  @Test
  public void endArrivingAfterTheNextFragmentIsApplied() {
    deliver(reshardUnit("unit0000000001", "unit0000000001", 1));
    deliver(reshardUnit("unit0000000002", "unit0000000001", 0));
    changes.onFragment(true, newFragment("unit0000000001"));
    changes.onFragment(false, endedInitialFragment());
    assertResharded();
  }

  @Test
  public void fragmentEndedWhileItWaitsIsAppliedEnded() {
    changes.onFragment(false, endedInitialFragment());
    changes.onFragment(true, newFragment("unit0000000001"));
    FragmentMeta ended = newFragment("unit0000000001", CUT, 2 * CUT);
    ended.setUpdatedBy(RESHARDING_NODE);
    changes.onFragment(false, ended);
    // The next fragment does not have to wait, so it is in the cache first.
    deliver(reshardUnit("unit0000000003", "unit0000000003", 1));
    changes.onFragment(true, newFragment("unit0000000003", 2 * CUT, Long.MAX_VALUE));

    deliver(reshardUnit("unit0000000001", "unit0000000001", 1));
    assertEquals(interval(0, CUT), intervalsAt(CUT - 1));
    assertEquals(interval(CUT, 2 * CUT), intervalsAt(CUT + 1));
    assertEquals(interval(2 * CUT, Long.MAX_VALUE), intervalsAt(2 * CUT + 1));
  }

  @Test
  public void unitsWaitForTheirStorageEngineAndTheirMaster() {
    // The engine watch may lag behind, e.g. while it connects to another new engine.
    deliver(reshardUnit("unit0000000004", "unit0000000003", 0));
    deliver(reshardUnit("unit0000000003", "unit0000000003", 7));
    changes.onFragment(false, endedInitialFragment());
    changes.onFragment(true, newFragment("unit0000000003"));
    assertEquals(Collections.emptyList(), unitHookCalls);
    assertNull(cache.getStorageUnit("unit0000000003"));

    addEngine(7);
    changes.onStorageEngineAdded();
    assertEquals(Arrays.asList("new unit0000000003", "new unit0000000004"), unitHookCalls);
    assertEquals(1, cache.getStorageUnit("unit0000000003").getReplicas().size());
    assertEquals(interval(CUT, Long.MAX_VALUE), intervalsAt(CUT + 1));
  }

  /** Nodes of older versions mark the units they create while resharding as initial, too. */
  @Test
  public void unitsOfANodeOfAnOlderVersionAreApplied() {
    changes.onFragment(false, endedInitialFragment());
    changes.onFragment(true, newFragment("unit0000000001"));
    StorageUnitMeta master = reshardUnit("unit0000000001", "unit0000000001", 1);
    StorageUnitMeta replica = reshardUnit("unit0000000002", "unit0000000001", 0);
    master.setInitialStorageUnit(true);
    replica.setInitialStorageUnit(true);
    deliver(master);
    deliver(replica);
    assertResharded();
  }

  @Test
  public void knownInitialUnitIsNotUpdatedByEvents() {
    StorageUnitMeta known = cache.getStorageUnit("unit0000000000");
    StorageUnitMeta changed = new StorageUnitMeta("unit0000000000", 1, "unit0000000000", true);
    changed.setCreatedBy(RESHARDING_NODE);
    deliver(changed);
    assertSame(known, cache.getStorageUnit("unit0000000000"));
    assertEquals(Collections.emptyList(), unitHookCalls);
  }

  /** The cache loads the units, then the fragments; what it loads includes the reported units. */
  @Test
  public void unitsReportedDuringTheInitializationAreLeftToIt() {
    cache.deleteFragmentByColumnsInterval(initialFragment.getColumnsInterval(), initialFragment);
    assertFalse(cache.hasFragment());
    deliver(reshardUnit("unit0000000001", "unit0000000001", 1));
    assertNull(cache.getStorageUnit("unit0000000001"));
    assertEquals(Collections.emptyList(), unitHookCalls);
  }

  @Test
  public void changesDeliveredTwiceAreAppliedOnce() {
    for (int i = 0; i < 2; i++) {
      deliver(reshardUnit("unit0000000001", "unit0000000001", 1));
      deliver(reshardUnit("unit0000000002", "unit0000000001", 0));
      changes.onFragment(false, endedInitialFragment());
      changes.onFragment(true, newFragment("unit0000000001"));
    }
    assertResharded();
  }

  @Test
  public void initialFragmentIsNotCreatedByEvents() {
    FragmentMeta other = new FragmentMeta("x", "y", 0, Long.MAX_VALUE);
    other.setMasterStorageUnitId("unit0000000000");
    other.setCreatedBy(RESHARDING_NODE);
    changes.onFragment(true, other);
    assertEquals(1, cache.getFragments().size());
  }

  /**
   * A fragment that this node created and another node ended while the watch was down arrives as
   * one creation event. Skipping it as an own creation would leave the fragment open on this node.
   */
  @Test
  public void endOfOwnFragmentMergedIntoItsCreationIsApplied() {
    FragmentMeta own = ownFragment(Long.MAX_VALUE);
    changes.onFragment(false, endedInitialFragment());
    cache.addFragment(own);

    changes.onFragment(true, ownFragment(Long.MAX_VALUE)); // the echo of the own creation
    assertSame(own, fragmentsAt(CUT + 1).get(0));

    FragmentMeta ended = ownFragment(2 * CUT);
    ended.setUpdatedBy(RESHARDING_NODE);
    changes.onFragment(true, ended);
    assertEquals(interval(CUT, 2 * CUT), intervalsAt(CUT + 1));
    assertEquals(Collections.emptyList(), intervalsAt(2 * CUT + 1));

    changes.onFragment(true, ownFragment(Long.MAX_VALUE)); // an older state never reopens it
    assertEquals(interval(CUT, 2 * CUT), intervalsAt(CUT + 1));
  }

  /** The same for an initial fragment, whose creation is otherwise not applied from events. */
  @Test
  public void endOfInitialFragmentMergedIntoItsCreationIsApplied() {
    changes.onFragment(true, endedInitialFragment());
    assertEquals(interval(0, CUT), intervalsAt(CUT - 1));
    assertEquals(Collections.emptyList(), intervalsAt(CUT + 1));
  }

  @Test
  public void ownFragmentRemovedLocallyIsNotRestoredByItsEcho() {
    FragmentMeta own = ownFragment(Long.MAX_VALUE);
    cache.addFragment(own);
    cache.deleteFragmentByColumnsInterval(own.getColumnsInterval(), own);
    changes.onFragment(true, ownFragment(Long.MAX_VALUE));
    assertEquals(interval(0, Long.MAX_VALUE), intervalsAt(CUT + 1));
  }

  private static FragmentMeta ownFragment(long end) {
    FragmentMeta fragment = new FragmentMeta(null, null, CUT, end);
    fragment.setMasterStorageUnitId("unit0000000000");
    fragment.setCreatedBy(LOCAL);
    fragment.setInitialFragment(false);
    return fragment;
  }

  /** The meta storage lists fragments by path ("1000" before "200") or in no order at all. */
  @Test
  public void loadedFragmentsAreOrderedByStartKey() {
    cache.deleteFragmentByColumnsInterval(initialFragment.getColumnsInterval(), initialFragment);
    List<FragmentMeta> loaded = new ArrayList<>();
    for (long[] keys : new long[][] {{0, 200}, {1000, Long.MAX_VALUE}, {200, 1000}}) {
      FragmentMeta fragment = new FragmentMeta(null, null, keys[0], keys[1]);
      fragment.setMasterStorageUnitId("unit0000000000");
      loaded.add(fragment);
    }
    cache.initFragment(
        new HashMap<>(Collections.singletonMap(new ColumnsInterval(null, null), loaded)));

    assertEquals(interval(200, 1000), intervalsAt(500));
    assertEquals(
        new KeyInterval(1000, Long.MAX_VALUE),
        cache.getLatestFragmentMap().get(new ColumnsInterval(null, null)).getKeyInterval());

    FragmentMeta ended = new FragmentMeta(null, null, 1000, 2000);
    ended.setMasterStorageUnitId("unit0000000000");
    ended.setUpdatedBy(RESHARDING_NODE);
    changes.onFragment(false, ended);

    assertEquals(interval(200, 1000), intervalsAt(500));
    assertEquals(interval(1000, 2000), intervalsAt(1500));
    assertEquals(Collections.emptyList(), intervalsAt(2500));
  }

  /** Storage units and fragments are delivered by different threads. */
  @Test
  @Timeout(value = 60, threadMode = SEPARATE_THREAD)
  public void unitsAndFragmentsDeliveredConcurrentlyAreAppliedConsistently() throws Exception {
    ExecutorService threads = Executors.newFixedThreadPool(3);
    try {
      for (int round = 0; round < 3000; round++) {
        setUp();
        CyclicBarrier start = new CyclicBarrier(3);
        List<Future<?>> done = new ArrayList<>();
        for (int listener = 0; listener < 2; listener++) { // e.g. a resync and a live watch
          done.add(
              threads.submit(
                  () -> {
                    start.await();
                    deliver(reshardUnit("unit0000000001", "unit0000000001", 1));
                    deliver(reshardUnit("unit0000000002", "unit0000000001", 0));
                    return null;
                  }));
        }
        done.add(
            threads.submit(
                () -> {
                  start.await();
                  changes.onFragment(false, endedInitialFragment());
                  changes.onFragment(true, newFragment("unit0000000001"));
                  return null;
                }));
        for (Future<?> future : done) {
          future.get();
        }
        assertResharded();
      }
    } finally {
      threads.shutdownNow();
    }
  }
  /** The state of a replica is taken over in place, for the units this node created as well. */
  @Test
  public void stateOfAKnownReplicaIsTakenOver() {
    StorageUnitMeta master = cache.getStorageUnit("unit0000000000");
    StorageUnitMeta replica = new StorageUnitMeta("unit0000000001", 1, "unit0000000000", false);
    replica.setCreatedBy(LOCAL);
    master.addReplica(replica);
    cache.addStorageUnit(replica);
    cache.getStorageEngine(1).addStorageUnit(replica);

    StorageUnitMeta stale = copy(replica);
    stale.setInitialStorageUnit(true);
    stale.setState(cn.edu.tsinghua.iginx.metadata.entity.StorageUnitState.STALE);
    deliver(stale);
    // the same object: the fragment reaches it through its master
    assertSame(replica, cache.getStorageUnit("unit0000000001"));
    assertSame(replica, initialFragment.getMasterStorageUnit().getReplicas().get(0));
    assertEquals(cn.edu.tsinghua.iginx.metadata.entity.StorageUnitState.STALE, replica.state());
    assertEquals(Collections.singletonList("changed unit0000000001"), unitHookCalls);

    deliver(stale); // delivered twice: nothing more happens
    assertEquals(1, unitHookCalls.size());

    StorageUnitMeta repaired = copy(replica);
    repaired.setInitialStorageUnit(true);
    deliver(repaired);
    assertEquals(cn.edu.tsinghua.iginx.metadata.entity.StorageUnitState.SYNCED, replica.state());
    assertEquals(2, unitHookCalls.size());
  }
}
