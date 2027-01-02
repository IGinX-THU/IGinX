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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.metadata.cache.DefaultMetaCache;
import cn.edu.tsinghua.iginx.metadata.cache.IMetaCache;
import cn.edu.tsinghua.iginx.metadata.entity.IginxMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.metadata.exception.MetaStorageException;
import cn.edu.tsinghua.iginx.metadata.storage.IMetaStorage;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import java.lang.reflect.Constructor;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What a node knows of its peers, and the cluster of it, stays true after startup. */
public class IginxMembershipTest {

  private static final long SELF = 1;

  private IMetaCache cache;

  /** The peers that answer a probe. */
  private final Set<Long> alive = ConcurrentHashMap.newKeySet();

  private final List<Long> probed = new CopyOnWriteArrayList<>();

  /** Every write of the record of the reachable peers. */
  private final List<Set<Long>> published = new CopyOnWriteArrayList<>();

  private final List<IginxMeta> registeredAgain = new CopyOnWriteArrayList<>();

  private final List<List<Long>> storageConnections = new CopyOnWriteArrayList<>();

  /** The peers that take the question and do not answer until thawed. */
  private final Set<Long> frozen = ConcurrentHashMap.newKeySet();

  private final java.util.concurrent.CountDownLatch thaw =
      new java.util.concurrent.CountDownLatch(1);

  private volatile boolean recordLost;

  private volatile boolean storageDown;

  private IginxMembership membership;

  @BeforeEach
  public void setUp() throws Exception {
    Constructor<DefaultMetaCache> constructor = DefaultMetaCache.class.getDeclaredConstructor();
    constructor.setAccessible(true);
    cache = constructor.newInstance();
    cache.addIginx(member(SELF));
    IMetaStorage storage =
        (IMetaStorage)
            Proxy.newProxyInstance(
                IMetaStorage.class.getClassLoader(),
                new Class<?>[] {IMetaStorage.class},
                (proxy, method, args) -> {
                  if (storageDown) throw new MetaStorageException("metadata service unreachable");
                  switch (method.getName()) {
                    case "updateAchievableIginx":
                      assertEquals(SELF, ((IginxMeta) args[0]).getId());
                      published.add(new HashSet<>((Set<Long>) args[1]));
                      return null;
                    case "ensureIginxRegistered":
                      if (!recordLost) return false;
                      recordLost = false;
                      registeredAgain.add((IginxMeta) args[0]);
                      return true;
                    default:
                      throw new UnsupportedOperationException(method.getName());
                  }
                });
    membership =
        new IginxMembership(
            cache,
            storage,
            () -> SELF,
            peer -> {
              probed.add(peer.getId());
              if (frozen.contains(peer.getId())) {
                try {
                  thaw.await(); // a peer that accepts the connection and never answers
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
              }
              return alive.contains(peer.getId());
            },
            engines -> {
              List<Long> ids = new ArrayList<>();
              for (StorageEngineMeta engine : engines) ids.add(engine.getId());
              Collections.sort(ids);
              storageConnections.add(ids);
            },
            2,
            300);
  }

  private static IginxMeta member(long id) {
    return new IginxMeta(id, "127.0.0.1", 6888 + (int) id, new HashMap<>());
  }

  private static Set<Long> ids(Long... ids) {
    return new HashSet<>(Arrays.asList(ids));
  }

  private Set<Long> reachable() {
    return cache.getIginxConnectivity().get(SELF);
  }

  /** The case of the report: the peer was down at the only probe, then came up. */
  @Test
  public void peerThatDidNotAnswerTheFirstProbeIsFoundLater() {
    cache.addIginx(member(2));
    cache.addIginx(member(3));
    alive.add(3L);
    membership.probe();
    assertEquals(ids(3L), reachable());

    alive.add(2L);
    membership.probe();
    assertEquals(ids(2L, 3L), reachable());
    assertEquals(Arrays.asList(ids(3L), ids(2L, 3L)), published);
  }

  @Test
  public void peerThatStopsAnsweringIsNoLongerReportedReachable() {
    cache.addIginx(member(2));
    alive.add(2L);
    membership.probe();
    assertEquals(ids(2L), reachable());

    alive.clear();
    membership.probe();
    assertEquals(ids(), reachable());
  }

  @Test
  public void unchangedAnswerIsNotWrittenAgain() {
    cache.addIginx(member(2));
    alive.add(2L);
    for (int round = 0; round < 5; round++) membership.probe();
    assertEquals(Collections.singletonList(ids(2L)), published);
    assertEquals(5, probed.size());
  }

  @Test
  public void nodeNeverProbesItself() {
    membership.probe();
    assertTrue(probed.isEmpty());
    assertEquals(ids(), reachable());
  }

  @Test
  public void departedPeerLeavesTheMemberList() {
    cache.addIginx(member(2));
    membership.onChange(2, null);
    assertNull(cache.getIginx(2));
  }

  /** Session expiry removes the record of this very node; the node itself is still there. */
  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void nodeStaysInItsOwnMemberListAndRegistersAgain() throws Exception {
    cache.addIginx(member(2));
    alive.add(2L);
    membership.start();
    recordLost = true;
    membership.onChange(SELF, null);
    assertNotNull(cache.getIginx(SELF));
    await(() -> !registeredAgain.isEmpty() && !published.isEmpty());
    assertEquals(SELF, registeredAgain.get(0).getId());
    // the record of the reachable peers went with the session: it is written even if unchanged
    assertEquals(ids(2L), published.get(published.size() - 1));
  }

  @Test
  public void everythingBoundToTheSessionIsPutBack() {
    cache.addIginx(member(2));
    alive.add(2L);
    membership.probe();
    published.clear();
    for (long engine : new long[] {10, 11}) {
      cache.addStorageEngine(
          new StorageEngineMeta(
              engine, "127.0.0.1", 6000, new HashMap<>(), StorageEngineType.filesystem, SELF));
    }
    Map<Long, Set<Long>> connections = new HashMap<>();
    connections.put(SELF, ids(10L, 11L));
    connections.put(2L, ids(10L));
    cache.updateStorageConnections(connections);

    recordLost = true;
    membership.recover();
    assertEquals(1, registeredAgain.size());
    assertEquals(Collections.singletonList(Arrays.asList(10L, 11L)), storageConnections);
    assertEquals(Collections.singletonList(ids(2L)), published);
  }

  /** A connection that came back with the same session has nothing to put back but is cheap. */
  @Test
  public void recoveryIsIdempotent() {
    membership.recover();
    membership.recover();
    assertTrue(registeredAgain.isEmpty());
  }

  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void recoveryIsRetriedUntilTheMetadataServiceAnswers() throws Exception {
    membership.start();
    recordLost = true;
    storageDown = true;
    membership.sessionRestored();
    Thread.sleep(500);
    assertTrue(registeredAgain.isEmpty());
    storageDown = false;
    await(() -> !registeredAgain.isEmpty());
  }

  @Test
  public void failingRoundDoesNotThrow() {
    cache.addIginx(member(2));
    alive.add(2L);
    storageDown = true;
    membership.probe(); // must not propagate: the next round has to run
    storageDown = false;
    membership.probe();
    assertEquals(ids(2L), reachable());
  }

  /** A peer that hangs must not hold up the others, nor registering again. */
  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void peerThatNeverAnswersDoesNotHoldTheRestUp() throws Exception {
    cache.addIginx(member(2));
    cache.addIginx(member(3));
    alive.add(2L);
    alive.add(3L);
    frozen.add(2L);
    long start = System.nanoTime();
    membership.probe();
    membership.probe();
    assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 5000);
    assertEquals(ids(3L), reachable()); // the frozen one is not reachable, the other one is
    // the frozen peer was asked once: the second round waited for the same question
    assertEquals(1, probed.stream().filter(id -> id == 2L).count());

    recordLost = true;
    membership.recover(); // returns although peer 2 still hangs
    assertEquals(1, registeredAgain.size());

    thaw.countDown();
    frozen.clear();
    await(
        () -> {
          membership.probe();
          return ids(2L, 3L).equals(reachable());
        });
  }

  private static void await(java.util.function.BooleanSupplier condition) throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < end, "timed out");
      Thread.sleep(20);
    }
  }
}
