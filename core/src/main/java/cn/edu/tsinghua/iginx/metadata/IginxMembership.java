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
import cn.edu.tsinghua.iginx.metadata.entity.IginxMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.metadata.storage.IMetaStorage;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Keeps two things true after startup: what the cluster knows about this node, and which peers this
 * node reaches.
 *
 * <p>Both used to be written once. The record of a node is bound to its session with the metadata
 * service, so a session that expired took the node out of the cluster until it was restarted. A
 * peer was probed when this node started and when the peer joined; a probe that failed then (the
 * peer registers before it serves) was never repeated.
 *
 * <p>All the work runs on one thread of its own. The triggers only queue it: they arrive on the
 * threads that deliver metadata events, and a probe may wait for a connection to time out.
 */
final class IginxMembership {

  private static final Logger LOGGER = LoggerFactory.getLogger(IginxMembership.class);

  /** A peer that does not answer is asked again at this pace, a few times, then at each round. */
  static final long RETRY_SECONDS = 3;

  /** The pace of the rounds that find what no event announced, such as a peer that froze. */
  static final long ROUND_SECONDS = 30;

  /** How long a peer may take to answer; one that takes longer is not reachable for now. */
  static final long ANSWER_MILLIS = 5000;

  private final IMetaCache cache;
  private final IMetaStorage storage;
  private final LongSupplier localId;
  private final Predicate<IginxMeta> reaches;
  private final Consumer<List<StorageEngineMeta>> publishStorageConnections;
  private final int quickRetries;
  private final long answerMillis;
  private final long retryMillis;
  private final long roundMillis;

  // A peer that hangs keeps the thread that asks it, not the one that does everything else here:
  // registering again after a lost session must not wait behind a frozen peer.
  private final ExecutorService askers =
      Executors.newCachedThreadPool(
          runnable -> {
            Thread thread = new Thread(runnable, "iginx-membership-probe");
            thread.setDaemon(true);
            return thread;
          });
  // The question still open for a peer, so that a peer that hangs holds one thread, not many.
  private final Map<Long, Future<Boolean>> asked = new HashMap<>();

  private final ScheduledExecutorService worker =
      Executors.newSingleThreadScheduledExecutor(
          runnable -> {
            Thread thread = new Thread(runnable, "iginx-membership");
            thread.setDaemon(true);
            return thread;
          });
  private final AtomicBoolean probeQueued = new AtomicBoolean();
  private final AtomicBoolean recoveryQueued = new AtomicBoolean();
  private final AtomicInteger retries = new AtomicInteger();
  private volatile boolean registered;
  // Only the worker reads and writes it: the record of the reachable peers must be written again.
  private boolean republish;

  IginxMembership(
      IMetaCache cache,
      IMetaStorage storage,
      LongSupplier localId,
      Predicate<IginxMeta> reaches,
      Consumer<List<StorageEngineMeta>> publishStorageConnections,
      int quickRetries) {
    this(cache, storage, localId, reaches, publishStorageConnections, quickRetries, ANSWER_MILLIS);
  }

  IginxMembership(
      IMetaCache cache,
      IMetaStorage storage,
      LongSupplier localId,
      Predicate<IginxMeta> reaches,
      Consumer<List<StorageEngineMeta>> publishStorageConnections,
      int quickRetries,
      long answerMillis) {
    this(
        cache,
        storage,
        localId,
        reaches,
        publishStorageConnections,
        quickRetries,
        answerMillis,
        TimeUnit.SECONDS.toMillis(RETRY_SECONDS),
        TimeUnit.SECONDS.toMillis(ROUND_SECONDS));
  }

  IginxMembership(
      IMetaCache cache,
      IMetaStorage storage,
      LongSupplier localId,
      Predicate<IginxMeta> reaches,
      Consumer<List<StorageEngineMeta>> publishStorageConnections,
      int quickRetries,
      long answerMillis,
      long retryMillis,
      long roundMillis) {
    this.answerMillis = answerMillis;
    this.retryMillis = retryMillis;
    this.roundMillis = roundMillis;
    this.cache = cache;
    this.storage = storage;
    this.localId = localId;
    this.reaches = reaches;
    this.publishStorageConnections = publishStorageConnections;
    this.quickRetries = quickRetries;
  }

  /** This node has its id and its record: from now on they are kept. */
  void start() {
    registered = true;
    worker.scheduleWithFixedDelay(this::probe, roundMillis, roundMillis, TimeUnit.MILLISECONDS);
  }

  /** A member joined or changed (iginx given) or left (iginx null). */
  void onChange(long id, IginxMeta iginx) {
    if (iginx == null) {
      if (registered && id == localId.getAsLong()) {
        // Our own record went away, so the session did. This node is still here: it stays in
        // its own member list (the cluster info is read from there) and registers again.
        queueRecovery();
        return;
      }
      cache.removeIginx(id);
    } else {
      cache.addIginx(iginx);
    }
    retries.set(0);
    queueProbe(0);
  }

  /**
   * The first look at the peers, made by the thread that starts this node, before {@link #start()}.
   * A peer that does not answer in time is taken for unreachable and asked again later: the start
   * of a node does not wait for it.
   */
  void probeAtStart() {
    probe();
  }

  /** The connection to the metadata service is back; the session may be a new one. */
  void sessionRestored() {
    if (registered) queueRecovery();
  }

  private void queueProbe(long delayMillis) {
    if (!registered || !probeQueued.compareAndSet(false, true)) return;
    worker.schedule(
        () -> {
          probeQueued.set(false);
          probe();
        },
        delayMillis,
        TimeUnit.MILLISECONDS);
  }

  private void queueRecovery() {
    if (!recoveryQueued.compareAndSet(false, true)) return;
    worker.execute(
        () -> {
          recoveryQueued.set(false);
          recover();
        });
  }

  /** Asks every peer once and records the answer if it differs from the last one. */
  void probe() {
    try {
      long id = localId.getAsLong();
      IginxMeta self = cache.getIginx(id);
      if (self == null) return;
      Set<Long> reachable = new HashSet<>();
      boolean missed = false;
      for (IginxMeta peer : cache.getIginxList()) {
        if (peer.getId() == id) continue;
        if (answersInTime(peer)) reachable.add(peer.getId());
        else missed = true;
      }
      Set<Long> known = cache.getIginxConnectivity().get(id);
      if (republish || !reachable.equals(known)) {
        storage.updateAchievableIginx(self, reachable);
        republish = false;
        cache.getIginxConnectivity().put(id, reachable);
        LOGGER.info("iginx {} reaches {} (was {})", id, reachable, known);
      }
      if (!missed) retries.set(0);
      else if (retries.getAndIncrement() < quickRetries) queueProbe(retryMillis);
    } catch (Exception | Error e) {
      // A round that failed must not end the rounds after it.
      LOGGER.warn("cannot refresh the reachable iginx: ", e);
    }
  }

  private boolean answersInTime(IginxMeta peer) {
    Future<Boolean> answer = asked.get(peer.getId());
    if (answer == null) {
      answer = askers.submit(() -> reaches.test(peer));
      asked.put(peer.getId(), answer);
    }
    try {
      boolean reached = answer.get(answerMillis, TimeUnit.MILLISECONDS);
      asked.remove(peer.getId());
      return reached;
    } catch (TimeoutException stillAsking) {
      return false; // the same question is waited for again at the next round
    } catch (ExecutionException failed) {
      asked.remove(peer.getId());
      return false;
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /** Puts back everything of this node that was bound to a session that is gone. */
  void recover() {
    long id = localId.getAsLong();
    try {
      IginxMeta self = cache.getIginx(id);
      if (self == null) return;
      if (storage.ensureIginxRegistered(self)) {
        LOGGER.warn("iginx {} had lost its record in the cluster and registered again", id);
      }
      Set<Long> connected = cache.getStorageConnections().get(id);
      if (connected != null && !connected.isEmpty()) {
        List<StorageEngineMeta> engines = new ArrayList<>();
        for (long engineId : new ArrayList<>(connected)) {
          StorageEngineMeta engine = cache.getStorageEngine(engineId);
          if (engine != null) engines.add(engine);
        }
        if (!engines.isEmpty()) publishStorageConnections.accept(engines);
      }
      republish = true;
      probe();
    } catch (Exception | Error e) {
      LOGGER.error("iginx {} cannot register again yet: ", id, e);
      worker.schedule(this::queueRecovery, retryMillis, TimeUnit.MILLISECONDS);
    }
  }
}
