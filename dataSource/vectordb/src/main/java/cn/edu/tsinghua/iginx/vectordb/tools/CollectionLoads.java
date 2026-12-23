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
package cn.edu.tsinghua.iginx.vectordb.tools;

import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import java.util.*;
import java.util.concurrent.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One coordinator per storage connection. Only in-progress work is shared, never a stale "loaded"
 * flag.
 */
public final class CollectionLoads implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(CollectionLoads.class);
  private static final long TIMEOUT_MS = 60000;
  private static final long RECENT = TimeUnit.MINUTES.toNanos(2);
  private static final int HOT_LIMIT = 16;
  private static final int WARM_LIMIT = 32;

  interface Loader extends AutoCloseable {
    default long id(String database, String collection, long deadline) throws Exception {
      return 0;
    }

    @Override
    default void close() {}

    void load(String database, String collection, long deadline) throws Exception;
  }

  public static final class Target {
    final String database;
    final String collection;
    final long id;

    Target(String db, String name, long id) {
      database = db;
      collection = name;
      this.id = id;
    }

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof Target)) return false;
      Target that = (Target) other;
      return id == that.id && database.equals(that.database) && collection.equals(that.collection);
    }

    @Override
    public int hashCode() {
      return Objects.hash(database, collection, id);
    }

    @Override
    public String toString() {
      return database + "." + collection + "#" + id;
    }
  }

  private static final class Flight {
    final CompletableFuture<Void> done = new CompletableFuture<>();
    final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MS);
    Future<?> task;
  }

  private final Loader loader;
  private final ScheduledThreadPoolExecutor workers;
  // Pending lookups have no collection id yet. They must not delay the writer.
  private final Map<Target, Flight> preparing = new HashMap<>();
  private final Map<Target, Flight> pending = new HashMap<>();
  private final LinkedHashMap<Target, Long> recent = new LinkedHashMap<>();
  private final LinkedHashMap<Target, Long> hot = new LinkedHashMap<>();
  private boolean closed;
  private boolean maintenance;

  public CollectionLoads(StorageEngineMeta meta) {
    this(new MilvusLoadClient(meta));
  }

  CollectionLoads(Loader loader) {
    this.loader = loader;
    workers =
        new ScheduledThreadPoolExecutor(
            4,
            r -> {
              Thread t = new Thread(r, "milvus-load");
              t.setDaemon(true);
              return t;
            });
    workers.setRemoveOnCancelPolicy(true);
  }

  public static long deadline() {
    return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MS);
  }

  public Target pin(String db, String collection, long deadline) throws Exception {
    return new Target(db, collection, loader.id(db, collection, deadline));
  }

  public void verify(Target target) throws Exception {
    if (target.id != loader.id(target.database, target.collection, deadline())) {
      throw new IllegalStateException("Milvus collection was replaced during query: " + target);
    }
  }

  void await(String db, String name) throws Exception {
    long deadline = deadline();
    await(pin(db, name, deadline), deadline);
  }

  public void await(Target key, long deadline)
      throws InterruptedException, ExecutionException, TimeoutException {
    if (deadline - System.nanoTime() <= 0)
      throw new TimeoutException("Waiting for Milvus collection " + key);
    Flight flight = start(key, false);
    try {
      flight.done.get(
          Math.max(0, Math.min(flight.deadline, deadline) - System.nanoTime()),
          TimeUnit.NANOSECONDS);
    } catch (TimeoutException ex) {
      throw new TimeoutException("Waiting for Milvus collection " + key);
    }
    // Cancelling a waiter never interrupts work shared with another query.
    recordUse(key, System.nanoTime());
  }

  private synchronized void recordUse(Target key, long now) {
    if (closed) return;
    Long previous = recent.remove(key);
    recent.put(key, now);
    if (recent.size() > HOT_LIMIT * 4) recent.remove(recent.keySet().iterator().next());
    if (previous == null || now - previous > RECENT) return;
    hot.remove(key);
    hot.put(key, now);
    if (hot.size() > HOT_LIMIT) hot.remove(hot.keySet().iterator().next());
    if (!maintenance) {
      maintenance = true;
      workers.scheduleWithFixedDelay(this::warmHot, 30, 30, TimeUnit.SECONDS);
    }
  }

  synchronized int waiters(String database, String collection) {
    Flight flight = pending.get(new Target(database, collection, 0));
    return flight == null ? 0 : flight.done.getNumberOfDependents();
  }

  synchronized void warmHot() {
    if (closed) return;
    long now = System.nanoTime();
    hot.entrySet().removeIf(entry -> now - entry.getValue() > RECENT);
    for (Target key : hot.keySet()) start(key, true);
  }

  public synchronized void preload(String db, String collection) {
    Target name = new Target(db, collection, 0);
    if (closed || preparing.containsKey(name) || pending.size() + preparing.size() >= WARM_LIMIT)
      return;
    Flight lookup = new Flight();
    preparing.put(name, lookup);
    lookup.task =
        workers.submit(
            () -> {
              try {
                Target target = pin(db, collection, lookup.deadline);
                synchronized (CollectionLoads.this) {
                  if (!closed
                      && preparing.get(name) == lookup
                      && !Thread.currentThread().isInterrupted()) start(target, true);
                }
              } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
              } catch (Exception ex) {
                LOG.warn("Cannot prefetch Milvus collection {}.{}", db, collection, ex);
              } finally {
                synchronized (CollectionLoads.this) {
                  preparing.remove(name, lookup);
                }
              }
            });
  }

  private synchronized Flight start(Target key, boolean speculative) {
    if (closed) throw new IllegalStateException("Milvus storage closed");
    Flight current = pending.get(key);
    if (current != null && !current.done.isDone()) return current;
    if (speculative && pending.size() >= WARM_LIMIT) return null;
    Flight flight = new Flight();
    pending.put(key, flight);
    flight.task =
        workers.submit(
            () -> {
              try {
                if (speculative
                    && loader.id(key.database, key.collection, flight.deadline) != key.id) {
                  throw new IllegalStateException("Obsolete Milvus collection: " + key);
                }
                loader.load(key.database, key.collection, flight.deadline);
                flight.done.complete(null);
              } catch (Throwable ex) {
                if (ex instanceof InterruptedException) Thread.currentThread().interrupt();
                flight.done.completeExceptionally(ex);
                if (!flight.done.isCancelled()) LOG.warn("Milvus load failed for {}", key, ex);
                if (ex instanceof Error) throw (Error) ex;
              } finally {
                synchronized (CollectionLoads.this) {
                  pending.remove(key, flight);
                }
              }
            });
    return flight;
  }

  public synchronized void invalidate(String db, String collection) {
    java.util.function.Predicate<Target> match =
        k -> k.database.equals(db) && (collection == null || k.collection.equals(collection));
    recent.keySet().removeIf(match);
    hot.keySet().removeIf(match);
    preparing
        .entrySet()
        .removeIf(
            entry -> {
              if (!match.test(entry.getKey())) return false;
              entry.getValue().task.cancel(true);
              return true;
            });
    pending
        .entrySet()
        .removeIf(
            entry -> {
              if (!match.test(entry.getKey())) return false;
              cancel(entry.getValue());
              return true;
            });
  }

  private static void cancel(Flight f) {
    f.done.cancel(false);
    f.task.cancel(true);
  }

  @Override
  public synchronized void close() {
    if (closed) return;
    closed = true;
    preparing.values().forEach(f -> f.task.cancel(true));
    preparing.clear();
    pending.values().forEach(CollectionLoads::cancel);
    pending.clear();
    recent.clear();
    hot.clear();
    workers.shutdownNow();
    loader.close();
  }
}
