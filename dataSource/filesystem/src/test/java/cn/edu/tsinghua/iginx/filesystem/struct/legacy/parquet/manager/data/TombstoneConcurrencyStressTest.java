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
package cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.manager.data;

import static org.junit.Assert.*;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.After;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Scattered deletes on the legacy parquet engine while rows are written, the write buffer is
 * flushed into new on-disk tables (explicitly and by the background checkpoint) and queries run.
 *
 * <p>Every key is written once. Checked invariants:
 *
 * <ul>
 *   <li>a key whose delete returned before a query started is not visible to the query;
 *   <li>a key whose insert returned before a query started and whose delete had not started when
 *       the query finished is visible with all of its fields and their values;
 *   <li>a key being deleted during a query is visible either with all fields or not at all;
 *   <li>no key that was never written is visible;
 *   <li>after the workload and after a reopen (restart), exactly the undeleted keys are visible.
 * </ul>
 *
 * <p>Rows still in the write buffer (memtables) are checked like rows on disk. Before the fix of
 * MemTableQueue#compact, a query could transiently miss them while a seal moved the active memtable
 * into the archives; -Dstress.strictWriteBuffer=false tolerates such transient misses (counted,
 * never for rows on disk, and never for rows missing again on an immediate re-query).
 *
 * <p>Parameters: -Dstress.seed (default 1; "random" for a random one, printed), -Dstress.millis
 * (workload duration per run, default 3000), -Dstress.runs (runs with consecutive seeds, default 3:
 * seeds 1 to 3 cover the three cache sizes), -Dstress.cache (cache capacity in bytes, default:
 * chosen by the seed), -Dstress.deleters (default 2), -Dstress.deleteBuffered (whether deletes may
 * hit rows in the write buffer, default true). With the DEBUG logging of the tests, more than about
 * 10 runs with a small cache in one surefire fork produce more than 2 GB of output, which surefire
 * 2.12.4 buffers and then fails on.
 */
public class TombstoneConcurrencyStressTest {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(TombstoneConcurrencyStressTest.class);

  private static final int FIELDS = 6;
  private static final List<String> PATHS = new ArrayList<>();

  static {
    for (int i = 0; i < FIELDS; i++) {
      PATHS.add("stress.inst.f" + i);
    }
  }

  private static final List<String> PATTERN = Collections.singletonList("stress.inst.*");
  private static final int EXAMPLES_PER_KIND = 3;

  private static final boolean STRICT_WRITE_BUFFER =
      Boolean.parseBoolean(System.getProperty("stress.strictWriteBuffer", "true"));

  private LegacyParquetHarness harness;

  @After
  public void tearDown() throws Exception {
    if (harness != null) {
      harness.close();
      harness = null;
    }
  }

  private static long value(String path, long key) {
    return key * 31 + path.charAt(path.length() - 1);
  }

  /** Life of one key; times are ticks of {@link #clock}, 0 = not yet. */
  private static final class KeyState {
    final long key;
    volatile long insertDone;
    volatile long deleteStart;
    volatile long deleteDone;
    final AtomicBoolean claimed = new AtomicBoolean();

    KeyState(long key) {
      this.key = key;
    }

    @Override
    public String toString() {
      return String.format(
          "key=%d insertDone=%d deleteStart=%d deleteDone=%d",
          key, insertDone, deleteStart, deleteDone);
    }
  }

  private String context = "";
  private final AtomicLong clock = new AtomicLong();
  private final ConcurrentHashMap<Long, KeyState> states = new ConcurrentHashMap<>();
  private final List<KeyState> insertedOrder = Collections.synchronizedList(new ArrayList<>());
  private final Map<String, AtomicInteger> failureCounts = new ConcurrentSkipListMap<>();
  private final List<String> failures = Collections.synchronizedList(new ArrayList<>());
  private final AtomicInteger queries = new AtomicInteger();
  private final AtomicInteger deleteStatements = new AtomicInteger();
  private final AtomicInteger seals = new AtomicInteger();
  private final AtomicInteger tolerated = new AtomicInteger();

  /** Keys whose insert finished before this tick are in on-disk tables. */
  private volatile long sealedBefore;

  /** Whether deletes may hit keys that are still in the write buffer. */
  private boolean deleteBuffered;

  /** Count a failure of a kind and keep the first examples of each kind. */
  private void record(String kind, String detail) {
    int count = failureCounts.computeIfAbsent(kind, k -> new AtomicInteger()).incrementAndGet();
    if (count <= EXAMPLES_PER_KIND) {
      failures.add(kind + ": " + detail);
    }
  }

  @Test
  public void deletesStayConsistentUnderConcurrentQueriesAndFlushes() throws Exception {
    String seedProperty = System.getProperty("stress.seed", "1");
    long seed =
        "random".equals(seedProperty) ? new Random().nextLong() : Long.parseLong(seedProperty);
    int runs = Integer.getInteger("stress.runs", 3);
    for (int run = 0; run < runs; run++) {
      runOnce(seed + run);
    }
  }

  private void runOnce(long seed) throws Exception {
    long millis = Long.getLong("stress.millis", 3000L);
    Random setup = new Random(seed);
    // small caches make tombstones and key indexes of tables get evicted and reloaded
    long[] caches = {256L << 10, 2L << 20, 16L << 20};
    long cache = Long.getLong("stress.cache", caches[setup.nextInt(caches.length)]);
    Duration checkpoint = Duration.ofMillis(50 + setup.nextInt(400));
    context =
        String.format(
            "seed=%d (-Dstress.seed=%d) cache=%d checkpoint=%s deleteBuffered=%s",
            seed, seed, cache, checkpoint, System.getProperty("stress.deleteBuffered", "true"));
    LOGGER.info("stress run: {}", context);
    System.out.println("stress run: " + context);

    clock.set(0);
    states.clear();
    insertedOrder.clear();
    failures.clear();
    failureCounts.clear();
    queries.set(0);
    deleteStatements.set(0);
    seals.set(0);
    tolerated.set(0);
    sealedBefore = 0;
    deleteBuffered = Boolean.parseBoolean(System.getProperty("stress.deleteBuffered", "true"));

    harness = new LegacyParquetHarness(LegacyParquetHarness.newDir("stress"), cache, checkpoint);

    // some generations on disk before the concurrent phase
    for (int g = 0; g < 3; g++) {
      insertBatch(setup, 500 + setup.nextInt(500));
      seal();
    }

    AtomicBoolean stop = new AtomicBoolean();
    ExecutorService pool = Executors.newFixedThreadPool(6);
    List<Future<?>> futures = new ArrayList<>();
    long deadline = System.nanoTime() + millis * 1_000_000L;

    // writer
    Random writerRandom = new Random(seed * 31 + 1);
    futures.add(
        pool.submit(
            () -> {
              while (!stop.get() && System.nanoTime() < deadline) {
                insertBatch(writerRandom, 20 + writerRandom.nextInt(300));
                Thread.sleep(writerRandom.nextInt(20));
              }
              return null;
            }));
    // flusher: archives the write buffer and waits until it is on disk
    Random flusherRandom = new Random(seed * 31 + 2);
    futures.add(
        pool.submit(
            () -> {
              while (!stop.get() && System.nanoTime() < deadline) {
                Thread.sleep(flusherRandom.nextInt(150));
                seal();
                seals.incrementAndGet();
              }
              return null;
            }));
    // deleters
    for (int d = 0; d < Integer.getInteger("stress.deleters", 2); d++) {
      Random deleterRandom = new Random(seed * 31 + 3 + d);
      futures.add(
          pool.submit(
              () -> {
                while (!stop.get() && System.nanoTime() < deadline) {
                  deleteBatch(deleterRandom);
                  Thread.sleep(deleterRandom.nextInt(10));
                }
                return null;
              }));
    }
    // queriers
    for (int q = 0; q < 2; q++) {
      futures.add(
          pool.submit(
              () -> {
                while (!stop.get() && System.nanoTime() < deadline) {
                  checkedQuery();
                }
                return null;
              }));
    }

    pool.shutdown();
    try {
      for (Future<?> future : futures) {
        try {
          future.get(millis + 300_000L, TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
          stop.set(true);
          LOGGER.error("worker failed, {}", context, e.getCause());
          record("worker failed", String.valueOf(e.getCause()));
        } catch (TimeoutException e) {
          stop.set(true);
          record("worker did not finish in time (hang?)", "");
        }
      }
    } finally {
      stop.set(true);
      pool.shutdownNow();
      assertTrue("workers terminated", pool.awaitTermination(1, TimeUnit.MINUTES));
    }

    // quiescent state, before and after a restart
    verifyFinal("after workload");
    harness.seal();
    verifyFinal("after final flush");
    harness.reopen();
    verifyFinal("after reopen");

    long deleted = states.values().stream().filter(s -> s.deleteDone > 0).count();
    String summary =
        String.format(
            "stress done: %s keys=%d deleted=%d deleteStatements=%d queries=%d seals=%d tables=%d"
                + " tombstones=%d files/%d bytes, tolerated transient misses of buffered rows=%d",
            context,
            states.size(),
            deleted,
            deleteStatements.get(),
            queries.get(),
            seals.get(),
            harness.tableFiles().size(),
            harness.tombstoneFiles().size(),
            harness.tombstoneBytes(),
            tolerated.get());
    LOGGER.info(summary);
    System.out.println(summary);
    assertNoFailures(context);
    assertTrue("too few queries ran: " + summary, queries.get() > 0);
    assertTrue("too few deletes ran: " + summary, deleteStatements.get() > 0);

    harness.close();
    harness = null;
  }

  private void seal() throws Exception {
    long mark = clock.incrementAndGet();
    harness.seal();
    sealedBefore = Math.max(sealedBefore, mark);
  }

  private void insertBatch(Random random, int size) throws Exception {
    List<KeyState> batch = new ArrayList<>();
    List<Long> keys = new ArrayList<>();
    while (batch.size() < size) {
      // scattered 62-bit keys like the hash keys of the control plane; sometimes negative ones
      long key = random.nextInt(8) == 0 ? random.nextLong() : random.nextLong() >>> 2;
      KeyState state = new KeyState(key);
      if (states.putIfAbsent(key, state) == null) {
        batch.add(state);
        keys.add(key);
      }
    }
    harness.insert(PATHS, keys, TombstoneConcurrencyStressTest::value);
    long done = clock.incrementAndGet();
    for (KeyState state : batch) {
      state.insertDone = done;
    }
    insertedOrder.addAll(batch);
  }

  private void deleteBatch(Random random) throws Exception {
    int wanted = 1 + random.nextInt(random.nextBoolean() ? 256 : 16);
    List<KeyState> batch = new ArrayList<>();
    synchronized (insertedOrder) {
      int size = insertedOrder.size();
      for (int attempt = 0; attempt < wanted * 4 && batch.size() < wanted && size > 0; attempt++) {
        // prefer recent keys sometimes, so that keys still in the write buffer are deleted too
        int index =
            random.nextInt(4) == 0
                ? size - 1 - random.nextInt(Math.min(size, 200))
                : random.nextInt(size);
        KeyState state = insertedOrder.get(index);
        if (!deleteBuffered && state.insertDone >= sealedBefore) {
          continue;
        }
        if (state.claimed.compareAndSet(false, true)) {
          batch.add(state);
        }
      }
    }
    Set<Long> keys = new TreeSet<>();
    for (KeyState state : batch) {
      keys.add(state.key);
    }
    // keys that were never written must not matter
    for (int i = random.nextInt(4); i > 0; i--) {
      long key = random.nextLong();
      if (!states.containsKey(key)) {
        keys.add(key);
      }
    }
    if (keys.isEmpty()) {
      return;
    }
    long start = clock.incrementAndGet();
    for (KeyState state : batch) {
      state.deleteStart = start;
    }
    harness.deleteKeys(PATTERN, keys);
    long done = clock.incrementAndGet();
    for (KeyState state : batch) {
      state.deleteDone = done;
    }
    deleteStatements.incrementAndGet();
  }

  private void checkedQuery() throws Exception {
    long sealed = sealedBefore;
    long t0 = clock.incrementAndGet();
    SortedMap<Long, Map<String, Object>> rows = harness.query(PATHS);
    long t1 = clock.incrementAndGet();
    queries.incrementAndGet();
    String what = "concurrent query";
    String when = "query [" + t0 + "," + t1 + "] ";

    for (Map.Entry<Long, Map<String, Object>> entry : rows.entrySet()) {
      KeyState state = states.get(entry.getKey());
      if (state == null) {
        record(what + " sees a key never written", when + entry.getKey());
        continue;
      }
      long deleteDone = state.deleteDone;
      if (deleteDone != 0 && deleteDone < t0) {
        record(what + " sees a deleted key", when + state + " " + entry.getValue());
        continue;
      }
      long insertDone = state.insertDone;
      if (insertDone != 0 && insertDone < t0) {
        // also when its delete runs concurrently: a delete hides all fields or none
        checkRow(what, when, state, entry.getValue());
      }
    }
    List<KeyState> missing = new ArrayList<>();
    for (KeyState state : states.values()) {
      long insertDone = state.insertDone;
      long deleteStart = state.deleteStart;
      if (insertDone != 0
          && insertDone < t0
          && (deleteStart == 0 || deleteStart > t1)
          && !rows.containsKey(state.key)) {
        missing.add(state);
      }
    }
    if (!missing.isEmpty()) {
      // tell a transient miss from a lost row
      long t2 = clock.incrementAndGet();
      SortedMap<Long, Map<String, Object>> again = harness.query(PATHS);
      for (KeyState state : missing) {
        long deleteStart = state.deleteStart;
        boolean stillUndeleted = deleteStart == 0 || deleteStart > t2;
        // where the row was when the query started
        String where = state.insertDone < sealed ? "on disk" : "maybe in the write buffer";
        if (stillUndeleted && !again.containsKey(state.key)) {
          record(what + " misses an undeleted key (" + where + "), also on re-query", when + state);
        } else if (state.insertDone >= sealed && !STRICT_WRITE_BUFFER) {
          // tolerated on request only, see the class comment
          tolerated.incrementAndGet();
        } else {
          record(
              what + " misses an undeleted key (" + where + "), visible on re-query", when + state);
        }
      }
    }
  }

  private void checkRow(String what, String when, KeyState state, Map<String, Object> row) {
    if (row.size() != FIELDS) {
      record(what + " sees a partial row", when + state + " " + row);
      return;
    }
    for (String path : PATHS) {
      Object value = row.get(path);
      if (!Long.valueOf(value(path, state.key)).equals(value)) {
        record(what + " sees a wrong value", when + path + " " + state + " " + row);
        return;
      }
    }
  }

  private void verifyFinal(String what) throws Exception {
    SortedMap<Long, Map<String, Object>> rows = harness.query(PATHS);
    for (Map.Entry<Long, Map<String, Object>> entry : rows.entrySet()) {
      KeyState state = states.get(entry.getKey());
      if (state == null) {
        record(what + ": key never written is visible", String.valueOf(entry.getKey()));
      } else if (state.deleteDone != 0) {
        record(what + ": deleted key is visible", state + " " + entry.getValue());
      } else {
        checkRow(what, "", state, entry.getValue());
      }
    }
    for (KeyState state : states.values()) {
      if (state.insertDone != 0 && state.deleteDone == 0 && !rows.containsKey(state.key)) {
        record(what + ": undeleted key is missing", state.toString());
      }
    }
  }

  private String report() {
    StringBuilder message = new StringBuilder();
    for (Map.Entry<String, AtomicInteger> entry : failureCounts.entrySet()) {
      message.append("\n  ").append(entry.getValue()).append(" x ").append(entry.getKey());
    }
    message.append("\n  examples:");
    synchronized (failures) {
      for (String failure : failures) {
        message.append("\n    ").append(failure);
      }
    }
    return message.toString();
  }

  private void assertNoFailures(String context) {
    if (!failureCounts.isEmpty()) {
      String message = context + ": failures" + report();
      LOGGER.error(message);
      System.out.println(message);
      fail(message);
    }
  }
}
