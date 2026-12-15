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

import java.util.*;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Regression test for the shape of live-test finding H-1: a table of scattered 64-bit keys
 * (instance hashes) spread over many on-disk tables, then thousands of instances deregistered at
 * once, deleted with {@code DELETE FROM inst.live.* WHERE key IN (256 keys)} statements.
 *
 * <p>Before the fix every statement copied, re-serialized and rewrote the whole tombstone of every
 * table whose key span intersected the statement, and each tombstone collected the keys of every
 * field of the statement, so the cost of a statement grew with everything deleted before it.
 *
 * <p>Sizes can be raised with -Dh1.keys, -Dh1.generations, -Dh1.deletes.
 */
public class TombstoneDeletePerfTest {
  private static final Logger LOGGER = LoggerFactory.getLogger(TombstoneDeletePerfTest.class);

  private static final int FIELDS = 6;
  private static final int KEYS = Integer.getInteger("h1.keys", 10_000);
  private static final int GENERATIONS = Integer.getInteger("h1.generations", 8);
  private static final int DELETES = Integer.getInteger("h1.deletes", 5_000);
  private static final int STATEMENT_KEYS = 256;
  private static final long CACHE = Long.getLong("h1.cache", 16L * 1024 * 1024); // engine default

  private LegacyParquetHarness harness;

  @Before
  public void setUp() throws Exception {
    harness = new LegacyParquetHarness(LegacyParquetHarness.newDir("h1-perf"), CACHE);
  }

  @After
  public void tearDown() throws Exception {
    if (harness != null) {
      harness.close();
    }
  }

  @Test
  public void massDeregistrationOfScatteredKeys() throws Exception {
    List<String> live = new ArrayList<>();
    for (int i = 0; i < FIELDS; i++) {
      live.add("inst.live.f" + i);
    }
    List<String> reg = Collections.singletonList("inst.reg.state");

    Random random = new Random(20261209L);
    TreeSet<Long> keySet = new TreeSet<>();
    while (keySet.size() < KEYS) {
      keySet.add(random.nextLong());
    }
    List<Long> keys = new ArrayList<>(keySet);

    // every generation rewrites every instance (heartbeats), as a checkpoint after a restart or an
    // archived write buffer does; each generation is one on-disk table per field.
    for (int g = 0; g < GENERATIONS; g++) {
      final int gen = g;
      harness.insert(live, keys, (path, key) -> key ^ gen);
      harness.insert(reg, keys, (path, key) -> (long) gen);
      harness.seal();
    }
    int tables = harness.tableFiles().size();
    LOGGER.info("H-1 setup: {} keys, {} tables on disk", KEYS, tables);
    assertEquals(GENERATIONS * (FIELDS + 1), tables);

    List<Long> shuffled = new ArrayList<>(keys);
    Collections.shuffle(shuffled, random);
    List<Long> deleted = shuffled.subList(0, DELETES);

    List<String> patterns = Collections.singletonList("inst.live.*");
    long start = System.nanoTime();
    long slowest = 0;
    int statements = 0;
    List<Long> times = new ArrayList<>();
    for (int i = 0; i < deleted.size(); i += STATEMENT_KEYS) {
      List<Long> chunk = deleted.subList(i, Math.min(deleted.size(), i + STATEMENT_KEYS));
      long t0 = System.nanoTime();
      harness.deleteKeys(patterns, chunk);
      long took = System.nanoTime() - t0;
      slowest = Math.max(slowest, took);
      times.add(took / 1_000_000);
      System.out.println("H-1 statement " + statements + ": " + took / 1_000_000 + " ms");
      statements++;
    }
    long deleteMillis = (System.nanoTime() - start) / 1_000_000;
    long tombstoneBytes = harness.tombstoneBytes();
    int tombstoneFiles = harness.tombstoneFiles().size();

    long q0 = System.nanoTime();
    SortedMap<Long, Map<String, Object>> visible = harness.query(live);
    long queryMillis = (System.nanoTime() - q0) / 1_000_000;

    harness.reopen();
    long r0 = System.nanoTime();
    SortedMap<Long, Map<String, Object>> afterRestart = harness.query(live);
    long restartQueryMillis = (System.nanoTime() - r0) / 1_000_000;

    String summary =
        String.format(
            "H-1 result: keys=%d tables=%d statements=%d deleted=%d | delete total %d ms, slowest"
                + " statement %d ms | tombstones %d files, %d bytes | query after delete %d ms,"
                + " after restart %d ms",
            KEYS,
            tables,
            statements,
            deleted.size(),
            deleteMillis,
            slowest / 1_000_000,
            tombstoneFiles,
            tombstoneBytes,
            queryMillis,
            restartQueryMillis);
    LOGGER.info(summary);
    System.out.println(summary);

    Set<Long> expected = new TreeSet<>(keys);
    expected.removeAll(deleted);
    assertEquals(expected, visible.keySet());
    assertEquals(expected, afterRestart.keySet());
    for (Map<String, Object> row : afterRestart.values()) {
      assertEquals(FIELDS, row.size());
    }
    assertEquals(KEYS, harness.query(reg).size());

    if (Boolean.parseBoolean(System.getProperty("h1.assertBounds", "true"))) {
      // A table only records its own field and only keys it holds: at most one JSON range (~110
      // bytes) per deleted key and table, plus appended deltas of up to the snapshot size. Before
      // the fix every table recorded every key for all FIELDS fields of the statement.
      long bound = (long) DELETES * GENERATIONS * FIELDS * 160;
      assertTrue(
          "tombstones " + tombstoneBytes + " bytes, expected < " + bound, tombstoneBytes < bound);
      // Before the fix a statement took time proportional to everything deleted before it (the
      // last ones minutes, 50 minutes in all); now each one takes about the same. Compare the
      // last statements to the first ones rather than to a fixed time, so that slow or busy
      // machines pass, and keep a generous absolute bound.
      int quarter = Math.max(1, times.size() / 4);
      double first = times.subList(0, quarter).stream().mapToLong(t -> t).average().orElse(0);
      double last =
          times.subList(times.size() - quarter, times.size()).stream()
              .mapToLong(t -> t)
              .average()
              .orElse(0);
      assertTrue(
          "last statements " + last + " ms vs first " + first + " ms: " + times,
          last <= 5 * first + 1_000);
      assertTrue("deletes took " + deleteMillis + " ms", deleteMillis < 600_000);
    }
  }
}
