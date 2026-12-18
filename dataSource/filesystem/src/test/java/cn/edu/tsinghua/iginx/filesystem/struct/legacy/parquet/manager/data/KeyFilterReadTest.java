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

import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.OrFilter;
import java.time.Duration;
import java.util.*;
import java.util.stream.Collectors;
import org.junit.After;
import org.junit.Test;

/**
 * Key filters on rows that are read back from on-disk tables, e.g. after a restart. An OR of key
 * equalities ({@code key = a OR key = b}) used to return no row from an on-disk table: the OR was
 * turned into a parquet record filter that ANDs its children, while single keys and ranges read
 * fine, and rows still held by the write buffer hid the problem until a restart.
 */
public class KeyFilterReadTest {

  private static final List<String> PATHS = Arrays.asList("p.s", "p.v");
  // time-ordered keys spread like 64-bit ids: (millis << 20) | sequence
  private static final List<Long> KEYS = keys(200);

  private LegacyParquetHarness harness;

  @After
  public void tearDown() throws Exception {
    if (harness != null) {
      harness.close();
    }
  }

  private static List<Long> keys(int n) {
    long base = 1797393600000L;
    List<Long> keys = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      keys.add(((base + i * 1000L) << 20) | (i * 7919L % (1 << 20)));
    }
    return keys;
  }

  private static long value(String path, long key) {
    return key % 1000003 + path.length();
  }

  private static long k(int i) {
    return KEYS.get(i);
  }

  private static Filter eq(long key) {
    return new KeyFilter(Op.E, key);
  }

  private static Filter or(Filter... children) {
    return new OrFilter(new ArrayList<>(Arrays.asList(children)));
  }

  private static Filter and(Filter... children) {
    return new AndFilter(new ArrayList<>(Arrays.asList(children)));
  }

  private void assertKeys(Filter filter, long... expected) throws Exception {
    SortedMap<Long, Map<String, Object>> rows = harness.query(PATHS, filter);
    Set<Long> expectedKeys = Arrays.stream(expected).boxed().collect(Collectors.toSet());
    assertEquals(filter.toString(), new TreeSet<>(expectedKeys), rows.keySet());
    for (Map.Entry<Long, Map<String, Object>> row : rows.entrySet()) {
      for (String path : PATHS) {
        assertEquals(value(path, row.getKey()), row.getValue().get(path));
      }
    }
  }

  private void assertKeyFilters() throws Exception {
    assertKeys(eq(k(10)), k(10));
    assertKeys(or(eq(k(10)), eq(k(150))), k(10), k(150));
    assertKeys(or(eq(k(0)), eq(k(99)), eq(k(199))), k(0), k(99), k(199));
    assertKeys(or(eq(k(10)), eq(k(10) + 1)), k(10));
    assertKeys(
        or(eq(k(10)), and(new KeyFilter(Op.GE, k(100)), new KeyFilter(Op.L, k(103)))),
        k(10),
        k(100),
        k(101),
        k(102));
    assertEquals(
        KEYS.size(),
        harness.query(PATHS, and(new KeyFilter(Op.GE, k(0)), new KeyFilter(Op.LE, k(199)))).size());
  }

  @Test
  public void orOfKeysReadsOnDiskTablesAcrossRestarts() throws Exception {
    harness = new LegacyParquetHarness(LegacyParquetHarness.newDir("key-filter"), 16L << 20);
    harness.insert(PATHS, KEYS, KeyFilterReadTest::value);
    harness.seal();
    assertFalse(harness.tableFiles().isEmpty());
    for (int round = 0; round < 2; round++) {
      assertKeyFilters();
      harness.reopen();
    }
  }

  /** The live case: the timed flush writes the rows out, the write buffer still serves them. */
  @Test
  public void orOfKeysReadsRowsFlushedFromTheWriteBufferAfterRestart() throws Exception {
    harness =
        new LegacyParquetHarness(
            LegacyParquetHarness.newDir("key-filter-timed"), 16L << 20, Duration.ofMillis(100));
    harness.insert(PATHS, KEYS, KeyFilterReadTest::value);
    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (harness.tableFiles().isEmpty()) {
      assertTrue("no table flushed within 30 s", System.nanoTime() < deadline);
      Thread.sleep(50);
    }
    assertKeyFilters();
    harness.reopen();
    assertKeyFilters();
  }
}
