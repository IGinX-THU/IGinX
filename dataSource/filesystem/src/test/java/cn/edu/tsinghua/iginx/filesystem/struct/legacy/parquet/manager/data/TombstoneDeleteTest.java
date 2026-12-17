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

import cn.edu.tsinghua.iginx.engine.shared.operator.tag.BaseTagFilter;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.util.AreaSet;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.Shared;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.StorageProperties;
import com.google.common.collect.Range;
import com.google.common.collect.TreeRangeSet;
import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/** Deletes on the legacy parquet engine across on-disk tables, restarts and file formats. */
public class TombstoneDeleteTest {

  private static final List<String> A = Arrays.asList("t.a.x", "t.a.y");
  private static final List<String> B = Collections.singletonList("t.b.z");
  private static final List<String> A_ALL = Collections.singletonList("t.a.*");

  private LegacyParquetHarness harness;

  @Before
  public void setUp() throws Exception {
    harness = new LegacyParquetHarness(LegacyParquetHarness.newDir("tombstone"), 16L << 20);
  }

  @After
  public void tearDown() throws Exception {
    harness.close();
  }

  private static List<Long> range(long from, long to) {
    return LongStream.range(from, to).boxed().collect(Collectors.toList());
  }

  private static long value(String path, long key, int gen) {
    return key * 100 + gen * 10 + path.length();
  }

  /** Write a generation of rows and turn it into on-disk tables (one per field). */
  private void generation(List<String> paths, List<Long> keys, int gen) throws Exception {
    harness.insert(paths, keys, (path, key) -> value(path, key, gen));
    harness.seal();
  }

  private String read(Path path) throws Exception {
    return new String(Files.readAllBytes(path), Charset.defaultCharset());
  }

  @Test
  public void scatteredDeletesInActiveBufferSurviveCheckpointAndRestart() throws Exception {
    List<Long> keys =
        new Random(725).longs().distinct().limit(10_000).boxed().collect(Collectors.toList());
    // Leave both generations in the active buffer. seal() would exercise on-disk tombstones.
    for (int i = 0; i < 2; i++) {
      int gen = i;
      harness.insert(A, keys, (path, key) -> value(path, key, gen));
    }
    for (int from = 0; from < 5_000; from += 64) {
      harness.deleteKeys(A_ALL, keys.subList(from, Math.min(from + 64, 5_000)));
    }
    SortedMap<Long, Map<String, Object>> visible = harness.query(A_ALL);
    assertEquals(new TreeSet<>(keys.subList(5_000, keys.size())), visible.keySet());
    for (Map.Entry<Long, Map<String, Object>> row : visible.entrySet()) {
      for (String path : A) {
        assertEquals(value(path, row.getKey(), 1), row.getValue().get(path));
      }
    }
    harness.deleteKeys(A_ALL, keys.subList(5_000, keys.size()));
    assertTrue(harness.query(A_ALL).isEmpty());
    harness.insert(A, keys.subList(0, 10), (path, key) -> value(path, key, 2));
    SortedMap<Long, Map<String, Object>> reinserted = harness.query(A_ALL);
    assertEquals(new TreeSet<>(keys.subList(0, 10)), reinserted.keySet());
    harness.reopen();
    assertEquals(reinserted, harness.query(A_ALL));
  }

  @Test
  public void deletedKeysStayInvisibleAcrossTablesAndRestarts() throws Exception {
    generation(A, range(0, 100), 0);
    generation(B, range(0, 200), 0);
    generation(A, range(50, 150), 1);
    generation(A, range(100, 200), 2);
    assertEquals(7, harness.tableFiles().size());

    Set<Long> deleted = new TreeSet<>(Arrays.asList(10L, 60L, 120L, 199L, 500L));
    harness.deleteKeys(A_ALL, deleted);
    harness.deleteKeys(A_ALL, Arrays.asList(61L, 62L, 63L));
    deleted.addAll(Arrays.asList(61L, 62L, 63L));

    Set<Long> expected = new TreeSet<>(range(0, 200));
    expected.removeAll(deleted);
    for (int round = 0; round < 2; round++) {
      SortedMap<Long, Map<String, Object>> rows = harness.query(A);
      assertEquals(expected, rows.keySet());
      // newer tables win for keys written twice
      assertEquals(value("t.a.x", 75, 1), rows.get(75L).get("t.a.x"));
      assertEquals(value("t.a.y", 120 + 1, 2), rows.get(121L).get("t.a.y"));
      assertEquals(new TreeSet<>(range(0, 200)), harness.query(B).keySet());
      harness.reopen();
    }

    // tombstones: only for tables of t.a, only their own field, only keys they hold
    List<Path> tombstones = harness.tombstoneFiles();
    assertEquals(6, tombstones.size());
    for (Path path : tombstones) {
      String content = read(path);
      assertFalse(content, content.contains("t.b.z"));
      assertTrue(content, content.contains("t.a.x") ^ content.contains("t.a.y"));
      assertFalse(content, content.contains("\"500\""));
    }

    // a later write of a deleted key is visible again
    harness.insert(A, Collections.singletonList(10L), (path, key) -> 7L);
    harness.seal();
    harness.reopen();
    Map<String, Object> row = harness.query(A).get(10L);
    assertEquals(7L, row.get("t.a.x"));
    assertEquals(7L, row.get("t.a.y"));
  }

  @Test
  public void deletesOfOneFieldKeepTheOthers() throws Exception {
    generation(A, range(0, 20), 0);
    harness.deleteKeys(Collections.singletonList("t.a.x"), Arrays.asList(5L, 6L));
    for (int round = 0; round < 2; round++) {
      SortedMap<Long, Map<String, Object>> rows = harness.query(A);
      assertEquals(20, rows.size());
      assertEquals(Collections.singleton("t.a.y"), rows.get(5L).keySet());
      assertEquals(Collections.singleton("t.a.y"), rows.get(6L).keySet());
      assertEquals(2, rows.get(7L).size());
      harness.reopen();
    }
    assertEquals(1, harness.tombstoneFiles().size());
  }

  @Test
  public void tombstonesOfEarlierVersionsAreLoadedAndShrunk() throws Exception {
    generation(A, range(0, 100), 0);
    generation(B, range(0, 100), 0);
    harness.reopen();

    // what earlier versions wrote into every table a statement touched: every field of the
    // statement, every key of the statement
    AreaSet<Long, String> legacy = new AreaSet<>();
    TreeRangeSet<Long> keys = TreeRangeSet.create();
    for (long key : new long[] {1, 2, 3, 1000, 2000}) {
      keys.add(Range.closed(key, key));
    }
    legacy.add(new HashSet<>(A), keys);
    String json = SerializeUtils.serialize(legacy, new LongFormat(), new StringFormat());
    Files.createDirectories(harness.tombstoneDir());
    List<String> aTables = new ArrayList<>();
    for (Path table : harness.tableFiles()) {
      String name = table.getFileName().toString().replace(".parquet", "");
      if (!aTableNames(table)) {
        continue;
      }
      aTables.add(name);
      Path file = harness.tombstoneDir().resolve(name + ".tombstone");
      try (BufferedWriter writer = new BufferedWriter(new FileWriter(file.toFile()))) {
        writer.write(json);
      }
    }
    assertEquals(2, aTables.size());
    harness.reopen();

    Set<Long> expected = new TreeSet<>(range(0, 100));
    expected.removeAll(Arrays.asList(1L, 2L, 3L));
    assertEquals(expected, harness.query(A).keySet());

    long before = harness.tombstoneBytes();
    harness.deleteKeys(A_ALL, Collections.singletonList(4L));
    expected.remove(4L);
    long after = harness.tombstoneBytes();
    assertTrue(before + " -> " + after, after < before);
    for (Path path : harness.tombstoneFiles()) {
      String content = read(path);
      assertEquals(content, 1, content.split("\n").length);
      assertTrue(content, content.contains("t.a.x") ^ content.contains("t.a.y"));
      assertFalse(content, content.contains("\"1000\""));
    }
    for (int round = 0; round < 2; round++) {
      assertEquals(expected, harness.query(A).keySet());
      assertEquals(100, harness.query(B).size());
      harness.reopen();
    }
  }

  /** Whether a table file holds a field of t.a (its tombstone file is named after it). */
  private boolean aTableNames(Path table) throws Exception {
    // a table holds one field; the field name is in the parquet footer as plain text
    String content = new String(Files.readAllBytes(table), Charset.forName("ISO-8859-1"));
    return content.contains("t.a.");
  }

  @Test
  public void tableWhoseRowsAreAllDeletedIsDropped() throws Exception {
    generation(A, range(0, 10), 0);
    generation(A, range(100, 110), 1);
    assertEquals(4, harness.tableFiles().size());

    harness.deleteKeys(A_ALL, range(0, 5));
    assertEquals(4, harness.tableFiles().size());
    harness.deleteKeys(A_ALL, range(5, 10));
    assertEquals(2, harness.tableFiles().size());
    assertEquals(0, harness.tombstoneFiles().size());

    for (int round = 0; round < 2; round++) {
      assertEquals(new TreeSet<>(range(100, 110)), harness.query(A).keySet());
      harness.reopen();
    }
  }

  @Test
  public void deletingAWholePathDropsItsTables() throws Exception {
    generation(A, range(0, 50), 0);
    generation(B, range(0, 50), 0);
    generation(A, range(25, 75), 1);
    harness.deleteKeys(A_ALL, range(30, 40));
    assertEquals(5, harness.tableFiles().size());

    harness.deleteAll(A_ALL);
    assertEquals(1, harness.tableFiles().size());
    assertEquals(0, harness.tombstoneFiles().size());
    assertTrue(harness.query(A).isEmpty());
    assertEquals(50, harness.query(B).size());

    generation(A, range(1000, 1010), 2);
    for (int round = 0; round < 2; round++) {
      assertEquals(new TreeSet<>(range(1000, 1010)), harness.query(A).keySet());
      assertEquals(50, harness.query(B).size());
      harness.reopen();
    }
  }

  @Test
  public void deleteOfKeysStillInTheWriteBufferIsKept() throws Exception {
    generation(A, range(0, 10), 0);
    harness.insert(A, range(5, 15), (path, key) -> -key);
    harness.deleteKeys(A_ALL, Arrays.asList(3L, 7L, 12L));
    harness.seal();
    Set<Long> expected = new TreeSet<>(range(0, 15));
    expected.removeAll(Arrays.asList(3L, 7L, 12L));
    for (int round = 0; round < 2; round++) {
      assertEquals(expected, harness.query(A).keySet());
      assertEquals(-8L, harness.query(A).get(8L).get("t.a.x"));
      harness.reopen();
    }
  }

  private static Set<Long> without(List<Long> keys, long... removed) {
    Set<Long> result = new TreeSet<>(keys);
    for (long key : removed) {
      result.remove(key);
    }
    return result;
  }

  @Test
  public void orphanTombstoneLeftByACrashIsRemovedOnRestart() throws Exception {
    generation(A, range(0, 10), 0);
    harness.deleteKeys(A_ALL, Arrays.asList(3L, 4L));
    assertEquals(2, harness.tombstoneFiles().size());

    // a crash between deleting the data files of the tables and their tombstones
    harness.restart(
        () -> {
          for (Path table : harness.tableFiles()) {
            Files.delete(table);
          }
        });
    assertEquals(0, harness.tombstoneFiles().size());

    // new tables may get the old names; nothing of theirs is hidden
    generation(A, range(0, 10), 1);
    for (int round = 0; round < 2; round++) {
      assertEquals(new TreeSet<>(range(0, 10)), harness.query(A).keySet());
      harness.reopen();
    }
  }

  @Test
  public void tableNamesOfTombstonesThatCannotBeRemovedAreNotReused() throws Exception {
    generation(A, range(0, 10), 0);
    String orphan = "0000000000000000500-0";
    harness.restart(
        () -> {
          // a tombstone that cannot be deleted, e.g. locked by another process
          Path locked = harness.tombstoneDir().resolve(orphan + ".tombstone");
          Files.createDirectories(locked);
          Files.write(locked.resolve("x"), new byte[1]);
        });
    generation(A, range(0, 10), 1);
    for (Path table : harness.tableFiles()) {
      assertNotEquals(orphan + ".parquet", table.getFileName().toString());
    }
    Path newest = harness.tableFiles().get(harness.tableFiles().size() - 1);
    assertTrue(newest.toString(), newest.getFileName().toString().compareTo(orphan) > 0);
    assertEquals(value("t.a.x", 5, 1), harness.query(A).get(5L).get("t.a.x"));
  }

  @Test
  public void nonAsciiFieldNames() throws Exception {
    List<String> paths = Arrays.asList("t.\u6e29\u5ea6.x", "t.\u6e29\u5ea6.\u00e9");
    generation(paths, range(0, 20), 0);
    harness.deleteKeys(Collections.singletonList("t.\u6e29\u5ea6.*"), Arrays.asList(3L, 4L));
    harness.deleteKeys(Collections.singletonList("t.\u6e29\u5ea6.\u00e9"), Arrays.asList(5L));
    for (Path path : harness.tombstoneFiles()) {
      for (byte b : Files.readAllBytes(path)) {
        assertTrue(path.toString(), b >= 0);
      }
    }
    for (int round = 0; round < 2; round++) {
      SortedMap<Long, Map<String, Object>> rows = harness.query(paths);
      assertEquals(without(range(0, 20), 3, 4), rows.keySet());
      assertEquals(Collections.singleton("t.\u6e29\u5ea6.x"), rows.get(5L).keySet());
      harness.reopen();
    }
  }

  @Test
  public void rowDeletesOfAllPaths() throws Exception {
    List<String> all = Collections.singletonList("*");
    generation(A, range(0, 100), 0);
    generation(B, range(50, 150), 0);
    harness.deleteRanges(all, null, 10, 19, 60, 60, 140, 1000);
    Set<Long> a = without(range(0, 100), 60);
    a.removeAll(range(10, 20));
    Set<Long> b = without(range(50, 140), 60);
    for (int round = 0; round < 2; round++) {
      assertEquals(a, harness.query(A).keySet());
      assertEquals(b, harness.query(B).keySet());
      harness.reopen();
    }
    // row tombstones hold only keys of each table
    for (Path path : harness.tombstoneFiles()) {
      String content = read(path);
      assertFalse(content, content.contains("\"1000\""));
    }

    // deleting the remaining rows of t.b drops its table
    harness.deleteRanges(all, null, 50, 59, 61, 139);
    a.removeAll(range(50, 100));
    assertEquals(2, harness.tableFiles().size());
    for (int round = 0; round < 2; round++) {
      assertTrue(harness.query(B).isEmpty());
      assertEquals(a, harness.query(A).keySet());
      harness.reopen();
    }
  }

  @Test
  public void tablesWithoutKeysAtHand() throws Exception {
    // tables above the row limit only get their tombstones restricted to their key span
    ParquetReadWriter.maxIndexedRowsForTest = 0;
    try {
      generation(A, range(0, 100), 0);
      generation(A, range(1000, 1100), 1);
      long reads = ParquetReadWriter.keysReads.get();
      harness.deleteRanges(A_ALL, null, 10, 20, 50, 2000);
      harness.deleteKeys(A_ALL, Arrays.asList(5L, 7L, 500L));
      Set<Long> expected = new TreeSet<>(range(0, 50));
      expected.removeAll(range(10, 21));
      expected.removeAll(Arrays.asList(5L, 7L));
      for (int round = 0; round < 2; round++) {
        assertEquals(expected, harness.query(A).keySet());
        harness.reopen();
      }
      for (Path path : harness.tombstoneFiles()) {
        String content = read(path);
        assertFalse(content, content.contains("\"500\""));
        assertFalse(content, content.contains("\"2000\""));
      }
      // the span of the generation-1 tables was deleted
      assertEquals(2, harness.tableFiles().size());
      harness.deleteRanges(A_ALL, null, 0, 49);
      assertEquals(0, harness.tableFiles().size());
      assertEquals(0, harness.tombstoneFiles().size());
      assertTrue(harness.query(A).isEmpty());
      assertEquals(reads, ParquetReadWriter.keysReads.get());
    } finally {
      ParquetReadWriter.maxIndexedRowsForTest = -1;
    }
  }

  @Test
  public void tagFilters() throws Exception {
    List<String> paths = Arrays.asList("t.a.x", "t.a.x");
    List<Map<String, String>> tags =
        Arrays.asList(Collections.singletonMap("k", "1"), Collections.singletonMap("k", "2"));
    harness.insert(paths, tags, range(0, 20), (path, key) -> key);
    harness.seal();
    harness.deleteRanges(Collections.singletonList("t.a.*"), new BaseTagFilter("k", "1"), 0, 4);
    for (int round = 0; round < 2; round++) {
      SortedMap<Long, Map<String, Object>> rows = harness.query(A_ALL);
      assertEquals(new TreeSet<>(range(0, 20)), rows.keySet());
      assertEquals(1, rows.get(2L).size());
      assertTrue(
          rows.get(2L).keySet().toString(), rows.get(2L).keySet().iterator().next().contains("2"));
      assertEquals(2, rows.get(5L).size());
      harness.reopen();
    }
    assertEquals(1, harness.tombstoneFiles().size());
  }

  @Test
  public void keysAreReadLazilyAndOncePerStatement() throws Exception {
    harness.close();
    // 2 fields x 8 tables x 10k keys: 1.3 MB of keys, more than the cache
    harness = new LegacyParquetHarness(LegacyParquetHarness.newDir("tombstone-keys"), 1L << 20);
    List<Long> keys = new ArrayList<>();
    Random random = new Random(7);
    for (int i = 0; i < 10_000; i++) {
      keys.add(random.nextLong());
    }
    for (int gen = 0; gen < 8; gen++) {
      generation(A, keys, gen);
    }
    int tables = harness.tableFiles().size();
    assertEquals(16, tables);
    Collections.shuffle(keys, random);

    // a few keys: no table reads its keys
    long reads = ParquetReadWriter.keysReads.get();
    harness.deleteKeys(A_ALL, keys.subList(0, 10));
    assertEquals(reads, ParquetReadWriter.keysReads.get());

    // many keys: each table reads its keys at most once per statement
    for (int i = 0; i < 4; i++) {
      reads = ParquetReadWriter.keysReads.get();
      harness.deleteKeys(A_ALL, keys.subList(10 + i * 2000, 10 + (i + 1) * 2000));
      long statementReads = ParquetReadWriter.keysReads.get() - reads;
      assertTrue("reads: " + statementReads, statementReads <= tables);
    }

    // deleting a whole field reads no keys
    reads = ParquetReadWriter.keysReads.get();
    harness.deleteAll(Collections.singletonList("t.a.y"));
    assertEquals(reads, ParquetReadWriter.keysReads.get());
    assertEquals(8, harness.tableFiles().size());

    Set<Long> expected = new TreeSet<>(keys.subList(10 + 4 * 2000, keys.size()));
    for (int round = 0; round < 2; round++) {
      SortedMap<Long, Map<String, Object>> rows = harness.query(A);
      assertEquals(expected, rows.keySet());
      assertEquals(value("t.a.x", keys.get(9000), 7), rows.get(keys.get(9000)).get("t.a.x"));
      harness.reopen();
    }
  }

  @Test
  public void snapshotsLoadedFromDiskBecomeLogs() throws Exception {
    // 200 rows: deleting 100 scattered keys makes the table read its keys, so the tombstone holds
    // closed runs between existing keys
    List<Long> keys = new ArrayList<>();
    for (long key = 0; key < 400; key += 2) {
      keys.add(key);
    }
    generation(Collections.singletonList("t.a.x"), keys, 0);
    List<Long> deleted = new ArrayList<>();
    for (long key = 0; key < 400; key += 4) {
      deleted.add(key);
    }
    harness.deleteKeys(A_ALL, deleted);
    Path tombstone = harness.tombstoneFiles().get(0);
    assertEquals(1, Files.readAllLines(tombstone).size());

    // after a restart, the next delete appends instead of rewriting the snapshot again
    harness.reopen();
    harness.deleteKeys(A_ALL, Collections.singletonList(2L));
    List<String> lines = Files.readAllLines(tombstone);
    assertEquals(TombstoneStorage.LOG_HEADER, lines.get(0));
    harness.reopen();
    harness.deleteKeys(A_ALL, Collections.singletonList(6L));
    assertEquals(lines.size() + 1, Files.readAllLines(tombstone).size());

    Set<Long> expected = new TreeSet<>(keys);
    expected.removeAll(deleted);
    expected.removeAll(Arrays.asList(2L, 6L));
    for (int round = 0; round < 2; round++) {
      assertEquals(expected, harness.query(Collections.singletonList("t.a.x")).keySet());
      harness.reopen();
    }
  }

  @Test
  public void aPreparedDeleteIsNotAppliedToAReplacedFile() throws Exception {
    // same row count, key span and schema, different keys
    List<Long> evens = new ArrayList<>();
    List<Long> odds = new ArrayList<>();
    evens.add(0L);
    odds.add(0L);
    for (long key = 2; key <= 396; key += 2) {
      evens.add(key);
      odds.add(key - 1);
    }
    evens.add(399L);
    odds.add(399L);
    List<String> x = Collections.singletonList("t.a.x");
    generation(x, evens, 0);
    generation(x, odds, 1);
    List<Path> tables = harness.tableFiles();
    assertEquals(2, tables.size());
    Path first = tables.get(0);
    String name = first.getFileName().toString().replace(".parquet", "");
    byte[] other = Files.readAllBytes(tables.get(1));

    AreaSet<Long, String> deleted = new AreaSet<>();
    TreeRangeSet<Long> keys = TreeRangeSet.create();
    for (long key = 1; key < 200; key += 2) {
      keys.add(Range.closed(key, key));
    }
    deleted.add(Collections.singleton("t.a.x"), keys);

    harness.restart(
        () -> {
          Shared shared =
              Shared.of(StorageProperties.builder().setCacheCapacity(16L << 20).build());
          try {
            ParquetReadWriter readWriter = new ParquetReadWriter(shared, harness.tableDir());
            readWriter.reload();
            // reads the keys of the table: none of the deleted keys
            Map<String, Object> prepared =
                readWriter.prepareDelete(Collections.singleton(name), deleted);
            // the unit is cleared and a new table of the same name flushed before the delete
            readWriter.clear();
            try {
              Thread.sleep(50);
            } catch (InterruptedException e) {
              throw new IOException(e);
            }
            Files.createDirectories(first.getParent());
            Files.write(first, other);
            readWriter.delete(name, deleted, prepared.get(name));
          } finally {
            shared.close();
          }
        });
    Path tombstone = harness.tombstoneDir().resolve(name + ".tombstone");
    assertTrue(Files.exists(tombstone));
    assertTrue(read(tombstone), read(tombstone).contains("\"199\""));
  }
}
