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

import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.util.AreaSet;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.Constants;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.Shared;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.StorageProperties;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.exception.StorageRuntimeException;
import com.google.common.collect.ImmutableRangeSet;
import com.google.common.collect.Range;
import com.google.common.collect.TreeRangeSet;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.FileReader;
import java.io.FileWriter;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import javax.json.JsonException;
import org.ehcache.sizeof.SizeOf;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

public class TombstoneStorageTest {

  private static final String TABLE = "0000000000000000001-0";

  private Path dir;
  private Shared shared;
  private TombstoneStorage storage;

  @Before
  public void setUp() {
    dir = LegacyParquetHarness.newDir("tombstone-storage").resolve("tombstones");
    open();
  }

  private void open() {
    shared = Shared.of(StorageProperties.builder().build());
    storage = new TombstoneStorage(shared, dir);
  }

  /** A fresh instance over the same directory, like a restart. */
  private void reopen() throws Exception {
    storage.close();
    shared.close();
    open();
  }

  @After
  public void tearDown() throws Exception {
    storage.close();
    shared.close();
    LegacyParquetHarness.deleteRecursively(dir.getParent());
  }

  private Path file() {
    return dir.resolve(TABLE + Constants.SUFFIX_FILE_TOMBSTONE);
  }

  private List<String> lines() throws Exception {
    return Files.readAllLines(file(), Charset.defaultCharset());
  }

  private static AreaSet<Long, String> point(String field, long key) {
    AreaSet<Long, String> areas = new AreaSet<>();
    areas.add(
        Collections.singleton(field),
        TreeRangeSet.create(Collections.singleton(Range.closed(key, key))));
    return areas;
  }

  private void add(AreaSet<Long, String> delta) {
    storage.update(
        TABLE,
        mutation -> {
          mutation.add(delta);
          return null;
        });
  }

  @Test
  public void loadsFilesOfEarlierVersions() throws Exception {
    AreaSet<Long, String> expected = new AreaSet<>();
    expected.add(
        Collections.singleton("a.b"),
        TreeRangeSet.create(Collections.singleton(Range.closed(1L, 5L))));
    expected.add(TreeRangeSet.create(Collections.singleton(Range.closed(100L, 100L))));
    expected.add(Collections.singleton("c.d"));
    // exactly what earlier versions wrote: one JSON object, no line break
    String json = SerializeUtils.serialize(expected, new LongFormat(), new StringFormat());
    Files.createDirectories(dir);
    try (BufferedWriter writer = new BufferedWriter(new FileWriter(file().toFile()))) {
      writer.write(json);
    }

    assertEquals(expected, storage.get(TABLE));

    // a delete turns the old file into a log, which earlier versions refuse to read
    add(point("a.b", 7));
    expected.addAll(point("a.b", 7));
    assertEquals(Arrays.asList(TombstoneStorage.LOG_HEADER, serialize(expected)), lines());
    assertRejectedByEarlierVersions();
    reopen();
    assertEquals(expected, storage.get(TABLE));
  }

  private static String serialize(AreaSet<Long, String> areas) {
    return SerializeUtils.serialize(areas, new LongFormat(), new StringFormat());
  }

  /** What earlier versions did to load a tombstone file. */
  private AreaSet<Long, String> loadAsEarlierVersions() throws Exception {
    try (BufferedReader reader = new BufferedReader(new FileReader(file().toFile()))) {
      String json = reader.lines().collect(Collectors.joining());
      return SerializeUtils.deserializeRangeTombstone(json, new LongFormat(), new StringFormat());
    }
  }

  private void assertRejectedByEarlierVersions() throws Exception {
    try {
      AreaSet<Long, String> areas = loadAsEarlierVersions();
      fail("an earlier version would read " + areas);
    } catch (JsonException expected) {
      // expected
    }
  }

  @Test
  public void earlierVersionsReadSnapshotsAndRefuseLogs() throws Exception {
    add(point("a.b", 1));
    // a single update leaves a snapshot that earlier versions read
    assertEquals(1, lines().size());
    assertEquals(point("a.b", 1), loadAsEarlierVersions());

    add(point("a.b", 3));
    add(point("a.b", 5));
    assertEquals(3, lines().size());
    assertRejectedByEarlierVersions();

    // a compaction keeps the header
    storage.update(
        TABLE,
        mutation -> {
          AreaSet<Long, String> copy = new AreaSet<>();
          copy.addAll(mutation.areas());
          mutation.replace(copy);
          return null;
        });
    assertEquals(2, lines().size());
    assertRejectedByEarlierVersions();

    // a log of an unknown later version is refused as well
    Files.write(file(), Arrays.asList("[\"iginx-tombstone-log\",2]", "{}"));
    reopen();
    try {
      storage.get(TABLE);
      fail();
    } catch (StorageRuntimeException expected) {
      // expected
    }
  }

  @Test
  public void writesNonAsciiFieldNamesAsAscii() throws Exception {
    String field = "t.\u6e29\u5ea6.\u00e9";
    add(point(field, 1));
    add(point(field, 3));
    byte[] bytes = Files.readAllBytes(file());
    for (byte b : bytes) {
      assertTrue("non-ASCII byte in " + new String(bytes, StandardCharsets.UTF_8), b >= 0);
    }
    AreaSet<Long, String> expected = point(field, 1);
    expected.addAll(point(field, 3));
    reopen();
    assertEquals(expected, storage.get(TABLE));

    // what an ASCII-compatible reader, e.g. an earlier version, gets from a snapshot
    String json = TombstoneStorage.serialize(expected);
    assertEquals(
        expected,
        SerializeUtils.deserializeRangeTombstone(
            new String(json.getBytes(StandardCharsets.US_ASCII), StandardCharsets.US_ASCII),
            new LongFormat(),
            new StringFormat()));
    assertEquals("{\"\\u00e9\\u6e29\"}", TombstoneStorage.toAscii("{\"\u00e9\u6e29\"}"));
  }

  @Test
  public void appendsDeltasAndReplaysThem() throws Exception {
    AreaSet<Long, String> expected = new AreaSet<>();
    for (long key = 0; key < 10; key++) {
      add(point("a.b", key * 2));
      expected.addAll(point("a.b", key * 2));
    }
    // the first update writes a snapshot, the second a log (header and snapshot), every later
    // one appends one line
    assertEquals(10, lines().size());
    assertEquals(TombstoneStorage.LOG_HEADER, lines().get(0));
    assertEquals(expected, storage.get(TABLE));
    reopen();
    assertEquals(expected, storage.get(TABLE));
  }

  @Test
  public void compactsWhenDeltasOutgrowTheSnapshot() throws Exception {
    AreaSet<Long, String> expected = new AreaSet<>();
    long size = 0;
    int compactions = 0;
    for (long key = 0; key < 5000; key++) {
      add(point("a.b", key * 2));
      expected.addAll(point("a.b", key * 2));
      long newSize = Files.size(file());
      if (newSize < size) {
        compactions++;
        assertEquals(2, lines().size());
      }
      size = newSize;
    }
    assertTrue("compactions: " + compactions, compactions >= 1);
    // never much more than twice the snapshot
    String snapshot = SerializeUtils.serialize(expected, new LongFormat(), new StringFormat());
    assertTrue(
        size + " vs " + snapshot.length(),
        size <= 2 * snapshot.length() + TombstoneStorage.COMPACT_MIN_LOG_CHARS + 1024);
    reopen();
    assertEquals(expected, storage.get(TABLE));
  }

  @Test
  public void ignoresAnInterruptedLastAppendAndRewritesOnNextUpdate() throws Exception {
    add(point("a.b", 1));
    add(point("a.b", 3));
    Files.write(
        file(),
        "\n{\"a.b\":[{\"upper\":{\"bound\":\"5\",\"incl".getBytes(Charset.defaultCharset()),
        StandardOpenOption.APPEND);
    reopen();

    AreaSet<Long, String> expected = point("a.b", 1);
    expected.addAll(point("a.b", 3));
    assertEquals(expected, storage.get(TABLE));

    add(point("a.b", 9));
    expected.addAll(point("a.b", 9));
    assertEquals(Arrays.asList(TombstoneStorage.LOG_HEADER, serialize(expected)), lines());
    reopen();
    assertEquals(expected, storage.get(TABLE));
  }

  @Test
  public void failedUpdateKeepsTheTombstoneOnDisk() throws Exception {
    add(point("a.b", 1));
    try {
      storage.update(
          TABLE,
          mutation -> {
            mutation.add(point("a.b", 2));
            throw new IllegalStateException("boom");
          });
      fail();
    } catch (IllegalStateException expected) {
      // expected
    }
    assertEquals(point("a.b", 1), storage.get(TABLE));
  }

  @Test
  public void emptyTombstoneRemovesTheFile() throws Exception {
    add(point("a.b", 1));
    assertTrue(Files.exists(file()));
    storage.update(
        TABLE,
        mutation -> {
          mutation.replace(new AreaSet<>());
          return null;
        });
    assertFalse(Files.exists(file()));
    assertTrue(storage.get(TABLE).isEmpty());
  }

  @Test
  public void aCorruptedRecordInTheMiddleFailsLoudly() throws Exception {
    add(point("a.b", 1));
    add(point("a.b", 3));
    add(point("a.b", 5));
    List<String> lines = new ArrayList<>(lines());
    lines.set(2, lines.get(2).substring(0, 10));
    lines.add(serialize(point("a.b", 7)));
    Files.write(file(), lines);
    reopen();
    try {
      storage.get(TABLE);
      fail();
    } catch (StorageRuntimeException expected) {
      // dropping the record would bring deleted rows back
    }
  }

  @Test
  public void removesOrphans() throws Exception {
    add(point("a.b", 1));
    String other = "0000000000000000002-0";
    storage.update(
        other,
        mutation -> {
          mutation.add(point("a.b", 1));
          return null;
        });
    assertEquals(Arrays.asList(TABLE, other), sorted(storage.tableNames()));
    storage.removeOrphans(Collections.singleton(other));
    assertEquals(Collections.singletonList(other), storage.tableNames());
    assertTrue(storage.get(TABLE).isEmpty());
    assertEquals(point("a.b", 1), storage.get(other));
  }

  private static List<String> sorted(List<String> list) {
    List<String> result = new ArrayList<>(list);
    Collections.sort(result);
    return result;
  }

  @Test
  public void weightEstimateIsCloseToTheDeepSize() {
    AreaSet<Long, String> areas = new AreaSet<>();
    for (long key = 0; key < 20_000; key++) {
      areas.add(Collections.singleton("a.b"), ImmutableRangeSet.of(Range.closed(key * 2, key * 2)));
    }
    long estimate =
        new TombstoneStorage.CachedTombstone(areas, true, 0, true, false, 0, 0, false).getWeight();
    long deep = SizeOf.newInstance().deepSizeOf(areas);
    // SizeOf cannot walk JDK internals under the module system (JDK 9+ without --add-opens)
    Assume.assumeTrue("deep size unavailable: " + deep, deep > 20_000);
    System.out.println(
        "tombstone weight per range: estimated " + estimate / 20_000 + ", deep " + deep / 20_000);
    assertTrue(estimate + " vs " + deep, estimate >= deep * 0.8 && estimate <= deep * 1.5);
  }

  @Test
  public void updatesContinueFromAStateOnlyIfNothingChangedSince() throws Exception {
    add(point("a.b", 1));
    TombstoneStorage.State state = storage.getState(TABLE);
    evict();
    // nothing changed: the state stands for the tombstone
    storage.update(
        TABLE,
        state,
        mutation -> {
          mutation.add(point("a.b", 3));
          return null;
        });
    AreaSet<Long, String> expected = point("a.b", 1);
    expected.addAll(point("a.b", 3));
    assertEquals(expected, storage.get(TABLE));

    // another update in between: the state is outdated and the tombstone is loaded again
    state = storage.getState(TABLE);
    evict();
    add(point("a.b", 5)); // on a copy loaded from disk
    evict();
    storage.update(
        TABLE,
        state,
        mutation -> {
          mutation.add(point("a.b", 7));
          return null;
        });
    expected.addAll(point("a.b", 5));
    expected.addAll(point("a.b", 7));
    assertEquals(expected, storage.get(TABLE));
    reopen();
    assertEquals(expected, storage.get(TABLE));
  }

  /** Drop the tombstone from the cache as an eviction does. */
  private void evict() {
    shared.getCachePool().asMap().remove(file().toString());
  }

  @Test
  public void removeTableDeletesTheFile() throws Exception {
    add(point("a.b", 1));
    storage.removeTable(TABLE);
    assertFalse(Files.exists(file()));
    assertTrue(storage.get(TABLE).isEmpty());
  }
}
