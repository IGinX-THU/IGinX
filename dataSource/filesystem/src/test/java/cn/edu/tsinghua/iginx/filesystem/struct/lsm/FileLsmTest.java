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
package cn.edu.tsinghua.iginx.filesystem.struct.lsm;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.OneTierDB;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest.Manifest;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest.ManifestStore;
import cn.edu.tsinghua.iginx.filesystem.test.DataViewGenerator;
import cn.edu.tsinghua.iginx.thrift.*;
import com.typesafe.config.ConfigFactory;
import java.io.*;
import java.nio.file.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

@ExtendWith(EachFormat.class)
public class FileLsmTest {
  @TempDir Path dir;
  private final FileLsmConfig config;
  private Path unit;
  private static final DataTarget ALL = new DataTarget(null, null, null);

  public FileLsmTest(FileLsmConfig.Format format) throws IOException {
    config = new FileLsmConfig(ConfigFactory.parseString("db.storage.fileFormat=" + format));
  }

  @BeforeEach
  public void setup() {
    unit = dir.resolve("iginx_a");
  }

  private OneTierDB open() throws IOException {
    return new OneTierDB(unit, config, s -> {});
  }

  private static DataView data(Long... keys) {
    List<Object[]> rows = new ArrayList<>();
    for (long key : keys)
      rows.add(new Object[] {key, key == 10 ? new byte[0] : new byte[] {(byte) 255, 0}});
    Map<String, String> tags = Collections.singletonMap("owner", "a");
    return DataViewGenerator.genRowDataView(
        Arrays.asList("a.x", "a.y"),
        Arrays.asList(tags, tags),
        Arrays.asList(DataType.LONG, DataType.BINARY),
        Arrays.asList(keys),
        rows);
  }

  private static DataTarget at(long key) {
    return new DataTarget(new KeyFilter(Op.E, key), null, null);
  }

  private static List<Long> keys(RowStream rows) throws Exception {
    List<Long> result = new ArrayList<>();
    try (RowStream stream = rows) {
      while (stream.hasNext()) result.add(stream.next().getKey());
    }
    return result;
  }

  @TestTemplate
  public void deleteAfterEvictionReopenAndRemount() throws Exception {
    try (OneTierDB db = open()) {
      db.insert(data(10L, 20L, 30L, 40L));
      db.delete(at(20));
      assertEquals(Arrays.asList(10L, 30L, 40L), keys(db.query(ALL, null)));
      db.clearCache();
      db.delete(at(30));
    }
    try (OneTierDB db = open()) {
      assertEquals(Arrays.asList(10L, 40L), keys(db.query(ALL, null)));
      db.insert(data(30L));
      db.delete(at(10));
      db.delete(at(40));
    }
    try (FileLsmReadOnlyManager db = new FileLsmReadOnlyManager(unit)) {
      assertEquals(Collections.singletonList(30L), keys(db.query(ALL, null)));
      assertEquals(30, db.getBoundary("a").getStartKey());
      assertEquals(31, db.getBoundary(null).getEndKey());
      assertThrows(IOException.class, () -> db.delete(ALL));
    }
  }

  @TestTemplate
  public void sparseOverwriteCountProjectionAndSnapshot() throws Exception {
    try (OneTierDB db = open()) {
      db.insert(data(1L, 2L, 3L));
      RowStream pinned = db.query(ALL, null);
      db.insert(
          DataViewGenerator.genRowDataView(
              Collections.singletonList("a.x"),
              Collections.singletonList(Collections.singletonMap("owner", "a")),
              Collections.singletonList(DataType.LONG),
              Collections.singletonList(3L),
              new ArrayList<>(Collections.singletonList(new Object[] {99L}))));
      db.delete(at(2));
      db.clearCache();
      try (RowStream result = db.query(at(3), null)) {
        assertTrue(result.hasNext());
        Row row = result.next();
        assertEquals(99L, row.getValues()[0]);
        assertArrayEquals(new byte[] {(byte) 255, 0}, (byte[]) row.getValues()[1]);
      }
      try (RowStream result = db.query(ALL, AggregateType.COUNT)) {
        assertArrayEquals(new Object[] {2L, 2L}, result.next().getValues());
      }
      assertEquals(
          Arrays.asList(1L, 3L),
          keys(
              db.query(
                  new DataTarget(
                      new OrFilter(Arrays.asList(new KeyFilter(Op.E, 1L), new KeyFilter(Op.E, 3L))),
                      null,
                      null),
                  null)));
      db.delete(ALL);
      db.insert(data(8L));
      assertEquals(Arrays.asList(1L, 2L, 3L), keys(pinned));
      assertEquals(Collections.singletonList(8L), keys(db.query(ALL, null)));
    }
  }

  @TestTemplate
  public void sparseGroupsAndOverlappingUpdatesKeepOlderCells() throws Exception {
    try (OneTierDB db = open()) {
      List<Long> keys = new ArrayList<>();
      List<Object[]> rows = new ArrayList<>();
      // Force multiple groups whose value columns are populated in different key ranges.
      for (long i = 0; i < 2400; i++) {
        keys.add(i);
        rows.add(new Object[] {i == 0 || i == 2399 ? i : null, new byte[1024]});
      }
      db.insert(
          DataViewGenerator.genRowDataView(
              Arrays.asList("a", "b"),
              null,
              Arrays.asList(DataType.LONG, DataType.BINARY),
              keys,
              rows));
      db.flush();
      DataTarget onlyA = new DataTarget(null, Collections.singletonList("a"), null);
      assertEquals(Arrays.asList(0L, 2399L), keys(db.query(onlyA, null)));
      assertEquals(keys, keys(db.query(ALL, null)));
      db.insert(
          DataViewGenerator.genRowDataView(
              Collections.singletonList("a"),
              null,
              Collections.singletonList(DataType.LONG),
              Collections.singletonList(0L),
              Collections.singletonList(new Object[] {33L})));
      try (RowStream result = db.query(at(0), null)) {
        assertTrue(result.hasNext());
        Row merged = result.next();
        assertEquals(33L, merged.getValues()[0]);
        assertArrayEquals(new byte[1024], (byte[]) merged.getValues()[1]);
      }
      db.clearCache();
      assertEquals(Arrays.asList(0L, 2399L), keys(db.query(onlyA, null)));
    }
  }

  @TestTemplate
  public void everyTypeSurvivesFlushMergeAndReopen() throws Exception {
    // More than ten columns, so that positional column names do not sort by position.
    DataType[] kinds = {
      DataType.BOOLEAN,
      DataType.INTEGER,
      DataType.LONG,
      DataType.FLOAT,
      DataType.DOUBLE,
      DataType.BINARY
    };
    Object[][] samples = {
      {true, false},
      {Integer.MIN_VALUE, Integer.MAX_VALUE},
      {Long.MIN_VALUE, Long.MAX_VALUE},
      {Float.NaN, -0F},
      {Double.NEGATIVE_INFINITY, Double.NaN},
      {new byte[0], new byte[] {(byte) 255, 0}}
    };
    List<String> paths = new ArrayList<>();
    List<DataType> types = new ArrayList<>();
    for (int i = 0; i < 12; i++) {
      paths.add(String.format("t.v%02d", i));
      types.add(kinds[i % 6]);
    }
    Map<Long, Object[]> expected = new TreeMap<>();
    try (OneTierDB db = open()) {
      for (int batch = 0; batch < 9; batch++) {
        List<Long> keys = new ArrayList<>();
        List<Object[]> rows = new ArrayList<>();
        for (long key = batch * 5; key < batch * 5 + 10; key++) {
          Object[] row = new Object[12];
          for (int i = 0; i < row.length; i++)
            if ((key + i + batch) % 3 != 0) row[i] = samples[i % 6][(int) (key + batch) % 2];
          keys.add(key);
          rows.add(row);
          Object[] merged = expected.computeIfAbsent(key, k -> new Object[12]);
          for (int i = 0; i < row.length; i++) if (row[i] != null) merged[i] = row[i];
        }
        db.insert(DataViewGenerator.genRowDataView(paths, null, types, keys, rows));
      }
    }
    try (OneTierDB db = open();
        RowStream rows = db.query(ALL, null)) {
      Header header = rows.getHeader();
      for (Map.Entry<Long, Object[]> entry : expected.entrySet()) {
        Row row = rows.next();
        assertEquals((long) entry.getKey(), row.getKey());
        for (int i = 0; i < 12; i++) {
          int column = header.indexOf(new Field(paths.get(i), types.get(i)));
          Object value = row.getValue(column);
          if (value instanceof byte[])
            assertArrayEquals((byte[]) entry.getValue()[i], (byte[]) value);
          else assertEquals(entry.getValue()[i], value);
        }
      }
      assertFalse(rows.hasNext());
    }
  }

  @TestTemplate
  public void partialWideScanCannotPublishIncompleteOrMaskedProjections() throws Exception {
    DataTarget single = new DataTarget(null, Collections.singletonList("a.x"), null);
    try (OneTierDB db = open()) {
      db.insert(data(1L, 2L, 3L, 4L));
      try (RowStream cancelled = db.query(ALL, null)) {
        assertEquals(1L, cancelled.next().getKey());
      }
      assertEquals(Arrays.asList(1L, 2L, 3L, 4L), keys(db.query(single, null)));
      db.clearCache();
      try (RowStream old = db.query(single, null)) {
        db.delete(single.withFilter(new KeyFilter(Op.E, 2L)));
        assertEquals(Arrays.asList(1L, 2L, 3L, 4L), keys(db.query(ALL, null)));
        assertEquals(Arrays.asList(1L, 3L, 4L), keys(db.query(single, null)));
        assertEquals(Arrays.asList(1L, 2L, 3L, 4L), keys(old));
      }
    }
  }

  @TestTemplate
  public void bufferedIndexPinsSurviveDeleteAndLaterWrites() throws Exception {
    FileLsmConfig buffered =
        new FileLsmConfig(
            ConfigFactory.parseString(
                "db.storage.fileFormat=" + config.format + "\ndb.memtable.timeout=1h"));
    try (OneTierDB db = new OneTierDB(unit, buffered, s -> {})) {
      db.insert(data(1L, 2L, 3L));
      try (RowStream before = db.query(ALL, null)) {
        db.delete(at(2));
        db.insert(data(3L, 4L));
        db.insert(data(5L));
        assertEquals(Arrays.asList(1L, 2L, 3L), keys(before));
      }
      assertEquals(Arrays.asList(1L, 3L, 4L, 5L), keys(db.query(ALL, null)));
      try (RowStream pending = db.query(ALL, AggregateType.COUNT)) {
        assertArrayEquals(new Object[] {4L, 4L}, pending.next().getValues());
      }
      db.flush();
      db.insert(data(1L, 2L));
      try (RowStream mixed = db.query(ALL, AggregateType.COUNT)) {
        assertArrayEquals(new Object[] {5L, 5L}, mixed.next().getValues());
      }
    }
  }

  @TestTemplate
  public void countUsesNonNullCellsInDisjointSegmentsAndMergesSharedEndpoints() throws Exception {
    try (OneTierDB db = open()) {
      db.insert(data(10L, 11L));
      db.insert(
          DataViewGenerator.genRowDataView(
              Collections.singletonList("a.x"),
              Collections.singletonList(Collections.singletonMap("owner", "a")),
              Collections.singletonList(DataType.LONG),
              Arrays.asList(2L, 3L),
              Arrays.asList(new Object[] {2L}, new Object[] {3L})));
      try (RowStream result = db.query(ALL, AggregateType.COUNT)) {
        assertEquals("count(a.x)", result.getHeader().getFields().get(0).getName());
        assertEquals("a", result.getHeader().getFields().get(0).getTags().get("owner"));
        assertArrayEquals(new Object[] {4L, 2L}, result.next().getValues());
        assertFalse(result.hasNext());
      }
      try (RowStream result =
          db.query(
              new DataTarget(null, Collections.singletonList("a.y"), null), AggregateType.COUNT)) {
        assertArrayEquals(new Object[] {2L}, result.next().getValues());
      }
      db.insert(data(3L, 7L));
      try (RowStream result = db.query(ALL, AggregateType.COUNT)) {
        assertArrayEquals(new Object[] {5L, 4L}, result.next().getValues());
      }
      try (RowStream result = db.query(at(2L), AggregateType.COUNT)) {
        assertArrayEquals(new Object[] {1L, 0L}, result.next().getValues());
      }
      db.delete(at(7L));
    }
    try (OneTierDB db = open();
        RowStream result = db.query(ALL, AggregateType.COUNT)) {
      assertArrayEquals(new Object[] {4L, 3L}, result.next().getValues());
    }
  }

  @TestTemplate
  public void reopenVerifiesSameLengthCorruptionEvenWithRestoredTimestamp() throws Exception {
    try (OneTierDB db = open()) {
      db.insert(data(1L, 2L));
      db.insert(data(3L, 4L));
      db.delete(at(3));
    }
    Manifest current = new ManifestStore(unit, stage -> {}).open(null);
    for (String name : current.files()) {
      Path file = unit.resolve(name);
      byte[] contents = Files.readAllBytes(file);
      java.nio.file.attribute.FileTime time = Files.getLastModifiedTime(file);
      contents[contents.length / 2] ^= 1;
      Files.write(file, contents);
      Files.setLastModifiedTime(file, time);
      assertThrows(IOException.class, this::open);
      assertThrows(IOException.class, () -> new FileLsmReadOnlyManager(unit));
      contents[contents.length / 2] ^= 1;
      Files.write(file, contents);
      Files.setLastModifiedTime(file, time);
    }
    try (OneTierDB db = open()) {
      assertEquals(Arrays.asList(1L, 2L, 4L), keys(db.query(ALL, null)));
    }
  }

  @TestTemplate
  public void tinyRunsShareOneDirectoryAndDrainAfterTheThreshold() throws Exception {
    try (OneTierDB db = open()) {
      for (long i = 0; i < 16; i++) db.insert(data(i));
    }
    Manifest current = new ManifestStore(unit, stage -> {}).open(null);
    assertEquals(2, current.segments.size());
    Set<Path> directories = new HashSet<>();
    for (String file : current.files()) directories.add(unit.resolve(file).getParent());
    assertEquals(1, directories.size());
    assertTrue(Files.isRegularFile(unit.resolve("MANIFEST.previous")));
    try (OneTierDB db = open();
        RowStream rows = db.query(ALL, null)) {
      for (long i = 0; i < 16; i++) assertEquals(i, rows.next().getKey());
      assertFalse(rows.hasNext());
    }
  }

  @TestTemplate
  public void projectionRespectsOpenAndDisjointBoundsAcrossCacheHits() throws Exception {
    try (OneTierDB db = open()) {
      db.insert(data(-3L, 1L, 2L, 3L, 4L, 5L));
      DataTarget single = new DataTarget(null, Collections.singletonList("a.x"), null);
      assertEquals(Arrays.asList(-3L, 1L, 2L, 3L, 4L, 5L), keys(db.query(single, null)));
      Filter bounded =
          new AndFilter(Arrays.asList(new KeyFilter(Op.G, 1L), new KeyFilter(Op.LE, 4L)));
      assertEquals(Arrays.asList(2L, 3L, 4L), keys(db.query(single.withFilter(bounded), null)));
      Filter either =
          new OrFilter(Arrays.asList(new KeyFilter(Op.L, 1L), new KeyFilter(Op.GE, 5L)));
      assertEquals(Arrays.asList(-3L, 5L), keys(db.query(single.withFilter(either), null)));
      db.delete(at(3L));
      assertEquals(Arrays.asList(2L, 4L), keys(db.query(single.withFilter(bounded), null)));
    }
  }

  @TestTemplate
  public void failuresDoNotAcknowledgeOrDiscardWrites() throws Exception {
    for (ManifestStore.Stage point : ManifestStore.Stage.values()) {
      unit = dir.resolve("iginx_" + point);
      AtomicBoolean fail = new AtomicBoolean(true);
      OneTierDB db =
          new OneTierDB(
              unit,
              config,
              s -> {
                if (s == point && fail.get()) throw new IOException("injected");
              });
      assertThrows(IOException.class, () -> db.insert(data(10L, 20L, 30L, 40L)));
      assertThrows(IOException.class, () -> db.delete(at(30)));
      assertThrows(IOException.class, db::flush);
      assertThrows(IOException.class, db::close);
      try (FileLsmReadOnlyManager reader = new FileLsmReadOnlyManager(unit)) {
        assertTrue(keys(reader.query(ALL, null)).isEmpty());
      }
      fail.set(false);
      db.close();
      try (OneTierDB recovered = open()) {
        assertEquals(Arrays.asList(10L, 20L, 30L, 40L), keys(recovered.query(ALL, null)));
      }
    }
  }

  @TestTemplate
  public void idleCheckpointAndMemoryDelete() throws Exception {
    FileLsmConfig async =
        new FileLsmConfig(
            ConfigFactory.parseString(
                "db.storage.fileFormat=" + config.format + "\ndb.memtable.timeout=1h"));
    try (OneTierDB db = new OneTierDB(unit, async, s -> {})) {
      db.insert(data(10L, 20L, 30L));
      RowStream pinned = db.query(ALL, null);
      db.delete(at(20));
      assertEquals(Arrays.asList(10L, 20L, 30L), keys(pinned));
      assertEquals(Arrays.asList(10L, 30L), keys(db.query(ALL, null)));
      db.flush();
      byte[] manifest = Files.readAllBytes(unit.resolve("MANIFEST"));
      db.flush();
      assertArrayEquals(manifest, Files.readAllBytes(unit.resolve("MANIFEST")));
    }
    try (OneTierDB db = open()) {
      assertEquals(Arrays.asList(10L, 30L), keys(db.query(ALL, null)));
    }
  }

  @TestTemplate
  public void corruptAndLegacyUnitsAreRejected() throws Exception {
    Files.createDirectories(unit.resolve("tables"));
    assertThrows(IOException.class, this::open);
    assertFalse(Files.exists(unit.resolve("LAYOUT")));
    unit = dir.resolve("iginx_b");
    try (OneTierDB db = open()) {
      db.insert(data(1L));
    }
    Files.write(unit.resolve("MANIFEST"), new byte[] {1, 2, 3});
    assertThrows(IOException.class, this::open);
    assertThrows(IOException.class, () -> new FileLsmReadOnlyManager(unit));
  }

  @TestTemplate
  public void compactionKeepsPinnedSegmentsAndWriterOwnership() throws Exception {
    try (OneTierDB db = open()) {
      assertThrows(IOException.class, this::open);
      db.insert(data(1L, 30L));
      try (RowStream original = db.query(ALL, null)) {
        for (long k = 2; k <= 18; k++) db.insert(data(k, 30L));
        db.delete(at(2));
        assertEquals(Arrays.asList(1L, 30L), keys(original));
      }
      try (RowStream cancelled = db.query(ALL, null)) {
        assertEquals(1, cancelled.next().getKey());
        Thread.currentThread().interrupt();
        try {
          assertThrows(
              cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException.class,
              cancelled::hasNext);
        } finally {
          Thread.interrupted();
        }
        assertFalse(cancelled.hasNext());
      }
    }
    try (OneTierDB db = open()) {
      List<Long> expected = new ArrayList<>();
      for (long k = 1; k <= 18; k++) if (k != 2) expected.add(k);
      expected.add(30L);
      assertEquals(expected, keys(db.query(ALL, null)));
    }
  }

  @TestTemplate
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void flushAndCloseWithConcurrentSnapshot() throws Exception {
    FileLsmConfig buffered =
        new FileLsmConfig(
            ConfigFactory.parseString(
                "db.storage.fileFormat=" + config.format + "\ndb.memtable.timeout=1h"));
    CountDownLatch publishing = new CountDownLatch(1), resume = new CountDownLatch(1);
    ExecutorService pool = Executors.newFixedThreadPool(3);
    try (OneTierDB db =
        new OneTierDB(
            unit,
            buffered,
            stage -> {
              if (stage == ManifestStore.Stage.PUBLISH) {
                publishing.countDown();
                try {
                  if (!resume.await(10, TimeUnit.SECONDS))
                    throw new IOException("publication timeout");
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new IOException(e);
                }
              }
            })) {
      db.insert(data(1L, 2L));
      Future<?> first =
          pool.submit(
              () -> {
                db.flush();
                return null;
              });
      assertTrue(publishing.await(10, TimeUnit.SECONDS));
      try (RowStream snapshot = db.query(ALL, null)) {
        Future<?> second =
            pool.submit(
                () -> {
                  db.flush();
                  return null;
                });
        Future<?> close =
            pool.submit(
                () -> {
                  db.close();
                  return null;
                });
        resume.countDown();
        first.get();
        second.get();
        close.get();
        assertEquals(Arrays.asList(1L, 2L), keys(snapshot));
      }
    } finally {
      resume.countDown();
      pool.shutdownNow();
    }
    try (OneTierDB db = open()) {
      assertEquals(Arrays.asList(1L, 2L), keys(db.query(ALL, null)));
    }
  }

  @TestTemplate
  public void failedDeleteLeavesPriorGenerationReadable() throws Exception {
    AtomicBoolean fault = new AtomicBoolean(false);
    try (OneTierDB db =
        new OneTierDB(
            unit,
            config,
            stage -> {
              if (fault.get() && stage == ManifestStore.Stage.PUBLISH)
                throw new IOException("publish fault");
            })) {
      db.insert(data(10L, 20L, 30L));
      fault.set(true);
      assertThrows(IOException.class, () -> db.delete(at(20)));
      assertEquals(Arrays.asList(10L, 20L, 30L), keys(db.query(ALL, null)));
      fault.set(false);
      db.delete(at(20));
    }
    try (OneTierDB db = open()) {
      assertEquals(Arrays.asList(10L, 30L), keys(db.query(ALL, null)));
    }
  }

  private static DataView series(long key, long value) {
    return DataViewGenerator.genRowDataView(
        Collections.singletonList("series"),
        null,
        Collections.singletonList(DataType.LONG),
        Collections.singletonList(key),
        Collections.singletonList(new Object[] {value}));
  }

  @TestTemplate
  public void recoveryKeepsBothGenerationsAndUnrelatedFiles() throws Exception {
    try (OneTierDB db = open()) {
      db.insert(data(1L));
      db.insert(data(2L));
      db.delete(at(1));
    }
    Manifest current = new ManifestStore(unit, stage -> {}).open(null);
    Path data = unit.resolve(current.segments.get(0).data.name);
    byte[] saved = Files.readAllBytes(unit.resolve("MANIFEST.previous"));
    Manifest old = ManifestStore.JSON.readValue(saved, 8, saved.length - 8, Manifest.class);
    Set<String> prior = old.files();
    prior.removeAll(current.files());
    assertEquals(1, prior.size());
    Path previousData = unit.resolve(prior.iterator().next());
    String suffix = "." + config.format.extension;
    Path orphan =
        Files.copy(
            data,
            data.resolveSibling("d1-" + UUID.randomUUID().toString().replace("-", "") + suffix));
    Path foreign = Files.copy(data, data.resolveSibling("unrelated" + suffix));
    try (FileLsmReadOnlyManager reader = new FileLsmReadOnlyManager(unit)) {
      assertEquals(Collections.singletonList(2L), keys(reader.query(ALL, null)));
      assertTrue(Files.exists(orphan));
    }
    try (OneTierDB db = open()) {
      assertTrue(Files.isRegularFile(previousData));
      db.insert(data(3L));
      assertFalse(Files.exists(orphan));
      assertTrue(Files.exists(foreign));
      assertTrue(Files.isRegularFile(data));
      assertTrue(Files.isRegularFile(unit.resolve("MANIFEST.previous")));
      assertEquals(Arrays.asList(2L, 3L), keys(db.query(ALL, null)));
    }
  }

  @TestTemplate
  public void snapshotStaysPinnedAcrossWriterReopen() throws Exception {
    RowStream pinned;
    try (OneTierDB db = open()) {
      db.insert(data(1L, 3L));
      pinned = db.query(ALL, null);
      db.delete(ALL);
      db.insert(data(8L));
    }
    try (OneTierDB db = open()) {
      db.insert(data(9L));
      assertEquals(Arrays.asList(1L, 3L), keys(pinned));
      assertEquals(Arrays.asList(8L, 9L), keys(db.query(ALL, null)));
    } finally {
      pinned.close();
    }
  }

  @TestTemplate
  public void parallelOpenRejectsCorruptSegmentAndReleasesWriter() throws Exception {
    try (OneTierDB db = open()) {
      for (long i = 0; i < 8; i++) db.insert(data(i));
    }
    Manifest m = new ManifestStore(unit, stage -> {}).open(null);
    Path file = unit.resolve(m.segments.get(5).data.name);
    byte[] original = Files.readAllBytes(file);
    byte[] broken = original.clone();
    broken[broken.length / 2] ^= 1;
    Files.write(file, broken);
    assertThrows(IOException.class, this::open);
    Files.write(file, original);
    try (OneTierDB db = open()) {
      assertEquals(8, keys(db.query(ALL, null)).size());
    }
  }

  @TestTemplate
  public void rangeDeletesClipToPhysicalSegmentWithoutFillingHolesAcrossRequests()
      throws Exception {
    try (OneTierDB db = open()) {
      db.insert(data(Long.MIN_VALUE, -6L, -3L, 0L, 3L, 9L, Long.MAX_VALUE));
      DataTarget low = ALL.withFilter(new KeyFilter(Op.L, 0L));
      try (RowStream snapshot = db.query(ALL, null)) {
        db.delete(low);
        db.delete(low);
        assertEquals(Long.MIN_VALUE, snapshot.next().getKey());
      }
      Manifest m = new ManifestStore(unit, stage -> {}).open(null);
      assertEquals(1, m.segments.get(0).tombstones.size());
      assertEquals(44L, m.segments.get(0).tombstones.get(0).size);
      db.clearCache();
      db.delete(
          ALL.withFilter(
              new OrFilter(Arrays.asList(new KeyFilter(Op.E, 0L), new KeyFilter(Op.G, 3L)))));
      db.insert(data(-3L, Long.MAX_VALUE));
    }
    try (OneTierDB db = open()) {
      assertEquals(Arrays.asList(-3L, 3L, Long.MAX_VALUE), keys(db.query(ALL, null)));
      try (RowStream rows = db.query(ALL, AggregateType.COUNT)) {
        assertArrayEquals(new Object[] {3L, 3L}, rows.next().getValues());
      }
    }
  }

  @TestTemplate
  public void adjacentRunsKeepShuffledKeysDisjointAndOverwritesOrdered() throws Exception {
    List<Long> expected = new ArrayList<>();
    for (long k = 0; k < 64; k++) expected.add(k);
    List<Long> order = new ArrayList<>(expected);
    Collections.shuffle(order, new Random(729));
    try (OneTierDB db = open()) {
      for (Long k : order) db.insert(data(k));
    }
    Manifest m = new ManifestStore(unit, stage -> {}).open(null);
    m.segments.sort(Comparator.comparingLong(s -> s.first));
    for (int i = 1; i < m.segments.size(); i++)
      assertTrue(m.segments.get(i - 1).last < m.segments.get(i).first);
    try (OneTierDB db = open()) {
      assertEquals(expected, keys(db.query(ALL, null)));
      try (RowStream rows = db.query(ALL, AggregateType.COUNT)) {
        assertArrayEquals(new Object[] {64L, 64L}, rows.next().getValues());
      }
    }
    unit = dir.resolve("iginx_overlap");
    try (OneTierDB db = open()) {
      for (long k = 0; k < 48; k++) db.insert(series(k % 3, k));
    }
    try (OneTierDB db = open();
        RowStream rows = db.query(ALL, null)) {
      for (long k = 0; k < 3; k++) {
        Row row = rows.next();
        assertEquals(k, row.getKey());
        assertEquals(45L + k, row.getValues()[0]);
      }
      assertFalse(rows.hasNext());
    }
  }

  @TestTemplate
  public void boundedCloseConsolidatesFragmentedMicroBatchesWithoutDroppingPrevious()
      throws Exception {
    try (OneTierDB db = open()) {
      for (long k = 0; k < 8; k++) db.insert(series(k, k));
    }
    Manifest m = new ManifestStore(unit, stage -> {}).open(null);
    assertEquals(1, m.segments.size());
    assertEquals(8, m.segments.get(0).rows);
    byte[] encoded = Files.readAllBytes(unit.resolve("MANIFEST.previous"));
    Manifest old = ManifestStore.JSON.readValue(encoded, 8, encoded.length - 8, Manifest.class);
    assertEquals(8, old.segments.size());
    for (String ref : old.files()) assertTrue(Files.isRegularFile(unit.resolve(ref)));
  }

  @TestTemplate
  public void sparseDeletesCountOnlyFreshCellsAcrossOverlappingRequests() throws Exception {
    try (OneTierDB db = open()) {
      db.insert(
          DataViewGenerator.genRowDataView(
              Arrays.asList("a", "b"),
              null,
              Arrays.asList(DataType.LONG, DataType.LONG),
              Arrays.asList(1L, 3L, 5L, 7L, 9L, 11L),
              Arrays.asList(
                  new Object[] {1L, null},
                  new Object[] {null, 3L},
                  new Object[] {5L, 5L},
                  new Object[] {7L, null},
                  new Object[] {9L, 9L},
                  new Object[] {11L, 11L})));
      DataTarget onlyA =
          new DataTarget(new KeyFilter(Op.L, 7L), Collections.singletonList("a"), null);
      db.delete(onlyA);
      db.clearCache();
      db.delete(
          onlyA.withFilter(
              new AndFilter(Arrays.asList(new KeyFilter(Op.G, 3L), new KeyFilter(Op.L, 9L)))));
      try (RowStream rows = db.query(ALL, AggregateType.COUNT)) {
        assertArrayEquals(new Object[] {2L, 4L}, rows.next().getValues());
      }
      db.insert(
          DataViewGenerator.genRowDataView(
              Collections.singletonList("a"),
              null,
              Collections.singletonList(DataType.LONG),
              Collections.singletonList(5L),
              Collections.singletonList(new Object[] {55L})));
    }
    try (OneTierDB db = open()) {
      assertEquals(Arrays.asList(3L, 5L, 9L, 11L), keys(db.query(ALL, null)));
      try (RowStream rows = db.query(at(5), null)) {
        assertArrayEquals(new Object[] {55L, 5L}, rows.next().getValues());
      }
      try (RowStream rows = db.query(ALL, AggregateType.COUNT)) {
        assertArrayEquals(new Object[] {3L, 4L}, rows.next().getValues());
      }
    }
  }

  @TestTemplate
  public void closeDoesNotFoldIndependentColumnsOrRewriteIdleUnits() throws Exception {
    try (OneTierDB db = open()) {
      for (long k = 0; k < 8; k++)
        db.insert(
            DataViewGenerator.genRowDataView(
                Collections.singletonList("v" + k),
                null,
                Collections.singletonList(DataType.LONG),
                Collections.singletonList(k),
                Collections.singletonList(new Object[] {k})));
    }
    Manifest m = new ManifestStore(unit, stage -> {}).open(null);
    assertEquals(8, m.segments.size());
    byte[] encoded = Files.readAllBytes(unit.resolve("MANIFEST"));
    try (OneTierDB db = open()) {
      assertEquals(8, keys(db.query(ALL, null)).size());
    }
    assertArrayEquals(encoded, Files.readAllBytes(unit.resolve("MANIFEST")));
  }

  @TestTemplate
  @Timeout(value = 120, threadMode = SEPARATE_THREAD)
  public void boundedCloseDrainsMicroBatchesQueuedBehindFirstMerge() throws Exception {
    CountDownLatch started = new CountDownLatch(1), resume = new CountDownLatch(1);
    try (OneTierDB db =
        new OneTierDB(
            unit,
            config,
            stage -> {
              if (stage == ManifestStore.Stage.WRITE
                  && Thread.currentThread().getName().equals("FileLsm compaction")) {
                started.countDown();
                try {
                  if (!resume.await(45, TimeUnit.SECONDS))
                    throw new IOException("Timed out waiting for foreground appends");
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new InterruptedIOException();
                }
              }
            })) {
      try {
        for (long k = 0; k < 16; k++) db.insert(series(k, k));
        assertTrue(started.await(20, TimeUnit.SECONDS));
        for (long k = 16; k < 64; k++) db.insert(series(k, k));
      } finally {
        resume.countDown();
      }
    }
    Manifest m = new ManifestStore(unit, stage -> {}).open(null);
    assertEquals(1, m.segments.size());
    try (OneTierDB db = open();
        RowStream rows = db.query(ALL, null)) {
      for (long k = 0; k < 64; k++) {
        Row row = rows.next();
        assertEquals(k, row.getKey());
        assertEquals(k, row.getValues()[0]);
      }
      assertFalse(rows.hasNext());
    }
  }

  /** Holds one commit at a time, so that other inserts queue behind it in a known order. */
  private final class BlockedCommit implements Closeable {
    final Semaphore reached = new Semaphore(0), resume = new Semaphore(0);
    volatile Thread committer;
    final AtomicBoolean armed = new AtomicBoolean(true), fail = new AtomicBoolean();
    final ExecutorService clients = Executors.newCachedThreadPool();
    final OneTierDB db;
    final List<Thread> threads = new CopyOnWriteArrayList<>();

    BlockedCommit() throws IOException {
      db =
          new OneTierDB(
              unit,
              config,
              stage -> {
                if (stage != ManifestStore.Stage.WRITE) return;
                if (armed.compareAndSet(true, false)) {
                  committer = Thread.currentThread();
                  reached.release();
                  try {
                    if (!resume.tryAcquire(30, TimeUnit.SECONDS))
                      throw new IOException("Not resumed");
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new InterruptedIOException("cancelled");
                  }
                }
                if (fail.get()) throw new IOException("injected");
              });
    }

    Future<?> first(DataView data) throws Exception {
      Future<?> result = submit(data);
      assertTrue(reached.tryAcquire(20, TimeUnit.SECONDS));
      return result;
    }

    /** Returns once the insert waits for the running commit, so arrival order is fixed. */
    Future<?> queued(DataView data) throws Exception {
      int before = threads.size();
      Future<?> result = submit(data);
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
      while (threads.size() == before || threads.get(before).getState() != Thread.State.WAITING) {
        assertTrue(System.nanoTime() < deadline, "Insert did not queue");
        Thread.sleep(1);
      }
      return result;
    }

    private Future<?> submit(DataView data) {
      return clients.submit(
          () -> {
            threads.add(Thread.currentThread());
            db.insert(data);
            return null;
          });
    }

    @Override
    public void close() throws IOException {
      resume.release();
      clients.shutdownNow();
      db.close();
    }
  }

  private static Throwable failure(Future<?> insert) throws Exception {
    return assertThrows(ExecutionException.class, () -> insert.get(30, TimeUnit.SECONDS))
        .getCause();
  }

  @TestTemplate
  @Timeout(value = 120, threadMode = SEPARATE_THREAD)
  public void concurrentInsertsShareOneCommitInArrivalOrder() throws Exception {
    try (BlockedCommit blocked = new BlockedCommit()) {
      List<Future<?>> inserts = new ArrayList<>();
      inserts.add(blocked.first(series(0, 0)));
      for (long k = 1; k < 9; k++) inserts.add(blocked.queued(series(k, k)));
      // The last writer of a key wins, exactly as if the inserts had committed one by one.
      inserts.add(blocked.queued(series(1, 100)));
      blocked.resume.release();
      for (Future<?> insert : inserts) insert.get(30, TimeUnit.SECONDS);
      // Everything above is acknowledged, so it is committed before the writer closes.
      Manifest m = new ManifestStore(unit, stage -> {}).open(null);
      assertEquals(2, m.segments.size());
      assertEquals(9, m.segments.get(0).rows + m.segments.get(1).rows);
    }
    try (OneTierDB db = open();
        RowStream rows = db.query(ALL, null)) {
      for (long k = 0; k < 9; k++) {
        Row row = rows.next();
        assertEquals(k, row.getKey());
        assertEquals(k == 1 ? 100L : k, row.getValues()[0]);
      }
      assertFalse(rows.hasNext());
    }
  }

  @TestTemplate
  @Timeout(value = 120, threadMode = SEPARATE_THREAD)
  public void rejectedInsertDoesNotFailTheCommitItShares() throws Exception {
    DataView conflict =
        DataViewGenerator.genRowDataView(
            Collections.singletonList("series"),
            null,
            Collections.singletonList(DataType.BINARY),
            Collections.singletonList(2L),
            Collections.singletonList(new Object[] {new byte[] {1}}));
    try (BlockedCommit blocked = new BlockedCommit()) {
      Future<?> first = blocked.first(series(0, 0));
      Future<?> before = blocked.queued(series(1, 1));
      Future<?> rejected = blocked.queued(conflict);
      Future<?> after = blocked.queued(series(3, 3));
      blocked.resume.release();
      for (Future<?> insert : Arrays.asList(first, before, after)) insert.get(30, TimeUnit.SECONDS);
      assertTrue(failure(rejected).getMessage().contains("Type conflict"));
    }
    try (OneTierDB db = open()) {
      assertEquals(Arrays.asList(0L, 1L, 3L), keys(db.query(ALL, null)));
    }
  }

  @TestTemplate
  @Timeout(value = 120, threadMode = SEPARATE_THREAD)
  public void failedSharedCommitIsReportedToEveryCallerAndKeepsTheRows() throws Exception {
    try (BlockedCommit blocked = new BlockedCommit()) {
      blocked.fail.set(true);
      List<Future<?>> inserts = new ArrayList<>();
      inserts.add(blocked.first(series(0, 0)));
      for (long k = 1; k < 4; k++) inserts.add(blocked.queued(series(k, k)));
      blocked.resume.release();
      for (Future<?> insert : inserts) assertTrue(failure(insert) instanceof IOException);
      assertTrue(new ManifestStore(unit, stage -> {}).open(null).segments.isEmpty());
      blocked.fail.set(false);
      blocked.db.insert(series(9, 9));
    }
    try (OneTierDB db = open()) {
      List<Long> stored = keys(db.query(ALL, null));
      // The first commit failed with key 0 in memory. Later callers failed before being applied.
      assertEquals(Arrays.asList(0L, 9L), stored);
    }
  }

  @TestTemplate
  @Timeout(value = 120, threadMode = SEPARATE_THREAD)
  public void cancellingTheCommittingThreadDoesNotFailTheOthers() throws Exception {
    try (BlockedCommit blocked = new BlockedCommit()) {
      Future<?> cancelled = blocked.first(series(0, 0));
      Future<?> second = blocked.queued(series(1, 1));
      Future<?> third = blocked.queued(series(2, 2));
      blocked.threads.get(0).interrupt();
      assertTrue(failure(cancelled) instanceof IOException);
      second.get(30, TimeUnit.SECONDS);
      third.get(30, TimeUnit.SECONDS);
    }
    try (OneTierDB db = open()) {
      // As before, rows of a cancelled insert stay in memory and the next writer commits them.
      assertEquals(Arrays.asList(0L, 1L, 2L), keys(db.query(ALL, null)));
    }
  }

  @TestTemplate
  @Timeout(value = 120, threadMode = SEPARATE_THREAD)
  public void cancellingTheThreadThatCommitsForOthersHandsTheirRowsOver() throws Exception {
    try (BlockedCommit blocked = new BlockedCommit()) {
      Future<?> first = blocked.first(series(0, 0));
      List<Future<?>> others = new ArrayList<>();
      for (long k = 1; k < 6; k++) others.add(blocked.queued(series(k, k)));
      // Hold the shared commit as well, then cancel whichever caller runs it.
      blocked.armed.set(true);
      blocked.resume.release();
      first.get(30, TimeUnit.SECONDS);
      assertTrue(blocked.reached.tryAcquire(20, TimeUnit.SECONDS));
      blocked.committer.interrupt();
      int cancelled = 0;
      for (Future<?> insert : others) {
        try {
          insert.get(30, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
          cancelled++;
        }
      }
      assertEquals(1, cancelled);
    }
    try (OneTierDB db = open()) {
      assertEquals(Arrays.asList(0L, 1L, 2L, 3L, 4L, 5L), keys(db.query(ALL, null)));
    }
  }

  @TestTemplate
  @Timeout(value = 120, threadMode = SEPARATE_THREAD)
  public void queuedInsertCanBeWithdrawnBeforeItsCommitStarts() throws Exception {
    try (BlockedCommit blocked = new BlockedCommit()) {
      Future<?> first = blocked.first(series(0, 0));
      Future<?> withdrawn = blocked.queued(series(1, 1));
      Future<?> kept = blocked.queued(series(2, 2));
      blocked.threads.get(1).interrupt();
      assertTrue(failure(withdrawn) instanceof InterruptedIOException);
      blocked.resume.release();
      first.get(30, TimeUnit.SECONDS);
      kept.get(30, TimeUnit.SECONDS);
    }
    try (OneTierDB db = open()) {
      assertEquals(Arrays.asList(0L, 2L), keys(db.query(ALL, null)));
    }
  }
}
