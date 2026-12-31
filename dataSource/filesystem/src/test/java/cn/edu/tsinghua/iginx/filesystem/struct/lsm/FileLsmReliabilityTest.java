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
public class FileLsmReliabilityTest {
  @TempDir Path dir;
  private final FileLsmConfig config;
  private Path unit;
  private static final DataTarget ALL = new DataTarget(null, null, null);

  public FileLsmReliabilityTest(FileLsmConfig.Format format) throws IOException {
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
  public void interruptedFlushCanResumeWithoutDuplicatingRows() throws Exception {
    try (OneTierDB db = new OneTierDB(unit, buffered(), s -> {})) {
      db.insert(data(10L, 20L));
      Thread.currentThread().interrupt();
      try {
        assertThrows(IOException.class, db::flush);
      } finally {
        assertTrue(Thread.interrupted());
      }
      db.flush();
      db.flush();
    }
    try (OneTierDB db = open()) {
      assertEquals(Arrays.asList(10L, 20L), keys(db.query(ALL, null)));
    }
  }

  private FileLsmConfig buffered() throws IOException {
    return new FileLsmConfig(
        ConfigFactory.parseString(
            "db.storage.fileFormat=" + config.format + "\ndb.memtable.timeout=1h"));
  }

  @TestTemplate
  public void hiddenPhysicalPositionsRemainHiddenWhenTheColumnReturns() throws Exception {
    try (OneTierDB db = new OneTierDB(unit, buffered(), s -> {})) {
      db.insert(data(10L, 20L, 30L, 40L));
      RowStream before = db.query(ALL, null);
      db.delete(new DataTarget(null, Collections.singletonList("a.x"), null));
      db.delete(at(20L));
      db.delete(at(40L));
      db.insert(data(30L));
      assertEquals(Arrays.asList(10L, 20L, 30L, 40L), keys(before));
      for (int pass = 0; pass < 2; pass++) {
        assertEquals(
            Collections.singletonList(30L),
            keys(db.query(new DataTarget(null, Collections.singletonList("a.x"), null), null)));
        assertEquals(Arrays.asList(10L, 30L), keys(db.query(ALL, null)));
        db.flush();
      }
    }
  }

  @TestTemplate
  public void sparseDeletesRemainBoundedAndPreserveSnapshots() throws Exception {
    Long[] input = new Long[5000];
    for (int i = 0; i < input.length; i++) input[i] = (long) i;
    List<Long> expected = new ArrayList<>();
    for (long k = 1; k < input.length; k += 2) expected.add(k);
    try (OneTierDB db = open()) {
      db.insert(data(input));
      RowStream pinned = db.query(ALL, null);
      for (int first = 0; first < input.length; first += 512) {
        List<Filter> filters = new ArrayList<>();
        for (int k = first; k < Math.min(first + 512, input.length); k += 2)
          filters.add(new KeyFilter(Op.E, k));
        DataTarget target = new DataTarget(new OrFilter(filters), null, null);
        db.delete(target);
        db.delete(target);
        if (first == 512) db.clearCache();
      }
      assertEquals(Arrays.asList(input), keys(pinned));
      assertEquals(expected, keys(db.query(ALL, null)));
      try (java.util.stream.Stream<Path> files = Files.walk(unit)) {
        long total = 0;
        for (Path path : (Iterable<Path>) files::iterator)
          if (path.toString().endsWith(".tombstone")) total += Files.size(path);
        // Includes the prior manifest and all deltas. Reject quadratic tombstone growth.
        assertTrue(total > 0 && total < 256 * 1024, "tombstone bytes=" + total);
      }
    }
    try (OneTierDB db = open()) {
      assertEquals(expected, keys(db.query(ALL, null)));
      db.delete(ALL);
      assertTrue(keys(db.query(ALL, null)).isEmpty());
    }
  }

  @TestTemplate
  public void corruptDeltaAfterEvictionCannotReviveDeletedRows() throws Exception {
    try (OneTierDB db = open()) {
      db.insert(data(10L, 20L, 30L, 40L));
      db.delete(at(20));
      db.clearCache();
      try (java.util.stream.Stream<Path> files = Files.walk(unit)) {
        Path delta = files.filter(p -> p.toString().endsWith(".tombstone")).findFirst().get();
        byte[] saved = Files.readAllBytes(delta);
        Files.write(delta, new byte[] {0});
        try {
          assertThrows(IOException.class, () -> db.delete(at(30)));
        } finally {
          Files.write(delta, saved);
        }
      }
      db.delete(at(30));
      assertEquals(Arrays.asList(10L, 40L), keys(db.query(ALL, null)));
    }
  }

  @TestTemplate
  @Timeout(value = 90, threadMode = SEPARATE_THREAD)
  public void concurrentReadersDuringSealAndDeletes() throws Exception {
    CountDownLatch reached = new CountDownLatch(1), resume = new CountDownLatch(1);
    AtomicBoolean once = new AtomicBoolean();
    ExecutorService pool = Executors.newFixedThreadPool(3);
    try (OneTierDB db =
        new OneTierDB(
            unit,
            buffered(),
            stage -> {
              if (stage == ManifestStore.Stage.PUBLISH && once.compareAndSet(false, true)) {
                reached.countDown();
                try {
                  if (!resume.await(30, TimeUnit.SECONDS)) throw new IOException("publish timeout");
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new IOException(e);
                }
              }
            })) {
      db.insert(data(10L, 20L, 30L, 40L));
      Future<?> first =
          pool.submit(
              () -> {
                db.flush();
                return null;
              });
      assertTrue(reached.await(30, TimeUnit.SECONDS));
      RowStream pinned = db.query(ALL, null);
      Future<?> second =
          pool.submit(
              () -> {
                db.flush();
                return null;
              });
      Future<?> deletion =
          pool.submit(
              () -> {
                db.delete(at(20L));
                return null;
              });
      try {
        assertEquals(Arrays.asList(10L, 20L, 30L, 40L), keys(db.query(ALL, null)));
      } finally {
        resume.countDown();
      }
      for (Future<?> f : Arrays.asList(first, second, deletion)) f.get(30, TimeUnit.SECONDS);
      assertEquals(Arrays.asList(10L, 20L, 30L, 40L), keys(pinned));
      assertEquals(Arrays.asList(10L, 30L, 40L), keys(db.query(ALL, null)));
    } finally {
      resume.countDown();
      pool.shutdownNow();
    }
  }

  @TestTemplate
  public void projectedPointLookupUsesSnapshotSpecificDeletes() throws Exception {
    DataTarget target =
        new DataTarget(new KeyFilter(Op.E, 20L), Collections.singletonList("a.x"), null);
    try (OneTierDB db = open()) {
      db.insert(data(10L, 20L, 40L));
      assertEquals(Collections.singletonList(20L), keys(db.query(target, null)));
      RowStream pinned = db.query(target, null);
      db.delete(target);
      assertTrue(keys(db.query(target, null)).isEmpty());
      assertEquals(Collections.singletonList(20L), keys(pinned));
      assertEquals(Collections.singletonList(20L), keys(db.query(at(20), null)));
      db.clearCache();
      assertTrue(keys(db.query(target, null)).isEmpty());
      db.insert(data(20L));
      assertEquals(Collections.singletonList(20L), keys(db.query(target, null)));
      assertTrue(keys(db.query(target.withFilter(new KeyFilter(Op.E, 30L)), null)).isEmpty());
    }
  }

  @TestTemplate
  @Timeout(value = 60, threadMode = SEPARATE_THREAD)
  public void failedMergePublicationOnlyDiscardsTheUncommittedOutput() throws Exception {
    AtomicBoolean failed = new AtomicBoolean();
    try (OneTierDB db =
        new OneTierDB(
            unit,
            config,
            stage -> {
              if (stage == ManifestStore.Stage.PUBLISH
                  && Thread.currentThread().getName().equals("FileLsm compaction")) {
                failed.set(true);
                throw new IOException("injected before merge publication");
              }
            })) {
      for (long k = 1; k <= 16; k++) db.insert(data(k));
    }
    assertTrue(failed.get());
    try (java.util.stream.Stream<Path> files = Files.walk(unit)) {
      assertEquals(
          16,
          files
              .filter(p -> p.toString().endsWith(".parquet") || p.toString().endsWith(".arrow"))
              .count());
    }
    try (OneTierDB db = open()) {
      List<Long> expected = new ArrayList<>();
      for (long k = 1; k <= 16; k++) expected.add(k);
      assertEquals(expected, keys(db.query(ALL, null)));
    }
  }

  @TestTemplate
  @Timeout(value = 120, threadMode = SEPARATE_THREAD)
  public void backgroundMergeDoesNotBlockFlushAndRejectsStaleDeletes() throws Exception {
    CountDownLatch writing = new CountDownLatch(1), resume = new CountDownLatch(1);
    ExecutorService foreground = Executors.newSingleThreadExecutor();
    try (OneTierDB db =
        new OneTierDB(
            unit,
            config,
            stage -> {
              if (stage == ManifestStore.Stage.WRITE
                  && Thread.currentThread().getName().equals("FileLsm compaction")) {
                writing.countDown();
                try {
                  if (!resume.await(45, TimeUnit.SECONDS))
                    throw new IOException("merge test timeout");
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new InterruptedIOException();
                }
              }
            })) {
      for (long k = 1; k <= 16; k++) db.insert(data(k));
      try (RowStream pinned = db.query(ALL, null)) {
        try {
          assertTrue(writing.await(20, TimeUnit.SECONDS));
          foreground
              .submit(
                  () -> {
                    db.insert(data(17L));
                    db.delete(at(1L));
                    return null;
                  })
              .get(12, TimeUnit.SECONDS);
          assertFalse(keys(db.query(ALL, null)).contains(1L));
          assertEquals(1L, pinned.next().getKey());
        } finally {
          resume.countDown();
        }
      }
      for (long k = 18; k <= 49; k++) db.insert(data(k));
    } finally {
      resume.countDown();
      foreground.shutdownNow();
    }
    List<Long> expected = new ArrayList<>();
    for (long k = 2; k <= 49; k++) expected.add(k);
    try (OneTierDB db = open()) {
      assertEquals(expected, keys(db.query(ALL, null)));
    }
    cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest.Manifest m =
        new ManifestStore(unit, stage -> {}).open(null);
    assertTrue(m.segments.size() < 16, "did not drain: " + m.segments.size());
    assertTrue(m.segments.size() > 1, "compaction rewrote the whole unit");
  }
}
