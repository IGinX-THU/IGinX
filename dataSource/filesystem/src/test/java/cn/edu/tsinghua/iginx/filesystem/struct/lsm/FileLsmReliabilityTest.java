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
          16, files.filter(p -> p.toString().endsWith("." + config.format.extension)).count());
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
  /** Counts manifest publications; the data files of a commit are synced before each of them. */
  private static final class Publications implements ManifestStore.Faults {
    final java.util.concurrent.atomic.AtomicInteger
        writes = new java.util.concurrent.atomic.AtomicInteger(),
        published = new java.util.concurrent.atomic.AtomicInteger();

    @Override
    public void check(ManifestStore.Stage stage) {
      if (stage == ManifestStore.Stage.PUBLISH) published.incrementAndGet();
      else writes.incrementAndGet();
    }
  }

  @TestTemplate
  public void deleteThatHidesNothingWritesNothing() throws Exception {
    Publications disk = new Publications();
    DataTarget otherColumn = new DataTarget(null, Collections.singletonList("b.*"), null);
    try (OneTierDB db = new OneTierDB(unit, config, disk)) {
      db.insert(data(10L, 20L));
      int published = disk.published.get(), writes = disk.writes.get();
      byte[] manifest = Files.readAllBytes(unit.resolve("MANIFEST"));
      db.delete(at(99L)); // no such key
      db.delete(otherColumn); // no such column
      db.delete(at(99L));
      assertEquals(published, disk.published.get());
      assertEquals(writes, disk.writes.get());
      assertArrayEquals(manifest, Files.readAllBytes(unit.resolve("MANIFEST")));

      db.delete(at(20L)); // hides a row: this one must be durable
      assertEquals(published + 1, disk.published.get());
      db.delete(at(20L)); // nothing left to hide
      assertEquals(published + 1, disk.published.get());

      // The sequence did not drift: later writes still commit and survive a restart.
      db.insert(data(30L));
      assertEquals(published + 2, disk.published.get());
      assertEquals(Arrays.asList(10L, 30L), keys(db.query(ALL, null)));
    }
    try (OneTierDB db = open()) {
      assertEquals(Arrays.asList(10L, 30L), keys(db.query(ALL, null)));
    }
  }

  @TestTemplate
  public void emptyDeleteLeavesBufferedRowsToTheNextFlush() throws Exception {
    Publications disk = new Publications();
    try (OneTierDB db = new OneTierDB(unit, buffered(), disk)) {
      db.insert(data(10L, 20L));
      db.delete(at(99L));
      assertEquals(0, disk.published.get());
      db.delete(at(20L)); // hides a buffered row
      assertEquals(1, disk.published.get());
      db.delete(at(99L));
      db.insert(data(30L));
      db.delete(at(99L));
      assertEquals(1, disk.published.get());
      assertEquals(Arrays.asList(10L, 30L), keys(db.query(ALL, null)));
    }
    try (OneTierDB db = open()) {
      assertEquals(Arrays.asList(10L, 30L), keys(db.query(ALL, null)));
    }
  }

  @TestTemplate
  public void emptyDeleteStillFailsOnAClosedUnit() throws Exception {
    OneTierDB db = open();
    db.insert(data(10L));
    db.close();
    assertThrows(IOException.class, () -> db.delete(at(99L)));
  }

  private static DataView wide(long firstKey, int rows, Random random) {
    List<Long> keys = new ArrayList<>();
    List<Object[]> values = new ArrayList<>();
    for (int i = 0; i < rows; i++) {
      keys.add(firstKey + i);
      byte[] text = new byte[16];
      random.nextBytes(text);
      values.add(new Object[] {random.nextLong(), text});
    }
    Map<String, String> tags = Collections.singletonMap("owner", "a");
    return DataViewGenerator.genRowDataView(
        Arrays.asList("a.x", "a.y"),
        Arrays.asList(tags, tags),
        Arrays.asList(DataType.LONG, DataType.BINARY),
        keys,
        values);
  }

  /** A wide batch and a one-row batch written in turn: every neighbour differs by far over 8x. */
  @TestTemplate
  @Timeout(value = 300, threadMode = SEPARATE_THREAD)
  public void segmentsOfVeryDifferentSizesStillMerge() throws Exception {
    int rounds = 100, rows = 4000;
    Random random = new Random(7);
    try (OneTierDB db = open()) {
      for (int round = 0; round < rounds; round++) {
        long base = round * 100000L;
        db.insert(wide(base, rows, random));
        db.insert(data(base + 50000));
      }
    }
    cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest.Manifest m =
        new ManifestStore(unit, stage -> {}).open(null);
    assertTrue(
        m.segments.size() < 64,
        "segments did not merge: " + m.segments.size() + " left of " + 2 * rounds);
    try (OneTierDB db = open()) {
      assertEquals(rounds * (rows + 1), keys(db.query(ALL, null)).size());
    }
  }
  /** A request past its deadline leaves the line for a shared commit instead of being served. */
  @TestTemplate
  @Timeout(value = 60, threadMode = SEPARATE_THREAD)
  public void insertPastItsDeadlineIsWithdrawnFromTheCommitQueue() throws Exception {
    CountDownLatch reached = new CountDownLatch(1), resume = new CountDownLatch(1);
    AtomicBoolean once = new AtomicBoolean();
    ExecutorService pool = Executors.newFixedThreadPool(2);
    FileLsmManager manager =
        new FileLsmManager(
            unit,
            config,
            stage -> {
              if (stage == ManifestStore.Stage.PUBLISH && once.compareAndSet(false, true)) {
                reached.countDown();
                try {
                  if (!resume.await(45, TimeUnit.SECONDS)) throw new IOException("test timeout");
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new InterruptedIOException();
                }
              }
            });
    try {
      Future<?> committing =
          pool.submit(
              () -> {
                manager.insert(data(10L));
                return null;
              });
      assertTrue(reached.await(30, TimeUnit.SECONDS));

      cn.edu.tsinghua.iginx.engine.shared.SqlControl request =
          new cn.edu.tsinghua.iginx.engine.shared.SqlControl(300);
      Future<Boolean> late =
          pool.submit(
              () -> {
                try (cn.edu.tsinghua.iginx.engine.shared.SqlControl.Scope ignored =
                    request.enter()) {
                  manager.insert(data(20L));
                  return false;
                } catch (InterruptedIOException withdrawn) {
                  // the pool thread goes back clean
                  return !Thread.currentThread().isInterrupted();
                }
              });
      // It fails at its deadline, while the commit it waited for is still running.
      assertTrue(late.get(20, TimeUnit.SECONDS));
      assertEquals(1, resume.getCount());

      resume.countDown();
      committing.get(30, TimeUnit.SECONDS);
      for (long key : new long[] {30L, 40L}) // both pool threads still serve inserts
      pool.submit(
                () -> {
                  manager.insert(data(key));
                  return null;
                })
            .get(30, TimeUnit.SECONDS);
      assertEquals(Arrays.asList(10L, 30L, 40L), keys(manager.query(ALL, null)));
    } finally {
      resume.countDown();
      pool.shutdownNow();
      manager.close();
    }
    try (OneTierDB db = open()) {
      assertEquals(Arrays.asList(10L, 30L, 40L), keys(db.query(ALL, null)));
    }
  }

  /**
   * An insert that a commit already took is not cut short by its deadline: its rows are written, it
   * returns as usual, and nobody is interrupted.
   */
  @TestTemplate
  @Timeout(value = 60, threadMode = SEPARATE_THREAD)
  public void insertThatACommitAlreadyTookRunsToItsEnd() throws Exception {
    CountDownLatch reached = new CountDownLatch(1), resume = new CountDownLatch(1);
    AtomicBoolean once = new AtomicBoolean();
    ExecutorService pool = Executors.newFixedThreadPool(2);
    FileLsmManager manager =
        new FileLsmManager(
            unit,
            config,
            stage -> {
              if (stage == ManifestStore.Stage.PUBLISH && once.compareAndSet(false, true)) {
                reached.countDown();
                try {
                  if (!resume.await(45, TimeUnit.SECONDS)) throw new IOException("test timeout");
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new InterruptedIOException();
                }
              }
            });
    try {
      cn.edu.tsinghua.iginx.engine.shared.SqlControl request =
          new cn.edu.tsinghua.iginx.engine.shared.SqlControl(200);
      Future<Boolean> committing =
          pool.submit(
              () -> {
                try (cn.edu.tsinghua.iginx.engine.shared.SqlControl.Scope ignored =
                    request.enter()) {
                  manager.insert(data(10L)); // nobody is committing: it commits itself
                }
                return !Thread.currentThread().isInterrupted();
              });
      assertTrue(reached.await(30, TimeUnit.SECONDS));
      Future<?> sharing =
          pool.submit(
              () -> {
                manager.insert(data(20L)); // waits for the commit above, without a deadline
                return null;
              });
      Thread.sleep(700); // the deadline of the first insert is long past
      assertNotNull(request.getCancellation());
      assertFalse(committing.isDone());
      resume.countDown();
      assertTrue(committing.get(30, TimeUnit.SECONDS));
      sharing.get(30, TimeUnit.SECONDS);
      assertEquals(Arrays.asList(10L, 20L), keys(manager.query(ALL, null)));
    } finally {
      resume.countDown();
      pool.shutdownNow();
      manager.close();
    }
    try (OneTierDB db = open()) {
      assertEquals(Arrays.asList(10L, 20L), keys(db.query(ALL, null)));
    }
  }

  /** An insert whose request was over before it began writes nothing either. */
  @TestTemplate
  @Timeout(value = 60, threadMode = SEPARATE_THREAD)
  public void insertOfARequestThatIsAlreadyOverWritesNothing() throws Exception {
    FileLsmManager manager = new FileLsmManager(unit, config);
    try {
      manager.insert(data(10L));
      cn.edu.tsinghua.iginx.engine.shared.SqlControl request =
          new cn.edu.tsinghua.iginx.engine.shared.SqlControl(60000);
      try (cn.edu.tsinghua.iginx.engine.shared.SqlControl.Scope ignored = request.enter()) {
        request.cancel("the client is gone");
        assertThrows(InterruptedIOException.class, () -> manager.insert(data(20L)));
        assertFalse(Thread.currentThread().isInterrupted());
      }
      manager.insert(data(30L));
      assertEquals(Arrays.asList(10L, 30L), keys(manager.query(ALL, null)));
    } finally {
      manager.close();
    }
  }

  /** Without a deadline nothing is registered and nothing can interrupt the insert. */
  @TestTemplate
  public void insertWithoutADeadlineIsUntouched() throws Exception {
    FileLsmManager manager = new FileLsmManager(unit, config);
    try {
      manager.insert(data(10L, 20L));
      assertFalse(Thread.currentThread().isInterrupted());
      assertEquals(Arrays.asList(10L, 20L), keys(manager.query(ALL, null)));
    } finally {
      manager.close();
    }
  }
}
