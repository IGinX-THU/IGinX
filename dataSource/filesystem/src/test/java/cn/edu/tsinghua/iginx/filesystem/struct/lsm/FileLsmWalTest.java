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

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.FileLsmConfig.WalSync;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.OneTierDB;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest.ManifestStore;
import cn.edu.tsinghua.iginx.filesystem.test.DataViewGenerator;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.typesafe.config.ConfigFactory;
import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.*;
import org.junit.*;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/** The buffer never flushes by itself here, so only the log can recover a row. */
@RunWith(Parameterized.class)
public class FileLsmWalTest {
  private static final DataTarget ALL = new DataTarget(null, null, null);

  @Parameterized.Parameters(name = "{0}")
  public static Object[] formats() {
    return FileLsmConfig.Format.values();
  }

  @Rule public TemporaryFolder dir = new TemporaryFolder();
  private final FileLsmConfig.Format format;
  private Path unit;
  private int crashes;

  public FileLsmWalTest(FileLsmConfig.Format format) {
    this.format = format;
  }

  @Before
  public void setup() throws IOException {
    unit = dir.newFolder("live").toPath().resolve("iginx_a");
  }

  private FileLsmConfig config(WalSync sync) throws IOException {
    return new FileLsmConfig(
        ConfigFactory.parseString(
            "db.memtable.timeout=1h\ndb.wal.interval=20ms\ndb.wal.sync="
                + sync
                + "\ndb.storage.fileFormat="
                + format));
  }

  private OneTierDB open(Path path, WalSync sync) throws IOException {
    return new OneTierDB(path, config(sync), stage -> {});
  }

  /** What a killed process leaves: the files as they are, without closing the writer. */
  private Path crash() throws IOException {
    Path copy = dir.newFolder("crash" + crashes++).toPath().resolve("iginx_a");
    try (Stream<Path> files = Files.walk(unit)) {
      for (Path file : files.collect(Collectors.toList()))
        if (!file.endsWith("LOCK")) Files.copy(file, copy.resolve(unit.relativize(file)));
    }
    return copy;
  }

  private static DataView row(long key, long value) {
    return DataViewGenerator.genRowDataView(
        Collections.singletonList("a.x"),
        null,
        Collections.singletonList(DataType.LONG),
        Collections.singletonList(key),
        Collections.singletonList(new Object[] {value}));
  }

  private static DataTarget at(long key) {
    return new DataTarget(new KeyFilter(Op.E, key), null, null);
  }

  private static Map<Long, Object> rows(OneTierDB db) throws Exception {
    Map<Long, Object> result = new TreeMap<>();
    try (RowStream rows = db.query(ALL, null)) {
      while (rows.hasNext()) {
        Row row = rows.next();
        assertNull(result.put(row.getKey(), row.getValues()[0]));
      }
    }
    return result;
  }

  private Map<Long, Object> recovered(Path copy, WalSync sync) throws Exception {
    Map<Long, Object> result;
    try (OneTierDB db = open(copy, sync)) {
      result = rows(db);
    }
    assertTrue(logs(copy).isEmpty());
    // Recovery committed the rows, so they do not depend on the log any more.
    try (OneTierDB db = open(copy, WalSync.OFF)) {
      assertEquals(result, rows(db));
    }
    return result;
  }

  private static Map<Long, Object> longs(long... pairs) {
    Map<Long, Object> result = new TreeMap<>();
    for (int i = 0; i < pairs.length; i += 2) result.put(pairs[i], pairs[i + 1]);
    return result;
  }

  private static List<Path> logs(Path unit) throws IOException {
    try (Stream<Path> files = Files.list(unit)) {
      return files
          .filter(f -> f.getFileName().toString().matches("wal.*\\.log"))
          .sorted()
          .collect(Collectors.toList());
    }
  }

  @Test
  public void acknowledgedInsertsSurviveACrashUnlessLoggingIsOff() throws Exception {
    for (WalSync sync : WalSync.values()) {
      unit = dir.newFolder("live_" + sync).toPath().resolve("iginx_a");
      try (OneTierDB db = open(unit, sync)) {
        db.insert(row(1, 10));
        db.insert(row(2, 20));
        db.insert(row(1, 11));
        Path copy = crash();
        assertEquals(
            sync == WalSync.OFF ? longs() : longs(1, 11, 2, 20), recovered(copy, WalSync.NONE));
        // Turning the log off later must not drop what an earlier writer acknowledged.
        assertEquals(
            sync == WalSync.OFF ? longs() : longs(1, 11, 2, 20), recovered(crash(), WalSync.OFF));
      }
      assertTrue(logs(unit).isEmpty());
      try (OneTierDB db = open(unit, sync)) {
        assertEquals(longs(1, 11, 2, 20), rows(db));
      }
    }
  }

  @Test
  public void everyTypeTagAndMissingCellIsRestored() throws Exception {
    Map<String, String> tags = new HashMap<>();
    tags.put("k", "值");
    tags.put("k2", "");
    DataView view =
        DataViewGenerator.genRowDataView(
            Arrays.asList("a", "b", "c", "d", "e", "f", "g", "h", "key"),
            Arrays.asList(tags, null, tags, null, null, null, null, null, null),
            Arrays.asList(
                DataType.BOOLEAN,
                DataType.INTEGER,
                DataType.LONG,
                DataType.FLOAT,
                DataType.DOUBLE,
                DataType.BINARY,
                DataType.BINARY,
                DataType.LONG,
                DataType.LONG),
            Arrays.asList(Long.MIN_VALUE, 0L, Long.MAX_VALUE),
            Arrays.asList(
                new Object[] {
                  true, -1, Long.MIN_VALUE, Float.NaN, -0.0, new byte[0], new byte[] {0, -1}, 1L, 2L
                },
                new Object[] {null, null, null, null, null, null, null, null, 3L},
                new Object[] {false, null, 5L, 1.5f, null, new byte[] {9}, null, 7L, null}));
    try (OneTierDB db = open(unit, WalSync.NONE)) {
      db.insert(view);
      try (OneTierDB copy = open(crash(), WalSync.NONE);
          RowStream expected = db.query(ALL, null);
          RowStream actual = copy.query(ALL, null)) {
        assertEquals(expected.getHeader(), actual.getHeader());
        for (int i = 0; i < 3; i++) {
          Row wanted = expected.next(), got = actual.next();
          assertEquals(wanted.getKey(), got.getKey());
          assertArrayEquals(wanted.getValues(), got.getValues());
        }
        assertFalse(expected.hasNext());
        assertFalse(actual.hasNext());
      }
    }
  }

  @Test
  public void deletesAndLaterInsertsKeepTheirOrder() throws Exception {
    try (OneTierDB db = open(unit, WalSync.NONE)) {
      for (long k = 0; k < 4; k++) db.insert(row(k, k));
      db.flush();
      for (long k = 4; k < 8; k++) db.insert(row(k, k));
      db.delete(at(1)); // Only on disk. The buffer and its log stay.
      assertEquals(
          longs(0, 0, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7), recovered(crash(), WalSync.NONE));
      db.delete(at(5)); // Buffered, so this is a checkpoint.
      assertEquals(longs(0, 0, 2, 2, 3, 3, 4, 4, 6, 6, 7, 7), recovered(crash(), WalSync.NONE));
      db.insert(row(5, 55));
      db.insert(row(1, 11));
      assertEquals(
          longs(0, 0, 1, 11, 2, 2, 3, 3, 4, 4, 5, 55, 6, 6, 7, 7),
          recovered(crash(), WalSync.NONE));
      db.delete(ALL);
      assertTrue(recovered(crash(), WalSync.NONE).isEmpty());
      // The column is gone, so it may come back with another type.
      db.insert(
          DataViewGenerator.genRowDataView(
              Collections.singletonList("a.x"),
              null,
              Collections.singletonList(DataType.INTEGER),
              Collections.singletonList(1L),
              Collections.singletonList(new Object[] {5})));
      assertEquals(Collections.singletonMap(1L, 5), recovered(crash(), WalSync.NONE));
    }
  }

  @Test
  public void coveredLogIsNeverReplayed() throws Exception {
    try (OneTierDB db = open(unit, WalSync.NONE)) {
      db.insert(row(1, 1));
      db.insert(row(2, 2));
      Path stale = logs(unit).get(0);
      byte[] content = Files.readAllBytes(stale);
      db.flush();
      db.delete(at(1));
      db.insert(row(3, 3));
      // As if deleting the old log had failed at the checkpoint.
      Files.write(stale, content);
      assertEquals(2, logs(unit).size());
      assertEquals(longs(2, 2, 3, 3), recovered(crash(), WalSync.NONE));
    }
  }

  @Test
  public void logAheadOfTheManifestCannotHideLaterWrites() throws Exception {
    try (OneTierDB db = open(unit, WalSync.NONE)) {
      db.insert(row(1, 1));
      db.flush();
      // A crash after creating the next log and before publishing its manifest.
      Path ahead = crash(), next = ahead.resolve(String.format("wal%019d.log", 5));
      Files.copy(logs(ahead).get(0), next);
      unit = ahead;
    }
    OneTierDB db;
    // Windows cannot delete an open file. The log then stays next to the current one.
    try (RandomAccessFile open =
        new RandomAccessFile(logs(unit).get(logs(unit).size() - 1).toFile(), "r")) {
      db = open(unit, WalSync.NONE);
    }
    try {
      for (long k = 2; k < 10; k++) {
        db.insert(row(k, k));
        db.delete(at(1)); // Moves the manifest past the old name, but keeps the current log.
      }
      assertEquals(8, recovered(crash(), WalSync.NONE).size());
    } finally {
      db.close();
    }
  }

  @Test
  public void unfinishedLastWriteIsIgnored() throws Exception {
    try (OneTierDB db = open(unit, WalSync.ALWAYS)) {
      db.insert(row(1, 1));
      db.insert(row(2, 2));
      byte[] log = Files.readAllBytes(logs(unit).get(0));
      for (int cut = 1; cut < 30; cut += 4) {
        Path copy = crash();
        Files.write(logs(copy).get(0), Arrays.copyOf(log, log.length - cut));
        assertEquals(longs(1, 1), recovered(copy, WalSync.ALWAYS));
      }
    }
  }

  @Test
  public void damageToDurableWritesIsReportedInsteadOfDroppingRows() throws Exception {
    for (WalSync sync : Arrays.asList(WalSync.NONE, WalSync.ALWAYS)) {
      unit = dir.newFolder("live_" + sync).toPath().resolve("iginx_a");
      try (OneTierDB db = open(unit, sync)) {
        db.insert(row(1, 1));
        int second = (int) Files.size(logs(unit).get(0));
        for (long k = 2; k < 6; k++) db.insert(row(k, k));
        Path copy = crash(), log = logs(copy).get(0);
        byte[] bytes = Files.readAllBytes(log);
        bytes[second + 25] ^= 1;
        Files.write(log, bytes);
        if (sync == WalSync.ALWAYS) {
          IOException error = assertThrows(IOException.class, () -> open(copy, sync));
          assertTrue(error.getMessage(), error.getMessage().contains("Damaged FileLsm log"));
          assertArrayEquals(bytes, Files.readAllBytes(log));
          Files.move(log, dir.getRoot().toPath().resolve("moved.log"));
          assertTrue(recovered(copy, sync).isEmpty()); // The lock was released as well.
        } else {
          assertEquals(longs(1, 1), recovered(copy, sync));
          assertArrayEquals(
              bytes, Files.readAllBytes(log.resolveSibling(log.getFileName() + ".damaged")));
        }
      }
    }
  }

  @Test
  public void failedLogWriteIsReportedAndHealedByACheckpoint() throws Exception {
    for (ManifestStore.Stage point :
        EnumSet.range(ManifestStore.Stage.LOG, ManifestStore.Stage.LOG_SYNC)) {
      unit = dir.newFolder("live_" + point).toPath().resolve("iginx_a");
      AtomicReference<ManifestStore.Stage> fail = new AtomicReference<>();
      try (OneTierDB db =
          new OneTierDB(
              unit,
              config(WalSync.ALWAYS),
              stage -> {
                if (stage == fail.get()) throw new IOException("injected");
              })) {
        db.insert(row(1, 1));
        Path before = logs(unit).get(0);
        fail.set(point);
        assertThrows(IOException.class, () -> db.insert(row(2, 2)));
        fail.set(null);
        assertEquals(longs(1, 1), acknowledged(recovered(crash(), WalSync.ALWAYS)));
        db.insert(row(3, 3));
        // Nothing is trusted to the old file. As with a failed flush, the row stays in memory.
        assertNotEquals(Collections.singletonList(before), logs(unit));
        assertEquals(longs(1, 1, 2, 2, 3, 3), recovered(crash(), WalSync.ALWAYS));
      }
    }
  }

  /** The outcome of the failed insert of key 2 is open until the checkpoint. */
  private static Map<Long, Object> acknowledged(Map<Long, Object> rows) {
    rows.remove(2L);
    return rows;
  }

  @Test(timeout = 60000)
  public void concurrentClientsShareLogWrites() throws Exception {
    AtomicInteger syncs = new AtomicInteger();
    Semaphore reached = new Semaphore(0), resume = new Semaphore(0);
    ExecutorService clients = Executors.newCachedThreadPool();
    try (OneTierDB db =
        new OneTierDB(
            unit,
            config(WalSync.ALWAYS),
            stage -> {
              if (stage != ManifestStore.Stage.LOG_SYNC) return;
              if (syncs.incrementAndGet() == 1) {
                reached.release();
                resume.acquireUninterruptibly();
              }
            })) {
      List<Future<?>> work = new ArrayList<>();
      work.add(clients.submit(() -> insert(db, 0)));
      assertTrue(reached.tryAcquire(20, TimeUnit.SECONDS));
      for (int k = 1; k < 10; k++) {
        int key = k;
        work.add(clients.submit(() -> insert(db, key)));
      }
      // A running sync does not keep the others from queueing their rows.
      while (rows(db).size() < 10) Thread.sleep(1);
      resume.release();
      for (Future<?> f : work) f.get();
      assertEquals(2, syncs.get());
      assertEquals(10, recovered(crash(), WalSync.ALWAYS).size());
    } finally {
      resume.release();
      clients.shutdownNow();
    }
  }

  private static Void insert(OneTierDB db, long key) throws IOException {
    db.insert(row(key, key));
    return null;
  }

  @Test(timeout = 60000)
  public void interruptedClientDoesNotBreakTheLogForOthers() throws Exception {
    ExecutorService clients = Executors.newFixedThreadPool(8);
    try (OneTierDB db = open(unit, WalSync.ALWAYS)) {
      List<Future<?>> work = new ArrayList<>();
      for (int c = 0; c < 8; c++) {
        int client = c;
        work.add(
            clients.submit(
                () -> {
                  for (long i = 0; i < 40; i++) {
                    if (client == 0) Thread.currentThread().interrupt();
                    db.insert(row(client * 100 + i, i));
                    if (i == 20 && client == 1) db.flush();
                  }
                  return null;
                }));
      }
      int failed = 0;
      for (Future<?> f : work)
        try {
          f.get();
        } catch (ExecutionException e) {
          failed++;
        }
      assertTrue(failed <= 1);
      assertTrue(rows(db).size() >= 7 * 40);
      assertEquals(rows(db), recovered(crash(), WalSync.ALWAYS));
    } finally {
      clients.shutdownNow();
    }
  }

  @Test
  public void checkpointsKeepTheLogSmallAndSynchronousModeHasNone() throws Exception {
    try (OneTierDB db = open(unit, WalSync.INTERVAL)) {
      long empty = Files.size(logs(unit).get(0));
      for (long k = 0; k < 20; k++) {
        db.insert(row(k, k));
        if (k % 5 == 4) db.flush();
        assertEquals(1, logs(unit).size());
      }
      assertEquals(empty, Files.size(logs(unit).get(0)));
    }
    FileLsmConfig synchronous =
        new FileLsmConfig(ConfigFactory.parseString("db.wal.sync=ALWAYS\ndb.memtable.timeout=0s"));
    assertEquals(WalSync.OFF, synchronous.walSync);
    assertEquals(
        WalSync.OFF,
        new FileLsmConfig(ConfigFactory.parseString("db.memtable.timeout=1s")).walSync);
    assertThrows(
        IOException.class, () -> new FileLsmConfig(ConfigFactory.parseString("db.wal.sync=FAST")));
  }
}
