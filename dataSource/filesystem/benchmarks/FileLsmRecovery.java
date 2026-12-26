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
// Standalone process. The writer intentionally exits without closing its unit.
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.FileLsmConfig;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.FileLsmReadOnlyManager;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.OneTierDB;
import cn.edu.tsinghua.iginx.filesystem.test.DataViewGenerator;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.typesafe.config.ConfigFactory;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

public class FileLsmRecovery {
  static final DataTarget ALL = new DataTarget(null, null, null);
  static final List<String> PATHS =
      List.of(
          "inst.live.a", "inst.live.b", "inst.live.c", "inst.live.d", "inst.live.e", "inst.live.f");
  static final int STATEMENTS = 20, DELETES = 5000;

  static List<Long> keys(int n) {
    var random = new Random(20261209);
    var keys = new TreeSet<Long>();
    while (keys.size() < n) keys.add(random.nextLong() & Long.MAX_VALUE);
    return new ArrayList<>(keys);
  }

  static long tombstoneBytes(Path dir) throws Exception {
    long bytes = 0;
    try (var paths = Files.walk(dir)) {
      for (Path path : (Iterable<Path>) paths::iterator)
        if (path.toString().endsWith(".tombstone")) bytes += Files.size(path);
    }
    return bytes;
  }

  static void check(Row row) {
    if (row.getValues().length != PATHS.size()) throw new AssertionError("Lost column");
    for (int i = 0; i < PATHS.size(); i++)
      if (!Long.valueOf(row.getKey() ^ i).equals(row.getValues()[i]))
        throw new AssertionError("Wrong value at " + row.getKey());
  }

  public static void main(String[] args) throws Exception {
    String mode = args[0], format = args[1];
    Path unit = Path.of(args[2]);
    int size = Integer.parseInt(args[3]), batches = Integer.parseInt(args[4]);
    List<Long> keys = keys(size);
    List<Long> shuffled = new ArrayList<>(keys);
    Collections.shuffle(shuffled, new Random(715));
    if (mode.equals("verify")) {
      var expected = new TreeSet<>(keys);
      expected.removeAll(shuffled.subList(0, DELETES));
      long start = System.nanoTime();
      try (var read = new FileLsmReadOnlyManager(unit)) {
        long recovery = System.nanoTime() - start;
        Iterator<Long> reference = expected.iterator();
        try (RowStream rows = read.query(ALL, null)) {
          while (rows.hasNext()) {
            Row row = rows.next();
            if (row.getKey() != reference.next()) throw new AssertionError("Unexpected key");
            check(row);
          }
        }
        if (reference.hasNext()) throw new AssertionError("Missing survivor");
        System.out.printf(
            "VERIFIED %s keys=%d survivors=%d recovery_ns=%d%n",
            format, size, expected.size(), recovery);
      }
      return;
    }
    if (!mode.equals("write") || Files.exists(unit))
      throw new IllegalArgumentException("Use a new unit");
    var config = new FileLsmConfig(ConfigFactory.parseString("db.storage.fileFormat=" + format));
    var db = new OneTierDB(unit, config, stage -> {});
    for (int i = 0; i < batches; i++) {
      var chunk = new ArrayList<>(shuffled.subList(size * i / batches, size * (i + 1) / batches));
      Collections.sort(chunk);
      List<Object[]> rows = new ArrayList<>();
      for (long k : chunk) {
        Object[] values = new Object[PATHS.size()];
        for (int j = 0; j < values.length; j++) values[j] = k ^ j;
        rows.add(values);
      }
      db.insert(
          DataViewGenerator.genRowDataView(
              PATHS, null, Collections.nCopies(PATHS.size(), DataType.LONG), chunk, rows));
    }
    var stop = new AtomicBoolean();
    var pool = Executors.newFixedThreadPool(2);
    List<Long> points = new ArrayList<>(), times = new ArrayList<>();
    CountDownLatch started = new CountDownLatch(2);
    Future<?> point =
        pool.submit(
            () -> {
              do {
                long key = shuffled.get(DELETES + points.size() % (size - DELETES));
                long start = System.nanoTime();
                try (RowStream rows =
                    db.query(new DataTarget(new KeyFilter(Op.E, key), null, null), null)) {
                  if (!rows.hasNext()) throw new AssertionError("Missing point");
                  Row row = rows.next();
                  if (row.getKey() != key || rows.hasNext())
                    throw new AssertionError("Incorrect point");
                  check(row);
                }
                points.add(System.nanoTime() - start);
                if (points.size() == 1) started.countDown();
                Thread.sleep(5);
              } while (!stop.get());
              return null;
            });
    Future<?> scans =
        pool.submit(
            () -> {
              int count = 0;
              do {
                try (RowStream rows = db.query(ALL, null)) {
                  long prev = -1;
                  int n = 0;
                  while (rows.hasNext()) {
                    Row row = rows.next();
                    if (row.getKey() <= prev)
                      throw new AssertionError("Duplicate or unordered key");
                    check(row);
                    prev = row.getKey();
                    n++;
                  }
                  if (n > size
                      || n < size - DELETES
                      || (n != size - DELETES && (size - n) % 256 != 0))
                    throw new AssertionError("Torn snapshot: " + n);
                }
                if (++count == 1) started.countDown();
              } while (!stop.get());
              return null;
            });
    try {
      if (!started.await(60, TimeUnit.SECONDS)) throw new AssertionError("Readers did not start");
      for (int i = 0; i < DELETES; i += 256) {
        List<Filter> filters = new ArrayList<>();
        for (long k : shuffled.subList(i, Math.min(i + 256, DELETES)))
          filters.add(new KeyFilter(Op.E, k));
        long start = System.nanoTime();
        db.delete(
            new DataTarget(new OrFilter(filters), Collections.singletonList("inst.live.*"), null));
        times.add(System.nanoTime() - start);
      }
    } finally {
      stop.set(true);
      pool.shutdown();
      point.get(90, TimeUnit.SECONDS);
      scans.get(90, TimeUnit.SECONDS);
    }
    if (times.size() != STATEMENTS) throw new AssertionError("Wrong statement count");
    Collections.sort(points);
    System.out.printf(
        "DELETE %s keys=%d batches=%d statements=%d total_ns=%d max_ns=%d points=%d p99_ns=%d delta_bytes=%d%n",
        format,
        size,
        batches,
        times.size(),
        times.stream().mapToLong(Long::longValue).sum(),
        Collections.max(times),
        points.size(),
        points.get((int) Math.ceil(points.size() * 0.99) - 1),
        tombstoneBytes(unit));
    System.out.flush();
    // No close, cleanup, shutdown hook or in-process remount can rescue an uncommitted delete.
    Runtime.getRuntime().halt(0);
  }
}
