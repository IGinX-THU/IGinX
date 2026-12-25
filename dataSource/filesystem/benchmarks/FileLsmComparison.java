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
// Standalone JDK 21 benchmark. Never compiled into the JDK 8 driver.
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.filesystem.struct.*;
import cn.edu.tsinghua.iginx.filesystem.test.DataViewGenerator;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.typesafe.config.ConfigFactory;
import java.io.Closeable;
import java.lang.management.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;

public class FileLsmComparison {
  static final DataTarget ALL = new DataTarget(null, null, null);
  static final String PREFIX = "cn.edu.tsinghua.iginx.filesystem.struct.";
  static final String FIELD = "n.x";

  static DataView data(int first, int size) {
    List<Long> keys = new ArrayList<>(size);
    List<Object[]> values = new ArrayList<>(size);
    for (long k = first; k < first + size; k++) {
      keys.add(k);
      values.add(new Object[] {3 * k});
    }
    return DataViewGenerator.genRowDataView(
        List.of(FIELD), null, List.of(DataType.LONG), keys, values);
  }

  static long direct() {
    return ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class).stream()
        .filter(p -> p.getName().equals("direct"))
        .mapToLong(BufferPoolMXBean::getMemoryUsed)
        .sum();
  }

  static long gcMillis() {
    return ManagementFactory.getGarbageCollectorMXBeans().stream()
        .mapToLong(GarbageCollectorMXBean::getCollectionTime)
        .sum();
  }

  static long output(Path file, Path unit) throws Exception {
    long bytes = 0;
    try (RecordingFile input = new RecordingFile(file)) {
      while (input.hasMoreEvents()) {
        var event = input.readEvent();
        if (!event.getEventType().getName().equals("jdk.FileWrite")) continue;
        String path = event.getString("path");
        if (path != null && Path.of(path).toAbsolutePath().normalize().startsWith(unit))
          bytes += event.getLong("bytesWritten");
      }
    }
    if (bytes == 0) throw new AssertionError("No file-write events under " + unit);
    return bytes;
  }

  static void run(String[] args) throws Exception {
    String format = args[0];
    // LEGACY only works on the classpath of an older checkout that still ships LegacyParquet.
    boolean base = format.equals("LEGACY");
    Path root = Path.of(args[1]).toAbsolutePath().normalize();
    Files.createDirectories(root);
    System.out.println("STORE " + Files.getFileStore(root).type());
    var structure =
        (FileStructure)
            Class.forName(PREFIX + (base ? "legacy.parquet.LegacyParquet" : "lsm.FileLsm"))
                .getConstructor()
                .newInstance();
    var cfg =
        ConfigFactory.parseString(
            base
                ? "write.buffer.timeout=0s"
                : "db.memtable.timeout=0s\ndb.storage.fileFormat=" + format);
    int rounds = Integer.parseInt(args[2]);
    int size = Integer.parseInt(args[3]);
    boolean reverse = args.length > 4 && args[4].equals("reverse");
    int batches = args.length > 5 ? Integer.parseInt(args[5]) : 16;
    if (batches <= 0 || size <= 0 || size % batches != 0)
      throw new IllegalArgumentException("Rows must be divisible by batches");
    for (int round = 0; round < rounds; round++) {
      Path unit = root.resolve("iginx_r" + round);
      if (Files.exists(unit)) throw new IllegalStateException("Use a fresh output directory");
      List<Integer> batchOrder = new ArrayList<>();
      for (int b = 0; b < batches; b++) batchOrder.add(reverse ? batches - 1 - b : b);
      if (args.length > 4 && args[4].equals("shuffle"))
        Collections.shuffle(batchOrder, new Random(729));
      long[] writes = new long[batches], points = new long[64];
      long bytes, writeWall = 0;
      try (Recording recording = new Recording()) {
        recording.enable("jdk.FileWrite").withThreshold(Duration.ZERO).withoutStackTrace();
        recording.start();
        long drainStart;
        try (Closeable shared = structure.newShared(cfg);
            FileManager writer = structure.newWriter(unit, shared)) {
          for (int b = 0; b < writes.length; b++) {
            int first = batchOrder.get(b) * (size / batches);
            var view = data(first, size / batches);
            long start = System.nanoTime();
            writer.insert(view);
            writes[b] = System.nanoTime() - start;
            writeWall += writes[b];
          }
          drainStart=System.nanoTime();
        }
        long drain=System.nanoTime()-drainStart;
        recording.stop();
        System.out.printf(Locale.ROOT,"DRAIN %d,%d%n",round,drain);
        Path file = root.resolve(round + ".jfr");
        recording.dump(file);
        bytes = output(file, unit);
      }
      long recover = System.nanoTime(), firstRow, heap = 0, nativeBytes = 0, gc;
      try (Closeable shared = structure.newShared(cfg);
          FileManager reader = structure.newWriter(unit, shared)) {
        recover = System.nanoTime() - recover;
        System.gc();
        gc = gcMillis();
        long start = System.nanoTime();
        firstRow = -1;
        int n = 0;
        try (RowStream rows = reader.query(ALL, null)) {
          while (rows.hasNext()) {
            var row = rows.next();
            if (n == 0) firstRow = System.nanoTime() - start;
            if (row.getKey() != n || !Long.valueOf(n * 3L).equals(row.getValues()[0]))
              throw new AssertionError("Unexpected row " + row + " at " + n);
            if (n++ % 4096 == 0) {
              heap =
                  Math.max(
                      heap, ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
              nativeBytes = Math.max(nativeBytes, direct());
            }
          }
        }
        if (n != size) throw new AssertionError("Expected " + size + ", got " + n);
        gc = gcMillis() - gc;
        for (int j = 0; j < points.length; j++) {
          long key = (j * 7919L + 31) % size;
          var target = new DataTarget(new KeyFilter(Op.E, key), List.of(FIELD), null);
          start = System.nanoTime();
          try (RowStream rows = reader.query(target, null)) {
            if (!rows.hasNext()) throw new AssertionError("Missing " + key);
            var row = rows.next();
            if (row.getKey() != key
                || !Long.valueOf(key * 3).equals(row.getValues()[0])
                || rows.hasNext()) throw new AssertionError("Wrong point " + key);
          }
          points[j] = System.nanoTime() - start;
        }
        if (args.length > 6 && args[6].equals("smoke")) {
          long[] timings = new long[3];
          for (int j = 0; j < timings.length; j++) {
            start = System.nanoTime();
            try (RowStream rows = reader.query(ALL, cn.edu.tsinghua.iginx.thrift.AggregateType.COUNT)) {
              if (!rows.hasNext() || !Long.valueOf(size).equals(rows.next().getValues()[0])
                  || rows.hasNext()) throw new AssertionError("Incorrect COUNT for " + size);
            }
            timings[j] = System.nanoTime() - start;
          }
          Arrays.sort(timings);
          System.out.printf(Locale.ROOT, "COUNT %d,%d%n", round, timings[1]);
        }
      }
      System.out.printf(
          Locale.ROOT,
          "SAMPLE %s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%s,%s%n",
          format,
          round,
          size,
          writeWall,
          bytes,
          recover,
          firstRow,
          heap,
          nativeBytes,
          gc,
          Arrays.toString(writes),
          Arrays.toString(points));
    }
  }

  public static void main(String[] args) {
    try {
      run(args);
      System.exit(0);
    } catch (Throwable problem) {
      problem.printStackTrace();
      System.exit(1);
    }
  }
}
