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
import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.*;
import cn.edu.tsinghua.iginx.filesystem.test.DataViewGenerator;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.typesafe.config.ConfigFactory;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/**
 * Concurrent clients writing to one unit. Arguments: directory, batches, rows per batch, clients,
 * rounds, then one or more configurations such as "db.memtable.timeout=0s". Separate several
 * options of one configuration with commas. Every round reopens the unit and checks all rows.
 */
public class WriteModes {
  static DataView data(long first, int size) {
    List<Long> keys = new ArrayList<>(size);
    List<Object[]> values = new ArrayList<>(size);
    for (long k = first; k < first + size; k++) {
      keys.add(k);
      values.add(new Object[] {3 * k});
    }
    return DataViewGenerator.genRowDataView(
        List.of("n.x"), null, List.of(DataType.LONG), keys, values);
  }

  public static void main(String[] args) throws Exception {
    Path root = Path.of(args[0]);
    int batches = Integer.parseInt(args[1]), rows = Integer.parseInt(args[2]);
    int clients = Integer.parseInt(args[3]), rounds = Integer.parseInt(args[4]);
    List<String> modes = new ArrayList<>(Arrays.asList(args).subList(5, args.length));
    Map<String, List<double[]>> results = new TreeMap<>();
    DataView[] views = new DataView[batches];
    for (int b = 0; b < batches; b++) views[b] = data((long) b * rows, rows);
    var structure = new FileLsm();
    for (int round = 0; round <= rounds; round++) { // round 0 warms up
      Collections.rotate(modes, 1);
      for (int m = 0; m < modes.size(); m++) {
        String mode = modes.get(m);
        Path unit = root.resolve("r" + round + "_" + m).resolve("iginx_u");
        Files.createDirectories(unit.getParent());
        var config = ConfigFactory.parseString(mode.replace(',', '\n'));
        long[] latency = new long[batches];
        AtomicInteger next = new AtomicInteger();
        long start, acknowledged, closed;
        try (var shared = structure.newShared(config)) {
          var writer = structure.newWriter(unit, shared);
          ExecutorService pool = Executors.newFixedThreadPool(clients);
          start = System.nanoTime();
          List<Future<?>> work = new ArrayList<>();
          for (int c = 0; c < clients; c++)
            work.add(
                pool.submit(
                    () -> {
                      for (int i; (i = next.getAndIncrement()) < batches; ) {
                        long s = System.nanoTime();
                        writer.insert(views[i]);
                        latency[i] = System.nanoTime() - s;
                      }
                      return null;
                    }));
          for (Future<?> f : work) f.get();
          acknowledged = System.nanoTime();
          writer.close();
          closed = System.nanoTime();
          pool.shutdown();
          long expected = 0;
          try (var reader = structure.newReader(unit, shared);
              RowStream all = reader.query(new DataTarget(null, null, null), null)) {
            for (; all.hasNext(); expected++) {
              Row row = all.next();
              if (row.getKey() != expected || !row.getValues()[0].equals(3 * expected))
                throw new AssertionError("Unexpected row " + row + " in " + mode);
            }
          }
          if (expected != (long) batches * rows) throw new AssertionError("Lost rows in " + mode);
        }
        if (round == 0) continue;
        Arrays.sort(latency);
        double total = (double) batches * rows * 1e9;
        results
            .computeIfAbsent(mode, k -> new ArrayList<>())
            .add(
                new double[] {
                  total / (acknowledged - start),
                  total / (closed - start),
                  latency[batches / 2] / 1e6,
                  latency[batches * 99 / 100] / 1e6
                });
      }
    }
    System.out.println("mode | rows/s | rows/s incl. close | p50 ms | p99 ms (medians)");
    results.forEach(
        (mode, samples) -> {
          double[] median = new double[4];
          for (int i = 0; i < 4; i++) {
            int column = i;
            double[] sorted = samples.stream().mapToDouble(x -> x[column]).sorted().toArray();
            median[i] = sorted[sorted.length / 2];
          }
          System.out.printf(
              Locale.ROOT,
              "%s | %,.0f | %,.0f | %.3f | %.3f%n",
              mode,
              median[0],
              median[1],
              median[2],
              median[3]);
        });
  }
}
