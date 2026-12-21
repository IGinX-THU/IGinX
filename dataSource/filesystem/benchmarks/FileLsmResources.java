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
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.FileLsmConfig;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.FileLsmReadOnlyManager;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.OneTierDB;
import cn.edu.tsinghua.iginx.thrift.AggregateType;
import com.typesafe.config.ConfigFactory;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;

public class FileLsmResources {
  static long heap() {
    return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
  }

  public static void main(String[] args) throws Exception {
    String format = args[0];
    Path unit = Path.of(args[1]);
    int size = Integer.parseInt(args[2]);
    if (Files.exists(unit)) throw new IllegalArgumentException("New output required");
    var cfg = new FileLsmConfig(ConfigFactory.parseString("db.storage.fileFormat=" + format));
    try (var writer = new OneTierDB(unit, cfg, stage -> {})) {
      for (int i = 0; i < 16; i++) writer.insert(FileLsmComparison.data(i * size / 16, size / 16));
    }
    try (var manager = new FileLsmReadOnlyManager(unit)) {
      System.gc();
      long before = heap(), peak = before, direct = FileLsmComparison.direct();
      long gc = FileLsmComparison.gcMillis(), start = System.nanoTime(), first = -1;
      int n = 0;
      try (RowStream rows = manager.query(FileLsmComparison.ALL, null)) {
        while (rows.hasNext()) {
          var row = rows.next();
          if (n == 0) first = System.nanoTime() - start;
          if (row.getKey() != n || !Long.valueOf(3L * n).equals(row.getValues()[0]))
            throw new AssertionError("Unexpected row at " + n);
          if (n++ % 1024 == 0) {
            peak = Math.max(peak, heap());
            direct = Math.max(direct, FileLsmComparison.direct());
          }
        }
      }
      if (n != size) throw new AssertionError("Incomplete scan");
      long elapsed = System.nanoTime() - start;
      gc = FileLsmComparison.gcMillis() - gc;
      try (RowStream count = manager.query(FileLsmComparison.ALL, AggregateType.COUNT)) {
        if (!count.hasNext()
            || !Long.valueOf(size).equals(count.next().getValues()[0])
            || count.hasNext()) throw new AssertionError("Wrong COUNT");
      }
      for (int i = 0; i < 20; i++) {
        try (RowStream rows = manager.query(FileLsmComparison.ALL, null)) {
          if (!rows.hasNext() || rows.next().getKey() != 0L) throw new AssertionError();
          Thread.currentThread().interrupt();
          try {
            rows.hasNext();
            throw new AssertionError("Interrupt ignored");
          } catch (PhysicalException expected) {
            if (!Thread.currentThread().isInterrupted()) throw expected;
          } finally {
            Thread.interrupted();
          }
        }
      }
      System.gc();
      System.out.printf(
          "SCAN %s rows=%d first_ns=%d elapsed_ns=%d heap_before=%d sampled_peak=%d "
              + "direct_peak=%d gc_ms=%d heap_after=%d direct_after=%d%n",
          format,
          size,
          first,
          elapsed,
          before,
          peak,
          direct,
          gc,
          heap(),
          FileLsmComparison.direct());
    }
  }
}
