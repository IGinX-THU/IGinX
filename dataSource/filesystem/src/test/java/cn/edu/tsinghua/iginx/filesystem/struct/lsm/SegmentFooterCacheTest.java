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

import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.OneTierDB;
import cn.edu.tsinghua.iginx.filesystem.test.DataViewGenerator;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.typesafe.config.ConfigFactory;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** The footers of a unit stay parsed between queries, however many columns the unit has. */
public class SegmentFooterCacheTest {
  private static final int SEGMENTS = 12;

  @TempDir Path dir;

  @ParameterizedTest(name = "{0} with {1} columns")
  @CsvSource({"PARQUET,300", "PARQUET,2150", "TSFILE,300", "TSFILE,2150"})
  public void repeatedQueriesDoNotParseFootersAgain(FileLsmConfig.Format format, int columns)
      throws Exception {
    FileLsmConfig config =
        new FileLsmConfig(ConfigFactory.parseString("db.storage.fileFormat=" + format));
    Path unit = dir.resolve("iginx_a");
    try (OneTierDB db = new OneTierDB(unit, config, s -> {})) {
      for (long key = 0; key < SEGMENTS; key++) insert(db, columns, key);
      List<Path> files;
      try (Stream<Path> tree = Files.walk(unit)) {
        files =
            tree.filter(file -> file.toString().endsWith("." + format.extension))
                .collect(Collectors.toList());
      }
      assertEquals(SEGMENTS, files.size());
      read(db);
      read(db);

      // Only a reader that parses a footer again notices that the end of the files is gone.
      Map<Path, byte[]> tails = new HashMap<>();
      for (Path file : files) tails.put(file, swapTail(file, new byte[16]));
      int unreadable = 0;
      for (long key = 0; key < SEGMENTS; key++) {
        try {
          readOne(db, key);
        } catch (Exception | LinkageError e) {
          unreadable++;
        }
      }
      for (Map.Entry<Path, byte[]> tail : tails.entrySet())
        swapTail(tail.getKey(), tail.getValue());
      assertEquals(0, unreadable, "footers parsed again, out of " + SEGMENTS);
    }
  }

  private static byte[] swapTail(Path file, byte[] tail) throws IOException {
    try (RandomAccessFile data = new RandomAccessFile(file.toFile(), "rw")) {
      byte[] old = new byte[tail.length];
      data.seek(data.length() - tail.length);
      data.readFully(old);
      data.seek(data.length() - tail.length);
      data.write(tail);
      return old;
    }
  }

  static void insert(OneTierDB db, int columns, long key) throws IOException {
    List<String> paths = new ArrayList<>();
    Object[] row = new Object[columns];
    for (int i = 0; i < columns; i++) {
      paths.add(String.format("audit.rec.c%04d", i));
      row[i] = key * i;
    }
    db.insert(
        DataViewGenerator.genRowDataView(
            paths,
            null,
            Collections.nCopies(columns, DataType.LONG),
            Collections.singletonList(key),
            new ArrayList<>(Collections.singletonList(row))));
  }

  /** Two columns, so that the cache of single columns does not answer. */
  private static final List<String> PATTERNS = Arrays.asList("audit.rec.c0007", "audit.rec.c0299");

  private static void read(OneTierDB db) throws Exception {
    try (RowStream rows = db.query(new DataTarget(null, PATTERNS, null), null)) {
      int count = 0;
      for (; rows.hasNext(); count++) rows.next();
      assertEquals(SEGMENTS, count);
    }
  }

  private static void readOne(OneTierDB db, long key) throws Exception {
    DataTarget target = new DataTarget(new KeyFilter(Op.E, key), PATTERNS, null);
    try (RowStream rows = db.query(target, null)) {
      assertTrue(rows.hasNext());
      Row row = rows.next();
      assertArrayEquals(new Object[] {key * 7, key * 299}, row.getValues());
      assertFalse(rows.hasNext());
    }
  }
}
