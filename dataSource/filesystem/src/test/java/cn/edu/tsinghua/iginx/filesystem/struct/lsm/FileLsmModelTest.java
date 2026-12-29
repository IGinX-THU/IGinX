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

import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.OrFilter;
import cn.edu.tsinghua.iginx.filesystem.common.Filters;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.OneTierDB;
import cn.edu.tsinghua.iginx.filesystem.test.DataViewGenerator;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.google.common.collect.RangeSet;
import com.typesafe.config.ConfigFactory;
import java.io.IOException;
import java.nio.file.Path;
import java.util.*;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * Random writes, deletes, flushes and reopenings of a unit that keeps writes in its buffer, checked
 * against a map of what must be visible. Rows therefore reach segments from a buffer that is
 * ordered or not, complete or sparse, and are read back from the buffer and from segments at once.
 */
@RunWith(Parameterized.class)
public class FileLsmModelTest {
  @Parameterized.Parameters(name = "{0}")
  public static Object[] formats() {
    return FileLsmConfig.Format.values();
  }

  private static final List<String> PATHS =
      Arrays.asList("d.b0", "d.d1", "d.f2", "d.i3", "d.l4", "d.s5");
  private static final List<DataType> TYPES =
      Arrays.asList(
          DataType.BOOLEAN,
          DataType.DOUBLE,
          DataType.FLOAT,
          DataType.INTEGER,
          DataType.LONG,
          DataType.BINARY);

  @Rule public TemporaryFolder dir = new TemporaryFolder();
  private final FileLsmConfig config;
  private Path unit;

  public FileLsmModelTest(FileLsmConfig.Format format) throws IOException {
    config =
        new FileLsmConfig(
            ConfigFactory.parseString(
                "db.storage.fileFormat=" + format + "\ndb.memtable.timeout=1h"));
  }

  @Before
  public void setup() {
    unit = dir.getRoot().toPath().resolve("iginx_model");
  }

  private OneTierDB open() throws IOException {
    return new OneTierDB(unit, config, s -> {});
  }

  private static Object random(Random random, DataType type) {
    switch (type) {
      case BOOLEAN:
        return random.nextBoolean();
      case DOUBLE:
        return random.nextInt(5) == 0 ? Double.NaN : random.nextInt(40) / 8.0;
      case FLOAT:
        return (float) random.nextInt(9);
      case INTEGER:
        return random.nextInt(4) == 0 ? random.nextInt() : random.nextInt(6);
      case LONG:
        return random.nextLong();
      default:
        byte[] bytes = new byte[random.nextInt(6)];
        random.nextBytes(bytes);
        return bytes;
    }
  }

  private static Filter keys(Random random, long span) {
    long low = random.nextInt((int) span + 20) - 10, high = low + random.nextInt(80);
    switch (random.nextInt(6)) {
      case 0:
        return null;
      case 1:
        return new KeyFilter(Op.E, low);
      case 2:
        return new KeyFilter(random.nextBoolean() ? Op.G : Op.GE, low);
      case 3:
        return new KeyFilter(random.nextBoolean() ? Op.L : Op.LE, high);
      case 4:
        return new AndFilter(Arrays.asList(new KeyFilter(Op.GE, low), new KeyFilter(Op.L, high)));
      default:
        return new OrFilter(
            Arrays.asList(
                new KeyFilter(Op.L, low),
                new KeyFilter(Op.E, high),
                new AndFilter(
                    Arrays.asList(
                        new KeyFilter(Op.G, high + 30), new KeyFilter(Op.LE, high + 60)))));
    }
  }

  private static List<String> some(Random random) {
    List<String> paths = new ArrayList<>();
    for (String path : PATHS) if (random.nextInt(3) == 0) paths.add(path);
    if (paths.isEmpty()) paths.add(PATHS.get(random.nextInt(PATHS.size())));
    return paths;
  }

  private static void check(
      String what, TreeMap<Long, Object[]> model, OneTierDB db, Filter filter, List<String> paths)
      throws Exception {
    RangeSet<Long> ranges = Filters.toRangeSet(filter);
    try (RowStream stream = db.query(new DataTarget(filter, paths, null), null)) {
      List<Field> fields = stream.getHeader().getFields();
      for (Map.Entry<Long, Object[]> entry : model.entrySet()) {
        if (!ranges.contains(entry.getKey())) continue;
        boolean any = false;
        for (Field field : fields) any |= entry.getValue()[PATHS.indexOf(field.getName())] != null;
        if (!any) continue;
        assertTrue(what + ": missing key " + entry.getKey(), stream.hasNext());
        Row row = stream.next();
        assertEquals(what, (long) entry.getKey(), row.getKey());
        for (int i = 0; i < fields.size(); i++) {
          Object expected = entry.getValue()[PATHS.indexOf(fields.get(i).getName())];
          String cell = what + ": key " + row.getKey() + " " + fields.get(i).getName();
          if (expected instanceof byte[])
            assertArrayEquals(cell, (byte[]) expected, (byte[]) row.getValues()[i]);
          else assertEquals(cell, expected, row.getValues()[i]);
        }
      }
      assertFalse(what + ": more rows than expected", stream.hasNext());
    }
  }

  @Test
  public void randomOperationsMatchTheModel() throws Exception {
    for (int seed = 0; seed < 4; seed++) {
      Random random = new Random(seed);
      unit = dir.getRoot().toPath().resolve("iginx_model" + seed);
      TreeMap<Long, Object[]> model = new TreeMap<>();
      long span = 400;
      OneTierDB db = open();
      try {
        for (int step = 0; step < 160; step++) {
          String what = config.format + " seed " + seed + " step " + step;
          int action = random.nextInt(40);
          if (action < 26) {
            // An append in key order, or writes all over the place, of all columns or of some.
            boolean append = random.nextInt(3) > 0, dense = random.nextBoolean();
            List<String> paths = random.nextBoolean() ? PATHS : some(random);
            List<Long> keys = new ArrayList<>();
            List<Object[]> rows = new ArrayList<>();
            long key = model.isEmpty() ? 0 : model.lastKey();
            for (int r = 1 + random.nextInt(60); r > 0; r--) {
              key = append ? key + 1 + random.nextInt(3) : random.nextInt((int) span);
              Object[] cells = new Object[paths.size()];
              for (int c = 0; c < cells.length; c++)
                if (dense || random.nextInt(3) > 0)
                  cells[c] = random(random, TYPES.get(PATHS.indexOf(paths.get(c))));
              keys.add(key);
              rows.add(cells);
            }
            span = Math.max(span, key + 1);
            List<DataType> types = new ArrayList<>();
            for (String path : paths) types.add(TYPES.get(PATHS.indexOf(path)));
            db.insert(DataViewGenerator.genRowDataView(paths, null, types, keys, rows));
            for (int r = 0; r < keys.size(); r++)
              for (int c = 0; c < paths.size(); c++)
                if (rows.get(r)[c] != null)
                  model
                          .computeIfAbsent(keys.get(r), k -> new Object[PATHS.size()])[
                          PATHS.indexOf(paths.get(c))] =
                      rows.get(r)[c];
          } else if (action < 31) {
            Filter filter = keys(random, span);
            List<String> paths = random.nextInt(4) == 0 ? null : some(random);
            db.delete(new DataTarget(filter, paths, null));
            RangeSet<Long> ranges = Filters.toRangeSet(filter);
            for (Map.Entry<Long, Object[]> entry : model.entrySet()) {
              if (!ranges.contains(entry.getKey())) continue;
              for (int c = 0; c < PATHS.size(); c++)
                if (paths == null || paths.contains(PATHS.get(c))) entry.getValue()[c] = null;
            }
          } else if (action < 37) {
            db.flush();
          } else if (action < 39) {
            db.close();
            db = open();
          } else {
            db.clearCache();
          }
          check(what + " all", model, db, null, null);
          check(what, model, db, keys(random, span), random.nextBoolean() ? null : some(random));
        }
      } finally {
        db.close();
      }
      try (FileLsmReadOnlyManager reader = new FileLsmReadOnlyManager(unit)) {
        try (RowStream stream = reader.query(new DataTarget(null, null, null), null)) {
          long rows = 0;
          while (stream.hasNext()) {
            stream.next();
            rows++;
          }
          long expected = 0;
          for (Object[] cells : model.values())
            if (Arrays.stream(cells).anyMatch(Objects::nonNull)) expected++;
          assertEquals(config.format + " seed " + seed + " after closing", expected, rows);
        }
      }
    }
  }
}
