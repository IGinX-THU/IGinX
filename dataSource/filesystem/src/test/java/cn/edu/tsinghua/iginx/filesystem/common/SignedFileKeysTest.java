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
package cn.edu.tsinghua.iginx.filesystem.common;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.filesystem.format.raw.RawFormatRowStream;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.FileLsmConfig;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.OneTierDB;
import cn.edu.tsinghua.iginx.filesystem.test.DataViewGenerator;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.google.common.collect.ImmutableRangeSet;
import com.google.common.collect.Range;
import com.typesafe.config.ConfigFactory;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class SignedFileKeysTest {
  @TempDir Path folder;

  @Test
  public void rawByteOffsetsAreClippedToTheFile() throws Exception {
    Header header =
        new Header(Field.KEY, Collections.singletonList(new Field("v", DataType.BINARY)));
    Path file = Files.createTempFile(folder, null, null);
    try (RawFormatRowStream rows =
        new RawFormatRowStream(header, file, 4, ImmutableRangeSet.of(Range.all()))) {
      assertFalse(rows.hasNext());
    }
    Files.write(file, new byte[] {1, 2, 3, 4, 5});
    for (long key : new long[] {Long.MIN_VALUE + 1, -1, 5, 1L << 62, Long.MAX_VALUE - 1}) {
      try (RawFormatRowStream rows =
          new RawFormatRowStream(header, file, 4, ImmutableRangeSet.of(Range.singleton(key)))) {
        assertFalse(rows.hasNext(), "unexpected offset " + key);
      }
    }
    try (RawFormatRowStream rows =
        new RawFormatRowStream(
            header, file, 4, ImmutableRangeSet.of(Range.closed(-1L, Long.MAX_VALUE)))) {
      assertEquals(0L, rows.next().getKey());
      Row last = rows.next();
      assertEquals(4L, last.getKey());
      assertArrayEquals(new byte[] {5}, (byte[]) last.getValue(0));
      assertFalse(rows.hasNext());
    }
  }

  @Test
  public void negativeKeysSurviveReopenMergeAndDelete() throws Exception {
    for (FileLsmConfig.Format format : FileLsmConfig.Format.values()) {
      Path unit = folder.resolve("iginx_" + format);
      FileLsmConfig config =
          new FileLsmConfig(ConfigFactory.parseString("db.storage.fileFormat=" + format));
      try (OneTierDB db = new OneTierDB(unit, config, stage -> {})) {
        insert(db, -2, -1);
      }
      try (OneTierDB db = new OneTierDB(unit, config, stage -> {})) {
        insert(db, Long.MIN_VALUE + 1, 0);
        assertKeys(db, -1, -1, -1L);
        assertKeys(db, Long.MIN_VALUE + 1, Long.MAX_VALUE - 1, Long.MIN_VALUE + 1, -2L, -1L, 0L);
        db.delete(between(0, 0));
        insert(db, -3);
        assertKeys(db, -3, 0, -3L, -2L, -1L);
        db.delete(between(-1, -1));
      }
      try (OneTierDB db = new OneTierDB(unit, config, stage -> {})) {
        assertKeys(db, -3, 0, -3L, -2L);
        db.delete(between(Long.MIN_VALUE + 1, Long.MAX_VALUE - 1));
        insert(db, -1);
        assertKeys(db, Long.MIN_VALUE + 1, 0, -1L);
      }
    }
  }

  @Test
  public void closedConversionClipsBeforeComputingSuccessors() {
    assertEquals(
        Range.closed(Long.MIN_VALUE + 1, Long.MAX_VALUE - 1),
        Ranges.toClosedLongRange(Range.all()));
    assertEquals(Range.singleton(-1L), Ranges.toClosedLongRange(Range.singleton(-1L)));
    assertEquals(
        Range.singleton(Long.MAX_VALUE - 1),
        Ranges.toClosedLongRange(Range.atLeast(Long.MAX_VALUE - 1)));
    assertTrue(Ranges.toClosedLongRange(Range.open(-1L, 0L)).isEmpty());
    assertTrue(Ranges.toClosedLongRange(Range.greaterThan(Long.MAX_VALUE)).isEmpty());
    assertTrue(Ranges.toClosedLongRange(Range.lessThan(Long.MIN_VALUE)).isEmpty());
  }

  private static void insert(OneTierDB db, long... keys) throws IOException {
    List<Long> rowKeys = new ArrayList<>();
    List<Object[]> rows = new ArrayList<>();
    for (long key : keys) {
      rowKeys.add(key);
      rows.add(new Object[] {key});
    }
    db.insert(
        DataViewGenerator.genRowDataView(
            Collections.singletonList("a.key"),
            Collections.singletonList(Collections.emptyMap()),
            Collections.singletonList(DataType.LONG),
            rowKeys,
            rows));
  }

  private static DataTarget between(long start, long end) {
    return new DataTarget(Filters.toFilter(new KeyRange(start, true, end, true)), null, null);
  }

  private static void assertKeys(OneTierDB db, long start, long end, Long... keys)
      throws Exception {
    List<Long> actual = new ArrayList<>();
    try (RowStream rows = db.query(between(start, end), null)) {
      while (rows.hasNext()) {
        Row row = rows.next();
        assertEquals(row.getKey(), row.getValue(0));
        actual.add(row.getKey());
      }
    }
    assertEquals(Arrays.asList(keys), actual);
  }
}
