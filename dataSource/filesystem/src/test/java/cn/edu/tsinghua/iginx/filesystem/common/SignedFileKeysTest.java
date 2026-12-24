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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.filesystem.format.raw.RawFormatRowStream;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.filesystem.file.DefaultFileOperator;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.filesystem.file.entity.FileMeta;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.filesystem.query.entity.Record;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.manager.utils.RangeUtils;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.google.common.collect.ImmutableRangeSet;
import com.google.common.collect.Range;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.stream.Collectors;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class SignedFileKeysTest {
  @Rule public TemporaryFolder folder = new TemporaryFolder();

  @Test
  public void rawPagesAreClippedBeforeComputingByteOffsets() throws Exception {
    Header header =
        new Header(Field.KEY, Collections.singletonList(new Field("v", DataType.BINARY)));
    Path file = folder.newFile().toPath();
    try (RawFormatRowStream rows =
        new RawFormatRowStream(header, file, 4, ImmutableRangeSet.of(Range.all()))) {
      assertFalse(rows.hasNext());
    }
    Files.write(file, new byte[] {1, 2, 3, 4, 5});
    for (long key : new long[] {Long.MIN_VALUE + 1, -1, 2, 1L << 62, Long.MAX_VALUE - 1}) {
      try (RawFormatRowStream rows =
          new RawFormatRowStream(header, file, 4, ImmutableRangeSet.of(Range.singleton(key)))) {
        assertFalse("unexpected page " + key, rows.hasNext());
      }
    }
    try (RawFormatRowStream rows =
        new RawFormatRowStream(
            header, file, 4, ImmutableRangeSet.of(Range.closed(-1L, Long.MAX_VALUE)))) {
      assertEquals(0L, rows.next().getKey());
      Row last = rows.next();
      assertEquals(1L, last.getKey());
      assertArrayEquals(new byte[] {5}, (byte[]) last.getValue(0));
      assertFalse(rows.hasNext());
    }
  }

  @Test
  public void negativeTailSurvivesReopenMergeAndTrim() throws IOException {
    DefaultFileOperator operator = new DefaultFileOperator();
    File file =
        operator.create(
            new File(folder.getRoot(), "signed.iginx"), new FileMeta(DataType.LONG, null));
    operator.writeIginxFile(file, Arrays.asList(record(-1), record(-2)));
    operator = new DefaultFileOperator();
    operator.writeIginxFile(file, Arrays.asList(record(Long.MIN_VALUE + 1), record(0)));
    assertKeys(operator, file, -1, -1, -1L);
    assertKeys(
        operator, file, Long.MIN_VALUE + 1, Long.MAX_VALUE - 1, Long.MIN_VALUE + 1, -2L, -1L, 0L);
    operator.trimFile(file, 0, 0);
    operator.writeIginxFile(file, Collections.singletonList(record(-3)));
    assertKeys(operator, file, -3, 0, -3L, -2L, -1L);
    operator.trimFile(file, -1, -1);
    assertKeys(operator, file, -3, 0, -3L, -2L);
    operator.trimFile(file, Long.MIN_VALUE + 1, Long.MAX_VALUE - 1);
    operator.writeIginxFile(file, Collections.singletonList(record(-1)));
    assertKeys(operator, file, -1, 0, -1L);
  }

  @Test
  public void closedConversionClipsBeforeComputingSuccessors() {
    assertEquals(KeyInterval.getDefaultKeyInterval(), RangeUtils.toKeyInterval(Range.all()));
    assertEquals(new KeyInterval(-1, 0), RangeUtils.toKeyInterval(Range.singleton(-1L)));
    assertEquals(
        new KeyInterval(Long.MAX_VALUE - 1, Long.MAX_VALUE),
        RangeUtils.toKeyInterval(Range.atLeast(Long.MAX_VALUE - 1)));
    assertTrue(Ranges.toClosedLongRange(Range.open(-1L, 0L)).isEmpty());
    assertTrue(Ranges.toClosedLongRange(Range.greaterThan(Long.MAX_VALUE)).isEmpty());
    assertTrue(Ranges.toClosedLongRange(Range.lessThan(Long.MIN_VALUE)).isEmpty());
  }

  private static Record record(long key) {
    return new Record(key, DataType.LONG, key);
  }

  private static void assertKeys(
      DefaultFileOperator operator, File file, long start, long end, Long... keys)
      throws IOException {
    assertEquals(
        Arrays.asList(keys),
        operator.readIginxFile(file, start, end, DataType.LONG).stream()
            .map(Record::getKey)
            .collect(Collectors.toList()));
  }
}
