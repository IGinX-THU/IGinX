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
package cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage;

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.google.common.collect.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.apache.tsfile.read.TsFileCheckStatus;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.write.schema.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TsFileSegmentTest {
  @TempDir Path dir;
  private static final RangeSet<Long> ALL = ImmutableRangeSet.of(Range.all());

  private static List<Field> fields(DataType... types) {
    List<Field> fields = new ArrayList<>();
    for (int i = 0; i < types.length; i++) fields.add(new Field("c" + i, types[i]));
    return fields;
  }

  private Path write(List<Field> fields, long[] keys, Object[][] values) throws IOException {
    Path file = Files.createTempFile(dir, null, null);
    try (OutputStream output = new BufferedOutputStream(Files.newOutputStream(file))) {
      TsFileSegment.Writer writer = new TsFileSegment.Writer(output, fields);
      Header header = new Header(Field.KEY, fields);
      for (int i = 0; i < keys.length; i++) writer.write(new Row(header, keys[i], values[i]));
      writer.finish();
    }
    return file;
  }

  private static List<Row> read(
      Path file, List<Field> fields, RangeSet<Long> ranges, boolean pruneEmpty) throws Exception {
    List<String> names = new ArrayList<>();
    for (Field field : fields) names.add(field.getName());
    List<Row> rows = new ArrayList<>();
    try (RowStream stream =
        TsFileSegment.read(
            file,
            new TsFileSegment.Index(file),
            new Header(Field.KEY, fields),
            names,
            ranges,
            pruneEmpty)) {
      while (stream.hasNext()) rows.add(stream.next());
      assertThrows(NoSuchElementException.class, stream::next);
    }
    return rows;
  }

  private static void assertRows(long[] keys, Object[][] values, List<Row> rows) {
    assertEquals(keys.length, rows.size());
    for (int i = 0; i < keys.length; i++) {
      assertEquals(keys[i], rows.get(i).getKey());
      assertArrayEquals(values[i], rows.get(i).getValues(), "row " + i);
    }
  }

  @Test
  public void everyTypeSurvivesPagesChunksNullsAndProjection() throws Exception {
    // c10 and c11 sort before c2 in the file metadata.
    List<Field> fields =
        fields(
            DataType.BOOLEAN,
            DataType.INTEGER,
            DataType.LONG,
            DataType.FLOAT,
            DataType.DOUBLE,
            DataType.BINARY,
            DataType.LONG, // never set
            DataType.INTEGER, // set only in the last row
            DataType.DOUBLE, // set only in the first row
            DataType.BINARY,
            DataType.LONG,
            DataType.INTEGER);
    int[] ints = {Integer.MIN_VALUE, Integer.MAX_VALUE, 0, -1};
    long[] longs = {Long.MIN_VALUE, Long.MAX_VALUE, 0, -1};
    float[] floats = {
      Float.NaN, -0F, 0F, Float.NEGATIVE_INFINITY, Float.POSITIVE_INFINITY, Float.MIN_VALUE, 1.1F
    };
    double[] doubles = {
      Double.NaN, Double.NaN, -0D, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, 0.1, 1e300
    };
    Random random = new Random(7);
    int count = 25000;
    long[] keys = new long[count];
    Object[][] values = new Object[count][];
    for (int i = 0; i < count; i++) {
      keys[i] = 3L * i - 30000;
      byte[] bytes = new byte[random.nextInt(4) * 3];
      random.nextBytes(bytes);
      values[i] =
          new Object[] {
            i % 5 == 0 ? null : i % 3 == 0,
            i % 7 == 0 ? null : i % 11 == 0 ? random.nextInt() : ints[i % 4],
            i % 6 == 0 ? null : i % 13 == 0 ? random.nextLong() : longs[i % 4],
            i % 4 == 0 ? null : floats[i % 7],
            i % 9 == 0 ? null : doubles[i % 7],
            i % 8 == 0 ? null : bytes,
            null,
            i == count - 1 ? i : null,
            i == 0 ? 0.5 : null,
            ("v" + i).getBytes(StandardCharsets.UTF_8),
            10L * i,
            11 * i
          };
    }
    Path file = write(fields, keys, values);
    TsFileSegment.Index index = new TsFileSegment.Index(file);
    assertTrue(index.chunks() > 13, "several chunks of at most 13 columns");
    assertRows(keys, values, read(file, fields, ALL, false));

    int[] order = {11, 2, 10, 5};
    List<Field> projected = new ArrayList<>();
    for (int i : order) projected.add(fields.get(i));
    Object[][] expected = new Object[count][];
    for (int i = 0; i < count; i++) {
      expected[i] = new Object[order.length];
      for (int j = 0; j < order.length; j++) expected[i][j] = values[i][order[j]];
    }
    assertRows(keys, expected, read(file, projected, ALL, true));

    // Bounds around page starts, a key between two rows, and ranges outside the segment.
    for (int at : new int[] {0, 1, 4095, 4096, 4097, 8192, 12288, count - 1}) {
      assertRows(
          new long[] {keys[at]},
          new Object[][] {expected[at]},
          read(file, projected, ImmutableRangeSet.of(Range.singleton(keys[at])), true));
      assertRows(
          Arrays.copyOfRange(keys, Math.max(0, at - 1), at),
          Arrays.copyOfRange(expected, Math.max(0, at - 1), at),
          read(
              file,
              projected,
              ImmutableRangeSet.of(Range.closedOpen(keys[at] - 3, keys[at])),
              true));
    }
    assertRows(
        new long[] {keys[2], keys[24000]},
        new Object[][] {expected[2], expected[24000]},
        read(
            file,
            projected,
            ImmutableRangeSet.<Long>builder()
                .add(Range.lessThan(-40000L))
                .add(Range.open(keys[1], keys[3]))
                .add(Range.open(keys[10], keys[11]))
                .add(Range.closed(keys[24000], keys[24000]))
                .add(Range.greaterThan(keys[count - 1]))
                .build(),
            true));

    // A missing column yields nulls, or no chunk at all when its nulls are irrelevant.
    List<Field> empty = Collections.singletonList(fields.get(6));
    assertEquals(count, read(file, empty, ALL, false).size());
    assertEquals(0, read(file, empty, ALL, true).size());
    List<Row> last = read(file, Collections.singletonList(fields.get(7)), ALL, true);
    assertTrue(last.size() < count);
    assertEquals(count - 1, last.get(last.size() - 1).getValue(0));
  }

  @Test
  public void extremeKeysKeepTheirOrder() throws Exception {
    List<Field> fields = fields(DataType.LONG);
    long[] keys = {
      Long.MIN_VALUE, Long.MIN_VALUE + 1, -1, 0, 1, Long.MAX_VALUE - 1, Long.MAX_VALUE
    };
    Object[][] values = new Object[keys.length][];
    for (int i = 0; i < keys.length; i++) values[i] = new Object[] {keys[i]};
    Path file = write(fields, keys, values);
    assertRows(keys, values, read(file, fields, ALL, true));
    for (int i = 0; i < keys.length; i++)
      assertRows(
          new long[] {keys[i]},
          new Object[][] {values[i]},
          read(file, fields, ImmutableRangeSet.of(Range.singleton(keys[i])), true));
    assertRows(
        Arrays.copyOfRange(keys, 5, 7),
        Arrays.copyOfRange(values, 5, 7),
        read(file, fields, ImmutableRangeSet.of(Range.atLeast(2L)), true));
  }

  @Test
  public void largeValuesDoNotAccumulateInOneChunk() throws Exception {
    List<Field> fields = fields(DataType.BINARY, DataType.LONG);
    long[] keys = new long[10];
    Object[][] values = new Object[keys.length][];
    Random random = new Random(1);
    for (int i = 0; i < keys.length; i++) {
      byte[] bytes = new byte[i % 2 == 0 ? 3 << 20 : 10];
      random.nextBytes(bytes);
      keys[i] = i;
      values[i] = new Object[] {bytes, null};
    }
    Path file = write(fields, keys, values);
    // One time and one binary chunk per flushed large value. The empty column has none.
    assertEquals(2 * 6, new TsFileSegment.Index(file).chunks());
    assertRows(keys, values, read(file, fields, ALL, true));
  }

  @Test
  public void segmentIsAStandardVersion4File() throws Exception {
    Path file = write(fields(DataType.LONG), new long[] {1, 2}, new Object[][] {{5L}, {null}});
    byte[] contents = Files.readAllBytes(file);
    assertEquals("TsFile", new String(contents, 0, 6, StandardCharsets.US_ASCII));
    assertEquals(4, contents[6]);
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.toString())) {
      assertTrue(reader.isComplete());
      assertEquals(
          TsFileCheckStatus.COMPLETE_FILE, reader.selfCheck(new Schema(), new ArrayList<>(), true));
      assertEquals(1, reader.getAllDevices().size());
    }
  }

  @Test
  public void damagedFileFailsWithIOException() throws Exception {
    Path file = write(fields(DataType.LONG), new long[] {1, 2}, new Object[][] {{5L}, {6L}});
    byte[] contents = Files.readAllBytes(file);
    for (int length : new int[] {0, 5, contents.length / 2, contents.length - 1}) {
      Path damaged = Files.createTempFile(dir, null, null);
      Files.write(damaged, Arrays.copyOf(contents, length));
      assertThrows(IOException.class, () -> new TsFileSegment.Index(damaged), "length " + length);
    }
  }
}
