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
package cn.edu.tsinghua.iginx.filesystem.format.parquet;

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.google.common.collect.ImmutableRangeSet;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import com.google.common.collect.TreeRangeSet;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import shaded.iginx.org.apache.parquet.column.Encoding;
import shaded.iginx.org.apache.parquet.column.ParquetProperties.WriterVersion;
import shaded.iginx.org.apache.parquet.hadoop.metadata.BlockMetaData;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ParquetMetadata;
import shaded.iginx.org.apache.parquet.schema.MessageType;

/** The Parquet file of a FileLsm segment: what the writer writes and what the reader reads. */
public class ParquetSegmentFileTest {
  @TempDir Path temp;

  // Columns are named as in a segment. Each is there for an encoding or a corner of one.
  private static final List<Field> FIELDS =
      Arrays.asList(
          new Field("c0", DataType.DOUBLE), // few distinct values: a dictionary
          new Field("c1", DataType.LONG), // a counter: delta packed
          new Field("c2", DataType.INTEGER), // noise: plain
          new Field("c3", DataType.FLOAT), // NaN and both zeros
          new Field("c4", DataType.BOOLEAN),
          new Field("c5", DataType.BINARY), // few distinct values
          new Field("c6", DataType.BINARY), // all different, some empty
          new Field("c7", DataType.LONG), // never set
          new Field("c8", DataType.DOUBLE), // noise with gaps
          new Field("c9", DataType.INTEGER)); // a status that comes and goes, with gaps
  private static final Header HEADER = new Header(Field.KEY, FIELDS);
  private static final MessageType SCHEMA = ProjectUtils.toMessageType(HEADER);
  private static final RangeSet<Long> ALL = ImmutableRangeSet.of(Range.all());

  private static List<Row> rows(int count, long seed) {
    Random random = new Random(seed);
    List<Row> rows = new ArrayList<>();
    long key = -50;
    for (int i = 0; i < count; i++) {
      key += 1 + random.nextInt(3);
      Object[] cells = new Object[FIELDS.size()];
      cells[0] = random.nextInt(40) / 10.0;
      cells[1] = 1_000_000L + i * 5L;
      cells[2] = random.nextInt();
      cells[3] =
          i % 7 == 0 ? Float.NaN : i % 5 == 0 ? -0.0f : i % 3 == 0 ? 0.0f : random.nextFloat();
      cells[4] = i / 100 % 2 == 0;
      cells[5] = ("state-" + i / 300 % 4).getBytes(StandardCharsets.UTF_8);
      cells[6] = i % 11 == 0 ? new byte[0] : ("value " + i).getBytes(StandardCharsets.UTF_8);
      if (random.nextInt(10) < 7) cells[8] = random.nextGaussian();
      if (i % 4 != 1) cells[9] = i / 50 % 5 * 1000;
      // Gaps at the start and the end of pages too.
      if (i % 4096 < 3 || i % 4096 > 4092) cells[0] = null;
      rows.add(new Row(HEADER, key, cells));
    }
    return rows;
  }

  private static List<Row> within(List<Row> rows, RangeSet<Long> ranges) {
    List<Row> result = new ArrayList<>();
    for (Row row : rows) if (ranges.contains(row.getKey())) result.add(row);
    return result;
  }

  private static List<Row> project(List<Row> rows, int... columns) {
    List<Row> result = new ArrayList<>();
    for (Row row : rows) {
      Object[] cells = new Object[columns.length];
      for (int i = 0; i < columns.length; i++) cells[i] = row.getValues()[columns[i]];
      result.add(new Row(HEADER, row.getKey(), cells));
    }
    return result;
  }

  private static void assertRows(String what, List<Row> expected, RowStream actual)
      throws Exception {
    try (RowStream stream = actual) {
      for (int r = 0; r < expected.size(); r++) {
        assertTrue(stream.hasNext(), what + ": missing row " + r);
        Row row = stream.next();
        assertEquals(expected.get(r).getKey(), row.getKey(), what + ": key of row " + r);
        Object[] a = expected.get(r).getValues(), b = row.getValues();
        assertEquals(a.length, b.length, what);
        for (int i = 0; i < a.length; i++) {
          if (a[i] instanceof byte[])
            assertArrayEquals((byte[]) a[i], (byte[]) b[i], what + ": row " + r + " cell " + i);
          else assertEquals(a[i], b[i], what + ": row " + r + " cell " + i);
        }
      }
      assertFalse(stream.hasNext(), what + ": more rows than expected");
    }
  }

  private Path writeRows(List<Row> rows) throws Exception {
    Path file = Files.createTempFile(temp, null, null);
    try (PagedParquetWriter writer = IParquetWriter.builder(file, SCHEMA).buildForPages(FIELDS)) {
      for (Row row : rows) writer.write(row);
    }
    return file;
  }

  /** The same rows, handed over as one array per column, the way a buffer of columns does. */
  private Path writeColumns(List<Row> rows) throws Exception {
    int count = rows.size();
    long[] keys = new long[count];
    Object[] data = new Object[FIELDS.size()];
    boolean[][] present = new boolean[FIELDS.size()][];
    for (int i = 0; i < data.length; i++) {
      boolean[] has = new boolean[count];
      boolean complete = true;
      for (int r = 0; r < count; r++) complete &= has[r] = rows.get(r).getValues()[i] != null;
      if (!complete) present[i] = has;
      switch (FIELDS.get(i).getType()) {
        case DOUBLE:
          {
            double[] a = new double[count];
            for (int r = 0; r < count; r++) if (has[r]) a[r] = (Double) rows.get(r).getValues()[i];
            data[i] = a;
            break;
          }
        case LONG:
          {
            long[] a = new long[count];
            for (int r = 0; r < count; r++) if (has[r]) a[r] = (Long) rows.get(r).getValues()[i];
            data[i] = a;
            break;
          }
        case INTEGER:
          {
            int[] a = new int[count];
            for (int r = 0; r < count; r++) if (has[r]) a[r] = (Integer) rows.get(r).getValues()[i];
            data[i] = a;
            break;
          }
        case FLOAT:
          {
            float[] a = new float[count];
            for (int r = 0; r < count; r++) if (has[r]) a[r] = (Float) rows.get(r).getValues()[i];
            data[i] = a;
            break;
          }
        case BOOLEAN:
          {
            boolean[] a = new boolean[count];
            for (int r = 0; r < count; r++) if (has[r]) a[r] = (Boolean) rows.get(r).getValues()[i];
            data[i] = a;
            break;
          }
        default:
          {
            byte[][] a = new byte[count][];
            for (int r = 0; r < count; r++) a[r] = (byte[]) rows.get(r).getValues()[i];
            data[i] = a;
          }
      }
    }
    for (int r = 0; r < count; r++) keys[r] = rows.get(r).getKey();
    Path file = Files.createTempFile(temp, null, null);
    try (PagedParquetWriter writer = IParquetWriter.builder(file, SCHEMA).buildForPages(FIELDS)) {
      // Half as columns, then rows, then columns again: a writer must cope with both in one file.
      int half = count / 2, rest = Math.min(count, half + 10);
      writer.writeColumns(keys, half, data, present);
      for (int r = half; r < rest; r++) writer.write(rows.get(r));
      if (rest < count) {
        Object[] tail = new Object[data.length];
        boolean[][] tailPresent = new boolean[data.length][];
        for (int i = 0; i < data.length; i++) {
          tail[i] = slice(data[i], rest, count);
          if (present[i] != null) tailPresent[i] = Arrays.copyOfRange(present[i], rest, count);
        }
        writer.writeColumns(Arrays.copyOfRange(keys, rest, count), count - rest, tail, tailPresent);
      }
    }
    return file;
  }

  private static Object slice(Object array, int from, int to) {
    if (array instanceof double[]) return Arrays.copyOfRange((double[]) array, from, to);
    if (array instanceof long[]) return Arrays.copyOfRange((long[]) array, from, to);
    if (array instanceof int[]) return Arrays.copyOfRange((int[]) array, from, to);
    if (array instanceof float[]) return Arrays.copyOfRange((float[]) array, from, to);
    if (array instanceof boolean[]) return Arrays.copyOfRange((boolean[]) array, from, to);
    return Arrays.copyOfRange((byte[][]) array, from, to);
  }

  /** A file as the writer of the library writes it, which is what older segments are. */
  private Path writeRecords(List<Row> rows, WriterVersion version, String codec) throws Exception {
    Path file = Files.createTempFile(temp, null, null);
    try (IParquetWriter writer =
        IParquetWriter.builder(file, SCHEMA)
            .withWriterVersion(version)
            .withCompressionCodec(codec)
            .withRowGroupSize(64 * 1024)
            .withPageSize(4 * 1024)
            .withMaxPaddingSize(0)
            .build()) {
      for (Row row : rows) writer.write(ProjectUtils.toRecord(row));
    }
    return file;
  }

  /** Rows as the record reader of the library assembles them. */
  private static RowStream records(Path file) throws Exception {
    IParquetReader reader = IParquetReader.builder(file).build();
    List<Row> rows = new ArrayList<>();
    try {
      MessageType schema = reader.getSchema();
      for (IRecord record; (record = reader.read()) != null; ) {
        Object[] cells = new Object[FIELDS.size()];
        Long key = null;
        for (Map.Entry<Integer, Object> cell : record) {
          String name = schema.getFieldName(cell.getKey());
          if (name.equals(Constants.KEY)) key = (Long) cell.getValue();
          else cells[Integer.parseInt(name.substring(1))] = cell.getValue();
        }
        rows.add(new Row(HEADER, key, cells));
      }
    } finally {
      reader.close();
    }
    return new cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table(HEADER, rows);
  }

  private static RowStream columnar(Path file, RangeSet<Long> ranges, int... columns)
      throws Exception {
    List<Field> fields = new ArrayList<>();
    List<String> names = new ArrayList<>();
    for (int column : columns) {
      fields.add(FIELDS.get(column));
      names.add("c" + column);
    }
    ParquetMetadata footer = IParquetReader.builder(file).footer();
    return new ParquetColumnarRows(file, footer, new Header(Field.KEY, fields), names, ranges);
  }

  private static int[] all() {
    int[] columns = new int[FIELDS.size()];
    for (int i = 0; i < columns.length; i++) columns[i] = i;
    return columns;
  }

  private static List<RangeSet<Long>> ranges(List<Row> rows) {
    long first = rows.get(0).getKey(), last = rows.get(rows.size() - 1).getKey();
    long some = rows.get(rows.size() / 3).getKey(), more = rows.get(rows.size() * 2 / 3).getKey();
    List<RangeSet<Long>> result = new ArrayList<>();
    result.add(ALL);
    result.add(ImmutableRangeSet.of());
    result.add(ImmutableRangeSet.of(Range.singleton(some)));
    result.add(ImmutableRangeSet.of(Range.singleton(some + 1))); // may or may not be a key
    result.add(ImmutableRangeSet.of(Range.closed(some, more)));
    if (some < more) result.add(ImmutableRangeSet.of(Range.open(some, more)));
    result.add(ImmutableRangeSet.of(Range.atMost(first)));
    result.add(ImmutableRangeSet.of(Range.lessThan(first)));
    result.add(ImmutableRangeSet.of(Range.atLeast(last)));
    result.add(ImmutableRangeSet.of(Range.greaterThan(last)));
    RangeSet<Long> scattered = TreeRangeSet.create();
    scattered.add(Range.closedOpen(first, first + 20));
    scattered.add(Range.openClosed(some, some + 30));
    scattered.add(Range.singleton(more));
    scattered.add(Range.atLeast(last - 5));
    result.add(scattered);
    return result;
  }

  private static void assertReads(String what, Path file, List<Row> rows) throws Exception {
    assertRows(what + " all", rows, columnar(file, ALL, all()));
    for (RangeSet<Long> ranges : ranges(rows)) {
      List<Row> wanted = within(rows, ranges);
      assertRows(what + " " + ranges, wanted, columnar(file, ranges, all()));
      assertRows(what + " one column " + ranges, project(wanted, 8), columnar(file, ranges, 8));
      assertRows(
          what + " some columns " + ranges,
          project(wanted, 6, 0, 7),
          columnar(file, ranges, 6, 0, 7));
    }
  }

  @Test
  public void writtenRowsAreReadBackByTheLibraryAndByColumns() throws Exception {
    // 20000 rows span row groups and pages; a handful fit one page.
    for (int count : new int[] {20000, 4097, 5, 1}) {
      List<Row> rows = rows(count, count);
      Path file = writeRows(rows);
      assertRows(count + " rows, by the library", rows, records(file));
      assertReads(count + " rows", file, rows);
      Path columns = writeColumns(rows);
      assertRows(count + " rows as columns, by the library", rows, records(columns));
      assertReads(count + " rows as columns", columns, rows);
    }
  }

  @Test
  public void anEmptyFileHasNoRows() throws Exception {
    Path file = writeRows(Collections.emptyList());
    assertRows("empty", Collections.emptyList(), records(file));
    assertRows("empty", Collections.emptyList(), columnar(file, ALL, all()));
  }

  @Test
  public void theEncodingFollowsTheValues() throws Exception {
    List<Row> rows = rows(20000, 1);
    ParquetMetadata footer = IParquetReader.builder(writeRows(rows)).footer();
    assertEquals(3, footer.getBlocks().size(), "row groups of 8192 rows");
    BlockMetaData group = footer.getBlocks().get(0);
    assertEquals(8192, group.getRowCount());
    Map<String, ColumnChunkMetaData> chunks = new HashMap<>();
    for (ColumnChunkMetaData chunk : group.getColumns())
      chunks.put(chunk.getPath().toDotString(), chunk);
    assertTrue(chunks.get(Constants.KEY).getEncodings().contains(Encoding.DELTA_BINARY_PACKED));
    assertTrue(chunks.get("c0").getEncodings().contains(Encoding.RLE_DICTIONARY));
    assertTrue(chunks.get("c1").getEncodings().contains(Encoding.DELTA_BINARY_PACKED));
    assertFalse(chunks.get("c2").getEncodings().contains(Encoding.RLE_DICTIONARY));
    assertTrue(chunks.get("c5").getEncodings().contains(Encoding.RLE_DICTIONARY));
    assertFalse(chunks.get("c6").getEncodings().contains(Encoding.RLE_DICTIONARY));
    assertTrue(chunks.get("c9").getEncodings().contains(Encoding.RLE_DICTIONARY));
    // What a reader prunes with: the keys of a row group and the number of missing values.
    assertEquals(rows.get(0).getKey(), chunks.get(Constants.KEY).getStatistics().genericGetMin());
    assertEquals(
        rows.get(8191).getKey(), chunks.get(Constants.KEY).getStatistics().genericGetMax());
    assertEquals(8192, chunks.get("c7").getStatistics().getNumNulls());
    assertEquals(0, chunks.get("c1").getStatistics().getNumNulls());
    assertEquals(1_000_000L, chunks.get("c1").getStatistics().genericGetMin());
  }

  @Test
  public void segmentsOfEarlierVersionsAreStillRead() throws Exception {
    List<Row> rows = rows(12000, 3);
    for (WriterVersion version : WriterVersion.values()) {
      for (String codec : new String[] {"UNCOMPRESSED", "SNAPPY"}) {
        Path file = writeRecords(rows, version, codec);
        assertTrue(IParquetReader.builder(file).footer().getBlocks().size() > 1);
        assertReads(version + " " + codec, file, rows);
      }
    }
  }

  @Test
  public void wideValuesEndARowGroupWhereBufferedRowsWould() throws Exception {
    List<Field> fields =
        Arrays.asList(
            new Field("c0", DataType.BINARY),
            new Field("c1", DataType.BINARY),
            new Field("c2", DataType.LONG));
    Header header = new Header(Field.KEY, fields);
    MessageType schema = ProjectUtils.toMessageType(header);
    // Small values first, so that the size of a row cannot be guessed from the first rows.
    int count = 3000;
    long[] keys = new long[count];
    byte[][] c0 = new byte[count][], c1 = new byte[count][];
    long[] c2 = new long[count];
    boolean[] has = new boolean[count];
    List<Row> rows = new ArrayList<>();
    for (int r = 0; r < count; r++) {
      keys[r] = r * 2L;
      c0[r] = new byte[r < 1200 ? 10 : 8 * 1024];
      Arrays.fill(c0[r], (byte) r);
      if (has[r] = r % 3 != 0) {
        c1[r] = new byte[r < 1200 ? 3 : 8 * 1024];
        Arrays.fill(c1[r], (byte) (r + 1));
      }
      c2[r] = r;
      rows.add(new Row(header, keys[r], new Object[] {c0[r], c1[r], c2[r]}));
    }
    Path asRows = Files.createTempFile(temp, null, null),
        asColumns = Files.createTempFile(temp, null, null);
    try (PagedParquetWriter writer = IParquetWriter.builder(asRows, schema).buildForPages(fields)) {
      for (Row row : rows) writer.write(row);
    }
    try (PagedParquetWriter writer =
        IParquetWriter.builder(asColumns, schema).buildForPages(fields)) {
      writer.writeColumns(
          keys, count, new Object[] {c0, c1, c2}, new boolean[][] {null, has, null});
    }
    List<Long> expected = new ArrayList<>();
    for (Path file : new Path[] {asRows, asColumns}) {
      ParquetMetadata footer = IParquetReader.builder(file).footer();
      List<Long> groups = new ArrayList<>();
      for (BlockMetaData group : footer.getBlocks()) {
        groups.add(group.getRowCount());
        assertTrue(group.getTotalByteSize() < (9L << 20), file + ": " + group.getTotalByteSize());
      }
      assertTrue(groups.size() >= 3, groups.toString());
      if (expected.isEmpty()) expected.addAll(groups);
      assertEquals(expected, groups);
      assertRows(
          file.toString(),
          rows,
          new ParquetColumnarRows(file, footer, header, Arrays.asList("c0", "c1", "c2"), ALL));
    }
  }

  @Test
  public void aFileWithoutAKeyIsRefusedAndNotLeftOpen() throws Exception {
    List<Field> fields = Collections.singletonList(new Field("c0", DataType.LONG));
    Header keyless = new Header(fields);
    Path file = Files.createTempFile(temp, null, null);
    try (IParquetWriter writer =
        IParquetWriter.builder(file, ProjectUtils.toMessageType(keyless)).build()) {
      writer.write(ProjectUtils.toRecord(new Row(keyless, new Object[] {1L})));
    }
    ParquetMetadata footer = IParquetReader.builder(file).footer();
    assertThrows(
        java.io.IOException.class,
        () ->
            new ParquetColumnarRows(
                file, footer, new Header(Field.KEY, fields), Collections.singletonList("c0"), ALL));
    // On Windows a file that is still open cannot be deleted.
    java.nio.file.Files.delete(file);
  }
}
