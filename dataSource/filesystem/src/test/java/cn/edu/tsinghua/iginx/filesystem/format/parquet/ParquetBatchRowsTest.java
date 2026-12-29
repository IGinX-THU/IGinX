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

import static org.junit.Assert.*;
import static shaded.iginx.org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.*;

import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.BoolFilter;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import shaded.iginx.org.apache.parquet.ParquetWriteOptions;
import shaded.iginx.org.apache.parquet.bytes.HeapByteBufferAllocator;
import shaded.iginx.org.apache.parquet.column.ParquetProperties.WriterVersion;
import shaded.iginx.org.apache.parquet.hadoop.CodecFactory;
import shaded.iginx.org.apache.parquet.hadoop.ParquetFileWriter;
import shaded.iginx.org.apache.parquet.hadoop.ParquetRecordWriter;
import shaded.iginx.org.apache.parquet.hadoop.metadata.CompressionCodecName;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ParquetMetadata;
import shaded.iginx.org.apache.parquet.io.LocalOutputFile;
import shaded.iginx.org.apache.parquet.io.api.Binary;
import shaded.iginx.org.apache.parquet.io.api.RecordConsumer;
import shaded.iginx.org.apache.parquet.io.api.RecordDematerializer;
import shaded.iginx.org.apache.parquet.schema.LogicalTypeAnnotation;
import shaded.iginx.org.apache.parquet.schema.MessageType;
import shaded.iginx.org.apache.parquet.schema.Types;

/**
 * Parquet files of other programs: the reader that decodes flat columns in batches must return
 * exactly what the reader that assembles a record per row returns.
 */
public class ParquetBatchRowsTest {
  @Rule public TemporaryFolder temp = new TemporaryFolder();

  // Every physical type, and the logical types that are converted on the way in.
  private static final MessageType SCHEMA =
      Types.buildMessage()
          .required(INT64)
          .named("id")
          .optional(INT32)
          .named("i32")
          .optional(INT64)
          .named("i64")
          .optional(FLOAT)
          .named("f32")
          .optional(DOUBLE)
          .named("f64")
          .optional(BOOLEAN)
          .named("flag")
          .optional(BINARY)
          .as(LogicalTypeAnnotation.stringType())
          .named("text")
          .optional(BINARY)
          .named("category")
          .optional(INT96)
          .named("ts96")
          .optional(FIXED_LEN_BYTE_ARRAY)
          .length(6)
          .named("fixed")
          .optional(INT32)
          .as(LogicalTypeAnnotation.decimalType(2, 9))
          .named("dec9")
          .optional(INT64)
          .as(LogicalTypeAnnotation.decimalType(4, 15))
          .named("dec15")
          .optional(INT64)
          .as(LogicalTypeAnnotation.decimalType(3, 18))
          .named("dec18")
          .optional(FIXED_LEN_BYTE_ARRAY)
          .length(16)
          .as(LogicalTypeAnnotation.decimalType(5, 30))
          .named("dec30")
          .optional(BINARY)
          .as(LogicalTypeAnnotation.decimalType(1, 12))
          .named("decbin")
          .required(DOUBLE)
          .named("req")
          .optional(INT64)
          .named("walk")
          .optional(DOUBLE)
          .named("empty")
          .named("generated");

  private static final class Rows extends RecordDematerializer<Object[]> {
    private RecordConsumer out;

    @Override
    public void setRecordConsumer(RecordConsumer consumer) {
      out = consumer;
    }

    @Override
    public MessageType getSchema() {
      return SCHEMA;
    }

    @Override
    public Map<String, String> getExtraMetaData() {
      return Collections.emptyMap();
    }

    @Override
    public void write(Object[] row) {
      out.startMessage();
      for (int i = 0; i < row.length; i++) {
        Object value = row[i];
        if (value == null) continue;
        String name = SCHEMA.getFieldName(i);
        out.startField(name, i);
        switch (SCHEMA.getType(i).asPrimitiveType().getPrimitiveTypeName()) {
          case INT32:
            out.addInteger((Integer) value);
            break;
          case INT64:
            out.addLong((Long) value);
            break;
          case FLOAT:
            out.addFloat((Float) value);
            break;
          case DOUBLE:
            out.addDouble((Double) value);
            break;
          case BOOLEAN:
            out.addBoolean((Boolean) value);
            break;
          default:
            out.addBinary(Binary.fromConstantByteArray((byte[]) value));
        }
        out.endField(name, i);
      }
      out.endMessage();
    }
  }

  private static Object[] row(long id, Random random, double nulls, long[] walk) {
    Object[] v = new Object[SCHEMA.getFieldCount()];
    v[0] = id;
    if (random.nextDouble() >= nulls)
      v[1] = random.nextInt(7) == 0 ? random.nextInt() : random.nextInt(50);
    if (random.nextDouble() >= nulls)
      v[2] = random.nextBoolean() ? random.nextLong() : (long) random.nextInt(1000);
    if (random.nextDouble() >= nulls)
      v[3] = random.nextInt(5) == 0 ? Float.NaN : (float) (random.nextInt(300) / 10.0);
    if (random.nextDouble() >= nulls)
      v[4] = random.nextInt(3) == 0 ? random.nextGaussian() : random.nextInt(200) / 4.0;
    if (random.nextDouble() >= nulls) v[5] = random.nextInt(10) < 7;
    if (random.nextDouble() >= nulls) {
      byte[] text = new byte[random.nextInt(40)];
      for (int i = 0; i < text.length; i++) text[i] = (byte) ('a' + random.nextInt(26));
      v[6] = text;
    }
    if (random.nextDouble() >= nulls)
      v[7] = ("cat-" + random.nextInt(12)).getBytes(StandardCharsets.UTF_8);
    if (random.nextDouble() >= nulls)
      v[8] =
          ByteBuffer.allocate(12)
              .order(ByteOrder.LITTLE_ENDIAN)
              .putLong((long) (random.nextDouble() * 86399e9))
              .putInt(2440588 + random.nextInt(40000))
              .array();
    if (random.nextDouble() >= nulls) {
      byte[] fixed = new byte[6];
      random.nextBytes(fixed);
      v[9] = fixed;
    }
    if (random.nextDouble() >= nulls) v[10] = random.nextInt(2_000_000_000) - 1_000_000_000;
    if (random.nextDouble() >= nulls) v[11] = random.nextLong() % 1_000_000_000_000_000L;
    if (random.nextDouble() >= nulls) v[12] = random.nextLong() % 1_000_000_000_000_000_000L;
    if (random.nextDouble() >= nulls) {
      byte[] unscaled =
          new BigInteger(100, random).subtract(BigInteger.ONE.shiftLeft(99)).toByteArray();
      byte[] fixed = new byte[16];
      Arrays.fill(fixed, (byte) (unscaled[0] < 0 ? -1 : 0));
      System.arraycopy(unscaled, 0, fixed, 16 - unscaled.length, unscaled.length);
      v[13] = fixed;
    }
    if (random.nextDouble() >= nulls)
      v[14] = BigInteger.valueOf(random.nextLong() % 1_000_000_000_000L).toByteArray();
    v[15] = random.nextInt(4) == 0 ? -0.0 : random.nextInt(1000) / 8.0;
    if (random.nextDouble() >= nulls) v[16] = walk[0] += random.nextInt(21) - 10;
    return v;
  }

  private Path write(
      String name,
      int rows,
      WriterVersion version,
      String codec,
      boolean dictionary,
      int pageSize,
      long groupSize,
      double nulls)
      throws Exception {
    ParquetWriteOptions.Builder options = ParquetWriteOptions.builder();
    options
        .asParquetPropertiesBuilder()
        .withWriterVersion(version)
        .withDictionaryEncoding(dictionary)
        .withPageSize(pageSize)
        .withMinRowCountForPageSizeCheck(50)
        .withMaxRowCountForPageSizeCheck(500);
    options
        .withRowGroupSize(groupSize)
        .withMaxPaddingSize(0)
        .withCompressor(new CodecFactory().getCompressor(CompressionCodecName.valueOf(codec)));
    ParquetWriteOptions built = options.build();
    Path file = temp.getRoot().toPath().resolve(name + ".parquet");
    ParquetFileWriter out =
        new ParquetFileWriter(
            new LocalOutputFile(file, new HeapByteBufferAllocator(), 1 << 16), built);
    ParquetRecordWriter<Object[]> writer = new ParquetRecordWriter<>(out, new Rows(), built);
    Random random = new Random(name.hashCode());
    long[] walk = {1000};
    for (int i = 0; i < rows; i++) writer.write(row(i * 3L + 7, random, nulls, walk));
    writer.close();
    return file;
  }

  private static List<Object[]> read(
      Path file, List<String> fields, boolean batches, List<String> header) throws Exception {
    ParquetMetadata footer = IParquetReader.builder(file).footer();
    ParquetFormatReader reader =
        new ParquetFormatReader(null, IParquetReader.builder(file), footer, batches ? file : null);
    List<Object[]> result = new ArrayList<>();
    try (RowStream rows = reader.read(fields, new BoolFilter(true))) {
      for (Field field : rows.getHeader().getFields())
        header.add(field.getName() + ":" + field.getType());
      while (rows.hasNext()) {
        Row row = rows.next();
        Object[] cells = new Object[row.getValues().length + 1];
        cells[0] = row.getKey();
        System.arraycopy(row.getValues(), 0, cells, 1, cells.length - 1);
        result.add(cells);
      }
    }
    return result;
  }

  /** Compares the two readers on all columns together and on every column alone. */
  private static long assertSameAsRecords(Path file) throws Exception {
    ParquetMetadata footer = IParquetReader.builder(file).footer();
    List<String> all =
        new ArrayList<>(
            new TreeMap<>(
                    new ParquetFormatReader(null, IParquetReader.builder(file), footer)
                        .find(Collections.singletonList("*")))
                .keySet());
    List<List<String>> projections = new ArrayList<>();
    projections.add(all);
    for (String field : all) projections.add(Collections.singletonList(field));
    long cells = 0;
    for (List<String> fields : projections) {
      String what = file.getFileName() + " " + fields;
      List<String> expectedHeader = new ArrayList<>(), header = new ArrayList<>();
      List<Object[]> expected = read(file, fields, false, expectedHeader);
      List<Object[]> actual = read(file, fields, true, header);
      assertEquals(what, expectedHeader, header);
      assertEquals(what, expected.size(), actual.size());
      for (int r = 0; r < expected.size(); r++) {
        Object[] a = expected.get(r), b = actual.get(r);
        for (int i = 0; i < a.length; i++) {
          cells++;
          if (a[i] instanceof byte[])
            assertArrayEquals(what + " row " + r + " cell " + i, (byte[]) a[i], (byte[]) b[i]);
          else assertEquals(what + " row " + r + " cell " + i, a[i], b[i]);
        }
      }
    }
    return cells;
  }

  @Test
  public void everyTypePageVersionCodecAndEncoding() throws Exception {
    int rows = 6000;
    List<Path> files =
        Arrays.asList(
            write(
                "v1-snappy-dict",
                rows,
                WriterVersion.PARQUET_1_0,
                "SNAPPY",
                true,
                8 << 10,
                256 << 10,
                0.1),
            write(
                "v1-plain",
                rows,
                WriterVersion.PARQUET_1_0,
                "UNCOMPRESSED",
                false,
                64 << 10,
                4 << 20,
                0.1),
            write(
                "v1-gzip-no-nulls",
                rows,
                WriterVersion.PARQUET_1_0,
                "GZIP",
                true,
                1 << 20,
                64 << 20,
                0),
            write(
                "v2-zstd-dict",
                rows,
                WriterVersion.PARQUET_2_0,
                "ZSTD",
                true,
                16 << 10,
                512 << 10,
                0.1),
            write(
                "v2-delta",
                rows,
                WriterVersion.PARQUET_2_0,
                "UNCOMPRESSED",
                false,
                32 << 10,
                1 << 20,
                0.3),
            write(
                "v2-snappy-no-nulls",
                rows,
                WriterVersion.PARQUET_2_0,
                "SNAPPY",
                true,
                1 << 20,
                64 << 20,
                0),
            write(
                "v1-mostly-null",
                rows / 4,
                WriterVersion.PARQUET_1_0,
                "SNAPPY",
                true,
                8 << 10,
                128 << 10,
                0.95));
    for (Path file : files) assertTrue(assertSameAsRecords(file) > rows);
  }

  @Test
  public void filesOfOtherPrograms() throws Exception {
    List<Path> files;
    try (Stream<Path> found = Files.list(Paths.get("src", "test", "resources", "filelsm"))) {
      files =
          found
              .filter(file -> file.toString().endsWith(".parquet"))
              .sorted()
              .collect(Collectors.toList());
    }
    assertTrue(files.size() >= 9);
    for (Path file : files) assertTrue(file.toString(), assertSameAsRecords(file) > 0);
  }

  @Test
  public void flatColumnsAreReadInBatchesAndNestedOnesAsRecords() throws Exception {
    Path flat =
        write("flat", 100, WriterVersion.PARQUET_1_0, "UNCOMPRESSED", true, 1 << 20, 1 << 20, 0);
    ParquetMetadata footer = IParquetReader.builder(flat).footer();
    assertTrue(ParquetBatchRows.supports(footer.getFileMetaData().getSchema()));
    MessageType nested =
        Types.buildMessage()
            .required(INT64)
            .named("id")
            .repeated(INT32)
            .named("values")
            .named("nested");
    assertFalse(ParquetBatchRows.supports(nested));
  }
}
