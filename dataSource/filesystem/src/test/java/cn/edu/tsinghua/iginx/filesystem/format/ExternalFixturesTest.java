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
package cn.edu.tsinghua.iginx.filesystem.format;

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.filesystem.format.arrow.ArrowFormat;
import cn.edu.tsinghua.iginx.filesystem.format.csv.CsvFormat;
import cn.edu.tsinghua.iginx.filesystem.format.parquet.ParquetFormat;
import com.typesafe.config.ConfigFactory;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.junit.Test;

public class ExternalFixturesTest {
  private static final Path ROOT = Paths.get("src/test/resources/filelsm");
  private static final byte[] RAW = {0, (byte) 255};

  @Test
  public void crossReadDecimalTimestampDictionaryAndNulls() throws Exception {
    for (String name :
        Arrays.asList(
            "none.parquet",
            "snappy.parquet",
            "gzip.parquet",
            "zstd.parquet",
            "lz4.parquet",
            "brotli.parquet",
            "lz4.feather",
            "stream.ipc")) {
      FileFormat format = name.endsWith(".parquet") ? new ParquetFormat() : new ArrowFormat();
      Path path = ROOT.resolve(name);
      assertThrows(
          name,
          IOException.class,
          () -> format.newReader("p", path, ConfigFactory.parseString("nested=FAIL")));
      try (FileFormat.Reader reader = format.newReader("p", path, ConfigFactory.empty())) {
        List<String> fields = new ArrayList<>(reader.find(Collections.singletonList("*")).keySet());
        assertEquals(name, 8, fields.size());
        assertFalse(fields.contains("p.list"));
        try (RowStream rows = reader.read(fields, null)) {
          Row first = rows.next();
          assertEquals(name, 0, first.getKey());
          assertEquals(name, 10L, first.getValue("p.key"));
          assertEquals(name, 1000000001L, first.getValue("p.stamp"));
          assertEquals(name, 2, ((Number) first.getValue("p.day")).intValue());
          assertEquals(name, 12.30, first.getValue("p.low"));
          assertArrayEquals(
              name,
              "1234567890123456.78".getBytes(StandardCharsets.UTF_8),
              (byte[]) first.getValue("p.high"));
          assertArrayEquals(
              name, "中文".getBytes(StandardCharsets.UTF_8), (byte[]) first.getValue("p.label"));
          assertArrayEquals(name, RAW, (byte[]) first.getValue("p.fixed"));
          assertNull(name, first.getValue("p.bytes"));
          assertArrayEquals(name, new byte[0], (byte[]) rows.next().getValue("p.bytes"));
          Row last = rows.next();
          assertEquals(name, 2L, last.getKey());
          assertArrayEquals(name, RAW, (byte[]) last.getValue("p.bytes"));
          assertFalse(name, rows.hasNext());
        }
      }
    }
  }

  @Test
  public void sparkInt96AndDecimal() throws Exception {
    Path path = ROOT.resolve("spark.parquet");
    FileFormat format = new ParquetFormat();
    try (FileFormat.Reader reader = format.newReader("p", path, ConfigFactory.empty())) {
      List<String> fields = new ArrayList<>(reader.find(Collections.singletonList("*")).keySet());
      assertEquals(
          new HashSet<>(Arrays.asList("p.id", "p.stamp", "p.price")), new HashSet<>(fields));
      try (RowStream rows = reader.read(fields, null)) {
        Row row = rows.next();
        assertEquals(10L, row.getValue("p.id"));
        assertEquals(1000001000L, row.getValue("p.stamp"));
        assertEquals(12.30, row.getValue("p.price"));
        assertFalse(rows.hasNext());
      }
    }
  }

  @Test
  public void timestampPhysicalValue() throws Exception {
    for (String name : Arrays.asList("duckdb.parquet", "polars.parquet", "polars.feather")) {
      FileFormat format = name.endsWith(".parquet") ? new ParquetFormat() : new ArrowFormat();
      try (FileFormat.Reader reader =
              format.newReader("p", ROOT.resolve(name), ConfigFactory.empty());
          RowStream rows = reader.read(Arrays.asList("p.id", "p.stamp"), null)) {
        Row row = rows.next();
        assertEquals(name, 10L, row.getValue("p.id"));
        assertEquals(name, 1000000L, row.getValue("p.stamp"));
        assertFalse(rows.hasNext());
      }
    }
  }

  @Test
  public void csvCharsets() throws Exception {
    for (String name : Arrays.asList("gbk.csv", "bom.csv")) {
      try (FileFormat.Reader reader =
              new CsvFormat()
                  .newReader(
                      "p",
                      ROOT.resolve(name),
                      ConfigFactory.parseString(name.startsWith("gbk") ? "charset=GBK" : ""));
          RowStream rows = reader.read(Arrays.asList("p.编号", "p.名称"), null)) {
        Row row = rows.next();
        assertArrayEquals("1".getBytes(StandardCharsets.UTF_8), (byte[]) row.getValue("p.编号"));
        assertArrayEquals("测试".getBytes(StandardCharsets.UTF_8), (byte[]) row.getValue("p.名称"));
      }
    }
  }
}
