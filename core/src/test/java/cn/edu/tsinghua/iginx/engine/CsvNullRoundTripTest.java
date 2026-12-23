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
package cn.edu.tsinghua.iginx.engine;

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.shared.data.write.RawDataType;
import cn.edu.tsinghua.iginx.engine.shared.file.read.ImportCsv;
import cn.edu.tsinghua.iginx.sql.statement.InsertStatement;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.junit.Test;

public class CsvNullRoundTripTest {
  private final CSVFormat format = CsvInsertReader.inputFormat(new ImportCsv("in.csv"));

  @Test
  public void missingCellsAndEncodedTextAreDistinct() throws Exception {
    InsertStatement target = new InsertStatement(RawDataType.NonAlignedRow);
    target.setPrefixPath("dst");
    String csv =
        "key,NULL\n1,NULL\n2,null\n3,\n4,\"NULL\"\n5,~iginx~NULL\n6,~iginx~null\n"
            + "7,~iginx~NuLl\n8,~iginx~\n9,~iginx~~iginx~NULL\n10,~iginx~old\n";
    try (CSVParser parser = CSVParser.parse(csv, format)) {
      List<CSVRecord> rows = parser.getRecords();
      CsvInsertReader reader = new CsvInsertReader(target, rows.get(0), null, format);
      assertTrue(reader.loadBatch(rows.subList(1, rows.size()), 0, 0));
      assertEquals(Collections.singletonList("dst.NULL"), target.getPaths());
      assertEquals(Collections.singletonList(DataType.BINARY), target.getTypes());
      for (int i = 0; i < 2; i++) {
        assertFalse(target.getBitmaps().get(i).get(0));
      }
      String[] expected = {"", "NULL", "NULL", "null", "NuLl", "", "~iginx~NULL", "~iginx~old"};
      for (int i = 0; i < expected.length; i++) {
        assertTrue(target.getBitmaps().get(i + 2).get(0));
        Object[] packed = (Object[]) target.getValues()[i + 2];
        assertArrayEquals(expected[i].getBytes(StandardCharsets.UTF_8), (byte[]) packed[0]);
      }
    }
  }

  @Test
  public void emptyTextAndMissingNumbersKeepTheirPositionsAfterSorting() throws Exception {
    InsertStatement target = new InsertStatement(RawDataType.NonAlignedRow);
    target.setPrefixPath("dst");
    String csv = "z,KEY,a,`key`\n,3,,x\ntext,1,12,\n,2,,y\n,4,,\n";
    try (CSVParser parser = CSVParser.parse(csv, format)) {
      List<CSVRecord> rows = parser.getRecords();
      CsvInsertReader reader = new CsvInsertReader(target, rows.get(0), null, format);
      assertTrue(reader.loadBatch(rows.subList(1, 4), 0, 0));
      assertEquals(Arrays.asList("dst.a", "dst.key", "dst.z"), target.getPaths());
      assertEquals(
          Arrays.asList(DataType.INTEGER, DataType.BINARY, DataType.BINARY), target.getTypes());
      assertEquals(Arrays.asList(1L, 2L, 3L), target.getKeys());
      assertArrayEquals(
          new Object[] {12, new byte[0], "text".getBytes(StandardCharsets.UTF_8)},
          (Object[]) target.getValues()[0]);
      for (int i = 1; i <= 2; i++) {
        assertFalse(target.getBitmaps().get(i).get(0));
        assertTrue(target.getBitmaps().get(i).get(1));
        assertTrue(target.getBitmaps().get(i).get(2));
        assertArrayEquals(
            new Object[] {(i == 1 ? "y" : "x").getBytes(StandardCharsets.UTF_8), new byte[0]},
            (Object[]) target.getValues()[i]);
      }
      assertTrue(reader.loadBatch(rows.subList(4, 5), 3, 0));
      assertFalse(target.getBitmaps().get(0).get(0));
      assertArrayEquals(new Object[] {new byte[0], new byte[0]}, (Object[]) target.getValues()[0]);
    }
  }

  @Test
  public void unknownColumnsAreNotCreatedUntilTheirFirstValue() throws Exception {
    InsertStatement target = new InsertStatement(RawDataType.NonAlignedRow);
    target.setPrefixPath("dst");
    target.setPath("z", Collections.singletonMap("tag", "last"));
    target.setPath("a", Collections.singletonMap("tag", "first"));
    CsvInsertReader reader = new CsvInsertReader(target, null, null, format);
    try (CSVParser parser =
        CSVParser.parse("4,true,NULL\n1,false,\n7,true,17\n2,false,12", format)) {
      List<CSVRecord> rows = parser.getRecords();
      assertTrue(reader.loadBatch(rows.subList(0, 2), 0, 0));
      assertEquals(Collections.singletonList("dst.z"), target.getPaths());
      assertEquals(Collections.singletonList(DataType.BOOLEAN), target.getTypes());
      assertEquals("last", target.getTagsList().get(0).get("tag"));
      assertEquals(1, target.getBitmaps().get(0).getSize());
      assertArrayEquals(new Object[] {false}, (Object[]) target.getValues()[0]);
      assertTrue(reader.loadBatch(rows.subList(2, 4), 2, 0));
      assertEquals(Arrays.asList("dst.a", "dst.z"), target.getPaths());
      assertEquals(Arrays.asList(DataType.INTEGER, DataType.BOOLEAN), target.getTypes());
      assertEquals("first", target.getTagsList().get(0).get("tag"));
      assertEquals(Arrays.asList(2L, 7L), target.getKeys());
      assertArrayEquals(new Object[] {12, false}, (Object[]) target.getValues()[0]);
    }
  }

  @Test
  public void entirelyUntypedBatchDoesNotRouteButConsumesFilePositions() throws Exception {
    InsertStatement target = new InsertStatement(RawDataType.NonAlignedRow);
    target.setPrefixPath("dst");
    try (CSVParser parser = CSVParser.parse("x\nNULL\nnull\n9", format)) {
      List<CSVRecord> rows = parser.getRecords();
      CsvInsertReader reader = new CsvInsertReader(target, rows.get(0), null, format);
      assertFalse(reader.loadBatch(rows.subList(1, 3), 0, 10));
      assertTrue(target.getTypes().isEmpty());
      assertTrue(reader.loadBatch(rows.subList(3, 4), 2, 10));
      assertEquals(Collections.singletonList(12L), target.getKeys());
      assertEquals(Collections.singletonList(DataType.INTEGER), target.getTypes());
    }
  }
}
