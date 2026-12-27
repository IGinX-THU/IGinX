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
package cn.edu.tsinghua.iginx.utils;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import cn.edu.tsinghua.iginx.thrift.DataType;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.junit.Test;

public class CSVValueReaderTest {
  private static final CSVFormat FORMAT =
      CSVUtils.getInputFormat(CSVFormat.Builder.create(CSVFormat.DEFAULT), '"');

  private static List<CSVRecord> parse(String csv) throws IOException {
    try (CSVParser parser = CSVParser.parse(csv, FORMAT)) {
      return parser.getRecords();
    }
  }

  @Test
  public void typesAreInferredFromTheFirstValueOfEachColumn() throws IOException {
    CSVValueReader reader = new CSVValueReader(FORMAT, new int[] {1, -1, 0}, 2);
    List<CSVRecord> batch = parse("NULL,skipped,\n7,skipped,\"NULL\"\n");
    Object[][] values = new Object[2][2];
    reader.readRow(batch, 0, values);
    assertEquals(Arrays.asList(null, null), reader.getTypes());
    assertArrayEquals(new Object[] {null, null}, values[0]);

    reader.readRow(batch, 1, values);
    assertEquals(Arrays.asList(DataType.BINARY, DataType.INTEGER), reader.getTypes());
    assertArrayEquals(new Object[] {"NULL".getBytes(), 7}, values[1]);
    // The blank before the first text turns out to be empty text, but NULL stays missing.
    assertArrayEquals(new Object[] {new byte[0], null}, values[0]);
  }

  @Test
  public void failuresNameTheLine() throws IOException {
    CSVValueReader reader = new CSVValueReader(FORMAT, new int[] {0}, 1);
    List<CSVRecord> batch = parse("1\n~iginx~\nabc\n");
    Object[][] values = new Object[3][1];
    reader.readRow(batch, 0, values);
    IllegalArgumentException text =
        assertThrows(IllegalArgumentException.class, () -> reader.readRow(batch, 1, values));
    assertEquals("CSV text in a non-text column at line: 2", text.getMessage());
    IllegalArgumentException number =
        assertThrows(IllegalArgumentException.class, () -> reader.readRow(batch, 2, values));
    assertEquals("Invalid CSV data at line: 3", number.getMessage());
  }
}
