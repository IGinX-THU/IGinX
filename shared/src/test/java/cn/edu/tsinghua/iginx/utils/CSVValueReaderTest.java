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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import cn.edu.tsinghua.iginx.thrift.DataType;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.junit.jupiter.api.Test;

public class CSVValueReaderTest {

  private static List<CSVRecord> parse(String csv, char quote) throws IOException {
    try (CSVParser parser =
        CSVParser.parse(csv, CSVUtils.getCSVBuilder(",", false, quote, '\\', "\n").build())) {
      return parser.getRecords();
    }
  }

  @Test
  public void typesAreInferredFromTheFirstValueOfEachColumn() throws IOException {
    CSVValueReader reader = new CSVValueReader(new int[] {1, -1, 0}, 2);
    Object[][] values = new Object[1][2];
    reader.readBatch(parse("NULL,skipped,null\n", '\0'), values);
    assertEquals(Arrays.asList(null, null), reader.getTypes());
    assertArrayEquals(new Object[] {null, null}, values[0]);

    values = new Object[3][2];
    reader.readBatch(parse("NULL,skipped,\n7,skipped,text\n,skipped,null\n", '\0'), values);
    assertEquals(Arrays.asList(DataType.BINARY, DataType.INTEGER), reader.getTypes());
    // A blank in a text column is empty text, a blank number is missing.
    assertArrayEquals(new Object[] {new byte[0], null}, values[0]);
    assertArrayEquals(new Object[] {"text".getBytes(), 7}, values[1]);
    assertArrayEquals(new Object[] {null, null}, values[2]);
  }

  @Test
  public void aColumnOfBlanksIsText() throws IOException {
    CSVValueReader reader = new CSVValueReader(new int[] {0, 1}, 2);
    Object[][] values = new Object[2][2];
    reader.readBatch(parse(",null\nnull,NULL\n", '\0'), values);
    assertEquals(Arrays.asList(DataType.BINARY, null), reader.getTypes());
    assertArrayEquals(new Object[] {new byte[0], null}, values[0]);
    assertArrayEquals(new Object[] {null, null}, values[1]);
  }

  @Test
  public void quotesAreTextUnlessTheImportNamesAQuoteCharacter() throws IOException {
    String csv = "\"Heat\" (1995),\"abc\"\n";
    CSVValueReader reader = new CSVValueReader(new int[] {0, 1}, 2);
    Object[][] values = new Object[1][2];
    reader.readBatch(parse(csv, '\0'), values);
    assertArrayEquals(new Object[] {"\"Heat\" (1995)".getBytes(), "\"abc\"".getBytes()}, values[0]);

    reader = new CSVValueReader(new int[] {0}, 1);
    values = new Object[1][1];
    reader.readBatch(parse("\"a,b\"\n", '"'), values);
    assertArrayEquals(new Object[] {"a,b".getBytes()}, values[0]);
  }

  @Test
  public void failuresNameTheLine() throws IOException {
    CSVValueReader reader = new CSVValueReader(new int[] {0}, 1);
    IllegalArgumentException error =
        assertThrows(
            IllegalArgumentException.class,
            () -> reader.readBatch(parse("1\nabc\n", '\0'), new Object[2][1]));
    assertEquals("Invalid CSV data at line: 2", error.getMessage());
    assertEquals(Collections.singletonList(DataType.INTEGER), reader.getTypes());
  }
}
