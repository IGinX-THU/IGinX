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

import cn.edu.tsinghua.iginx.thrift.DataType;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVRecord;
import org.apache.commons.csv.QuoteMode;

/**
 * Converts the cells of CSV records to typed values. The type of a column is inferred from its
 * first value and kept for all the following records, also across batches.
 */
public final class CSVValueReader {

  private final int[] fieldIndex;
  private final List<DataType> types;
  private final boolean distinguishesQuotedNull;

  /**
   * @param fieldIndex the index of the value for each column of the file, or -1 to skip the column
   * @param fieldNum the number of values in a row
   */
  public CSVValueReader(CSVFormat format, int[] fieldIndex, int fieldNum) {
    this.fieldIndex = fieldIndex;
    this.types = new ArrayList<>(Collections.nCopies(fieldNum, null));
    this.distinguishesQuotedNull =
        "NULL".equals(format.getNullString()) && format.getQuoteMode() == QuoteMode.ALL_NON_NULL;
  }

  /** The inferred type of each value, null for a column without any value yet. */
  public List<DataType> getTypes() {
    return types;
  }

  /**
   * Read a record of the batch into the same row of values, leaving missing values null.
   *
   * @throws IllegalArgumentException if a cell cannot be converted to the type of its column
   */
  public void readRow(List<CSVRecord> batch, int row, Object[][] values) {
    CSVRecord record = batch.get(row);
    for (int file = 0; file < fieldIndex.length; file++) {
      int field = fieldIndex[file];
      String value = record.get(file);
      if (field < 0 || value == null) {
        continue;
      }
      DataType type = types.get(field);
      if (value.isEmpty() && type != DataType.BINARY) {
        continue;
      }
      boolean literal = distinguishesQuotedNull && value.equals("NULL");
      if (CSVTextCodec.isEncoded(value)) {
        value = CSVTextCodec.decode(value);
        literal = true;
      } else if (!literal && value.equalsIgnoreCase("null")) {
        continue;
      }
      if (literal && type != null && type != DataType.BINARY) {
        throw new IllegalArgumentException(
            "CSV text in a non-text column at line: " + record.getRecordNumber());
      }
      try {
        if (type == null) {
          type = literal ? DataType.BINARY : DataTypeInferenceUtils.getInferredDataType(value);
          types.set(field, type);
          if (type == DataType.BINARY) {
            restoreLeadingEmptyText(batch, values, file, row);
          }
        }
        values[row][field] = parseValue(value, type);
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException(
            "Invalid CSV data at line: " + record.getRecordNumber(), e);
      }
    }
  }

  // A blank cannot determine the type. Once the column is known to be text, restore only
  // raw empty fields (not null markers) in the original, unsorted batch.
  private void restoreLeadingEmptyText(
      List<CSVRecord> batch, Object[][] values, int file, int firstTextRow) {
    for (int row = 0; row < firstTextRow; row++) {
      if ("".equals(batch.get(row).get(file))) {
        values[row][fieldIndex[file]] = new byte[0];
      }
    }
  }

  private static Object parseValue(String value, DataType type) {
    switch (type) {
      case BOOLEAN:
        return Boolean.parseBoolean(value);
      case INTEGER:
        return Integer.parseInt(value);
      case LONG:
        return Long.parseLong(value);
      case FLOAT:
        return Float.parseFloat(value);
      case DOUBLE:
        return Double.parseDouble(value);
      case BINARY:
        return value.getBytes(StandardCharsets.UTF_8);
      default:
        throw new IllegalArgumentException("Unsupported CSV type: " + type);
    }
  }
}
