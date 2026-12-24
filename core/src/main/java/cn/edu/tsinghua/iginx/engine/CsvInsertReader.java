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

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_NAME;
import static cn.edu.tsinghua.iginx.sql.utils.StringEscapeUtil.unescapeStringLiteral;
import static cn.edu.tsinghua.iginx.utils.StringUtils.replaceSpecialCharsWithUnderscore;
import static cn.edu.tsinghua.iginx.utils.StringUtils.tryParse2Key;

import cn.edu.tsinghua.iginx.engine.shared.exception.StatementExecutionException;
import cn.edu.tsinghua.iginx.engine.shared.file.read.ImportCsv;
import cn.edu.tsinghua.iginx.sql.statement.InsertStatement;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.DataTypeInferenceUtils;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.util.*;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVRecord;
import org.apache.commons.csv.QuoteMode;

/** File positions and inferred types stay in file order across independently sorted batches. */
final class CsvInsertReader {
  private static final String TEXT_PREFIX = "~iginx~";
  private final InsertStatement target;
  private final int keyIndex;
  private final int[] fieldIndex;
  private final Integer[] columns;
  private final List<String> sortedPaths;
  private final List<Map<String, String>> sortedTags;
  private final List<DataType> types;
  private final boolean distinguishesQuotedNull;

  static CSVFormat inputFormat(ImportCsv csv) {
    char quote = csv.getCsvFile().getQuote();
    // In strict mode Commons CSV maps bare NULL to Java null but keeps "NULL" as a string.
    return csv.getCSVBuilder()
        .setQuote(quote == '\0' ? '"' : quote)
        .setNullString("NULL")
        .setQuoteMode(QuoteMode.ALL_NON_NULL)
        .build();
  }

  static String headerName(String name) {
    // Null markers are only meaningful in data, never in the file's column names.
    return name == null ? "NULL" : name;
  }

  static String batchFailure(List<CSVRecord> records, long committed, String reason) {
    return "CSV batch lines "
        + records.get(0).getRecordNumber()
        + "-"
        + records.get(records.size() - 1).getRecordNumber()
        + ": "
        + reason
        + " Previously committed rows: "
        + committed;
  }

  CsvInsertReader(InsertStatement target, CSVRecord header, String keyName)
      throws StatementExecutionException {
    this(target, header, keyName, CSVFormat.DEFAULT);
  }

  CsvInsertReader(InsertStatement target, CSVRecord header, String keyName, CSVFormat format)
      throws StatementExecutionException {
    this.target = target;
    distinguishesQuotedNull =
        "NULL".equals(format.getNullString()) && format.getQuoteMode() == QuoteMode.ALL_NON_NULL;
    // An explicit SQL column list always consumes the first file column as KEY.
    keyIndex = header == null ? 0 : findKey(header, keyName);
    int width = header == null ? target.getPaths().size() + 1 : header.size();
    fieldIndex = new int[width];
    Set<String> paths = new HashSet<>();
    int field = 0;
    for (int file = 0; file < width; file++) {
      if (file == keyIndex) {
        fieldIndex[file] = -1;
        continue;
      }
      fieldIndex[file] = field++;
      if (header != null) {
        String path = normalizePath(headerName(header.get(file)));
        if (path.isEmpty() || !paths.add(path)) {
          throw new StatementExecutionException("Empty or duplicate CSV target: " + path);
        }
        target.setPath(path, target.getGlobalTags());
      }
    }
    if (field == 0) {
      throw new StatementExecutionException("CSV import requires at least one value column.");
    }
    columns = target.sortColumns();
    sortedPaths = target.getPaths();
    sortedTags = target.getTagsList();
    types = new ArrayList<>(Collections.nCopies(field, null));
  }

  private static int findKey(CSVRecord header, String keyName) throws StatementExecutionException {
    int key = -1;
    for (int i = 0; i < header.size(); i++) {
      String raw = headerName(header.get(i));
      if (keyName == null ? KEY_NAME.equalsIgnoreCase(raw) : keyName.equals(raw)) {
        if (key >= 0) {
          throw new StatementExecutionException("Ambiguous CSV key column: " + raw);
        }
        key = i;
      }
    }
    if (keyName != null && key < 0) {
      throw new StatementExecutionException("The specified key column is not in file: " + keyName);
    }
    return key;
  }

  private static String normalizePath(String raw) {
    // Exported ordinary names can be either `key` or qualified, e.g. a.`KeY`.
    int last = raw.startsWith("`") ? 0 : raw.lastIndexOf('.') + 1;
    if (raw.length() >= last + 2 && raw.charAt(last) == '`' && raw.endsWith("`")) {
      raw = raw.substring(0, last) + unescapeStringLiteral(raw.substring(last));
    }
    return replaceSpecialCharsWithUnderscore(raw);
  }

  // Only consume encodings emitted by the clients. Existing "~iginx~other" stays unchanged.
  private static boolean escapedText(String value) {
    if (!value.startsWith(TEXT_PREFIX)) {
      return false;
    }
    String text = value.substring(TEXT_PREFIX.length());
    return text.isEmpty() || text.equalsIgnoreCase("null") || text.startsWith(TEXT_PREFIX);
  }

  /** Returns false if no typed column is available to route yet. */
  boolean loadBatch(List<CSVRecord> records, long count, long keyBase)
      throws StatementExecutionException {
    List<Long> keys = new ArrayList<>(records.size());
    List<Long> recordNumbers = new ArrayList<>(records.size());
    Object[][] values = new Object[records.size()][types.size()];
    for (int i = 0; i < records.size(); i++) {
      CSVRecord record = records.get(i);
      recordNumbers.add(record.getRecordNumber());
      // An explicit list may intentionally consume only a prefix of the file.
      if (record.size() < fieldIndex.length) {
        throw new StatementExecutionException(
            "The paths' size doesn't match csv data at line: " + record.getRecordNumber());
      }
      try {
        if (keyIndex >= 0 && record.get(keyIndex) == null) {
          throw new StatementExecutionException(
              "Missing CSV key at line: " + record.getRecordNumber());
        }
        long key = keyIndex < 0 ? Math.addExact(count, i) : tryParse2Key(record.get(keyIndex));
        try {
          keys.add(InsertStatement.offsetKey(key, keyBase));
        } catch (StatementExecutionException e) {
          throw new StatementExecutionException(
              "Invalid CSV key at line: " + record.getRecordNumber() + ". " + e.getMessage(), e);
        }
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
          if (escapedText(value)) {
            value = value.substring(TEXT_PREFIX.length());
            literal = true;
          } else if (!literal && value.equalsIgnoreCase("null")) {
            continue;
          }
          if (type == null) {
            type = literal ? DataType.BINARY : DataTypeInferenceUtils.getInferredDataType(value);
            types.set(field, type);
            if (type == DataType.BINARY) {
              restoreLeadingEmptyText(records, values, file, i);
            }
          } else if (literal && type != DataType.BINARY) {
            throw new StatementExecutionException(
                "CSV text in a non-text column at line: " + record.getRecordNumber());
          }
          values[i][field] = parseValue(value, type);
        }
      } catch (IllegalArgumentException | DateTimeException | ArithmeticException e) {
        throw new StatementExecutionException(
            "Invalid CSV data at line: " + record.getRecordNumber(), e);
      }
    }
    // Do not create a BINARY column just because its first non-null value is in a later batch.
    // Filter the sorted positions together, retaining the original file indices for the values.
    List<Integer> active = new ArrayList<>();
    List<String> paths = new ArrayList<>();
    List<Map<String, String>> tags = new ArrayList<>();
    for (int i = 0; i < columns.length; i++) {
      if (types.get(columns[i]) != null) {
        active.add(columns[i]);
        paths.add(sortedPaths.get(i));
        tags.add(sortedTags.get(i));
      }
    }
    target.setPaths(paths);
    target.setTagsList(tags);
    target.setKeys(keys);
    target.setCsvRecordNumbers(recordNumbers);
    target.setValues(values);
    target.setTypes(types);
    target.sortRows(active.toArray(new Integer[0]), false);
    return !active.isEmpty() && !keys.isEmpty();
  }

  // A blank cannot determine the type. Once the column is known to be text, restore only
  // raw empty fields (not null markers) in the original, unsorted batch.
  private void restoreLeadingEmptyText(
      List<CSVRecord> records, Object[][] values, int file, int firstTextRow) {
    for (int row = 0; row < firstTextRow; row++) {
      if ("".equals(records.get(row).get(file))) {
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
