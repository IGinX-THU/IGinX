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
package cn.edu.tsinghua.iginx.engine.shared.file.read;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_NAME;
import static cn.edu.tsinghua.iginx.sql.utils.StringEscapeUtil.unescapeStringLiteral;
import static cn.edu.tsinghua.iginx.utils.StringUtils.replaceSpecialCharsWithUnderscore;
import static cn.edu.tsinghua.iginx.utils.StringUtils.tryParse2Key;

import cn.edu.tsinghua.iginx.engine.shared.exception.StatementExecutionException;
import cn.edu.tsinghua.iginx.sql.statement.InsertStatement;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.CSVUtils;
import cn.edu.tsinghua.iginx.utils.CSVValueReader;
import java.time.DateTimeException;
import java.util.*;
import org.apache.commons.csv.CSVRecord;

/**
 * Fills an insert statement with the records of a CSV file, batch by batch. File positions and
 * inferred types stay in file order across independently sorted batches.
 */
public final class CsvInsertReader {
  private final InsertStatement target;
  private final int keyIndex;
  private final int[] fieldIndex;
  private final Integer[] columns;
  private final List<String> sortedPaths;
  private final List<Map<String, String>> sortedTags;
  private final CSVValueReader valueReader;

  public static String batchFailure(List<CSVRecord> records, long committed, String reason) {
    return "CSV batch lines "
        + records.get(0).getRecordNumber()
        + "-"
        + records.get(records.size() - 1).getRecordNumber()
        + ": "
        + reason
        + " Previously committed rows: "
        + committed;
  }

  public CsvInsertReader(InsertStatement target, CSVRecord header, String keyName)
      throws StatementExecutionException {
    this.target = target;
    // An explicit SQL column list always consumes the first file column as KEY.
    keyIndex = header == null ? 0 : findKey(header, keyName);
    int width = header == null ? target.getPaths().size() + 1 : header.size();
    fieldIndex = new int[width];
    Set<String> paths = new HashSet<>();
    int field = 0;
    for (int file = 0; file < width; file++) {
      // a column that SET KEY makes the row key remains an ordinary column as well
      if (file == keyIndex && (header == null || CSVUtils.isKeyHeader(header.get(file)))) {
        fieldIndex[file] = -1;
        continue;
      }
      fieldIndex[file] = field++;
      if (header != null) {
        String path = normalizePath(header.get(file));
        if (path.isEmpty()) {
          throw new StatementExecutionException(
              "Empty name in the CSV header, column " + (file + 1) + ".");
        }
        if (!paths.add(path)) {
          throw new StatementExecutionException("Duplicate column in the CSV header: " + path);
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
    valueReader = new CSVValueReader(fieldIndex, field);
  }

  /**
   * The first match is the row key, any later one is an ordinary column with the same name. A name
   * in another case only matches if there is no column with exactly the given name.
   */
  private static int findKey(CSVRecord header, String keyName) throws StatementExecutionException {
    int match = -1;
    for (int i = header.size() - 1; i >= 0; i--) {
      if ((keyName == null ? KEY_NAME : keyName).equalsIgnoreCase(header.get(i))) {
        match = i;
      }
    }
    if (keyName == null) {
      return match;
    }
    for (int i = 0; i < header.size(); i++) {
      if (keyName.equals(header.get(i))) {
        return i;
      }
    }
    if (match < 0) {
      throw new StatementExecutionException("The specified key column is not in file: " + keyName);
    }
    return match;
  }

  private static String normalizePath(String raw) {
    // Exported ordinary names can be either `key` or qualified, e.g. a.`KeY`.
    int last = raw.startsWith("`") ? 0 : raw.lastIndexOf('.') + 1;
    if (raw.length() >= last + 2 && raw.charAt(last) == '`' && raw.endsWith("`")) {
      raw = raw.substring(0, last) + unescapeStringLiteral(raw.substring(last));
    }
    return replaceSpecialCharsWithUnderscore(raw);
  }

  /** Returns false if no typed column is available to route yet. */
  public boolean loadBatch(List<CSVRecord> records, long count, long keyBase)
      throws StatementExecutionException {
    List<DataType> types = valueReader.getTypes();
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
        if (keyIndex >= 0 && record.get(keyIndex).equalsIgnoreCase("null")) {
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
      } catch (IllegalArgumentException | DateTimeException | ArithmeticException e) {
        throw new StatementExecutionException(
            "Invalid CSV data at line: " + record.getRecordNumber(), e);
      }
    }
    try {
      valueReader.readBatch(records, values);
    } catch (IllegalArgumentException e) {
      throw new StatementExecutionException(e.getMessage(), e);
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
    target.setRowPositions("CSV line", recordNumbers);
    target.setValues(values);
    target.setTypes(types);
    target.sortRows(active.toArray(new Integer[0]), false);
    return !active.isEmpty() && !keys.isEmpty();
  }
}
