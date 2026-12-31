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
package cn.edu.tsinghua.iginx.sql.statement;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MAX_VAL;
import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MIN_VAL;

import cn.edu.tsinghua.iginx.engine.shared.data.write.RawData;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawDataType;
import cn.edu.tsinghua.iginx.engine.shared.exception.StatementExecutionException;
import cn.edu.tsinghua.iginx.sql.SQLConstant;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.Bitmap;
import java.util.*;

public class InsertStatement extends DataStatement {

  private final RawDataType rawDataType;

  private String prefixPath;
  private List<String> paths; // full paths, prefixed by the above prefixPath
  private Map<String, String> globalTags;
  private List<Map<String, String>> tagsList;
  private List<Long> keys;
  // Where each row comes from, only used in error messages.
  private transient String positionName;
  private transient List<Long> rowPositions;
  private Object[] values; // One vector per row or column, as specified by rawDataType.
  private List<DataType> types;
  private List<Bitmap> bitmaps;

  public InsertStatement(RawDataType rawDataType) {
    this.statementType = StatementType.INSERT;
    this.rawDataType = rawDataType;
    this.paths = new ArrayList<>();
    this.types = new ArrayList<>();
    this.bitmaps = new ArrayList<>();
    this.tagsList = new ArrayList<>();
  }

  public InsertStatement(
      RawDataType rawDataType,
      List<String> paths,
      List<Long> keys,
      Object[] values,
      List<DataType> types,
      List<Bitmap> bitmaps,
      List<Map<String, String>> tagsList) {
    this.statementType = StatementType.INSERT;
    this.rawDataType = rawDataType;
    this.paths = paths;
    this.keys = keys;
    this.values = values;
    this.types = types;
    this.bitmaps = bitmaps;
    this.tagsList = tagsList;
  }

  public String getPrefixPath() {
    return prefixPath;
  }

  public void setPrefixPath(String prefixPath) {
    this.prefixPath = prefixPath;
  }

  public List<String> getPaths() {
    return paths;
  }

  public void setPaths(List<String> paths) {
    this.paths = paths;
  }

  public void setPath(String path) {
    setPath(path, null);
  }

  public void setPath(String path, Map<String, String> tags) {
    this.paths.add(prefixPath + SQLConstant.DOT + path);
    this.tagsList.add(tags == null ? null : new HashMap<>(tags));
  }

  public Map<String, String> getGlobalTags() {
    return globalTags;
  }

  public void setGlobalTags(Map<String, String> globalTags) {
    this.globalTags = globalTags;
  }

  public boolean hasGlobalTags() {
    return this.globalTags != null;
  }

  public List<Map<String, String>> getTagsList() {
    return tagsList;
  }

  public void setTagsList(List<Map<String, String>> tagsList) {
    this.tagsList = tagsList;
  }

  public List<Long> getKeys() {
    return keys;
  }

  public void setKeys(List<Long> keys) {
    this.keys = keys;
  }

  /** Sets the position of each row in its source, such as the line in a file. */
  public void setRowPositions(String positionName, List<Long> rowPositions) {
    this.positionName = positionName;
    this.rowPositions = rowPositions;
  }

  public String describeKey(int row) {
    return "key "
        + keys.get(row)
        + (rowPositions == null ? "" : " at " + positionName + ": " + rowPositions.get(row));
  }

  public Object[] getValues() {
    return values;
  }

  public void setValues(Object[][] values) {
    this.values = values;
  }

  public List<DataType> getTypes() {
    return types;
  }

  public void setTypes(List<DataType> types) {
    this.types = types;
  }

  public List<Bitmap> getBitmaps() {
    return bitmaps;
  }

  public void setBitmaps(List<Bitmap> bitmaps) {
    this.bitmaps = bitmaps;
  }

  public long getStartKey() {
    return keys.get(0);
  }

  public long getEndKey() {
    return keys.get(keys.size() - 1);
  }

  public static boolean isWritableKey(long key) {
    return key >= KEY_MIN_VAL && key < KEY_MAX_VAL;
  }

  public static long offsetKey(long key, long offset) throws StatementExecutionException {
    if (!isWritableKey(key)) {
      throw new StatementExecutionException("Missing or reserved insert key: " + key);
    }
    long result;
    try {
      result = Math.addExact(key, offset);
    } catch (ArithmeticException e) {
      throw new StatementExecutionException("Insert key offset overflow: " + key + " + " + offset);
    }
    if (!isWritableKey(result)) {
      throw new StatementExecutionException("Insert key outside the writable range: " + result);
    }
    return result;
  }

  private static <T extends Comparable<T>> Integer[] orderOf(List<T> source) {
    Integer[] order = new Integer[source.size()];
    Arrays.setAll(order, i -> i);
    Arrays.sort(order, Comparator.comparing(source::get));
    return order;
  }

  private static <T> List<T> reorder(List<T> source, Integer[] order) {
    List<T> result = new ArrayList<>(order.length);
    for (int i : order) {
      result.add(source.get(i));
    }
    return result;
  }

  private static <T extends Comparable<T>> boolean sorted(List<T> items) {
    for (int i = 1; i < items.size(); i++) {
      if (items.get(i - 1).compareTo(items.get(i)) > 0) return false;
    }
    return true;
  }

  /** RPC values are already compacted. Permute bitmap positions, not packed value indices. */
  public void normalizeRpcOrder() {
    boolean orderedColumns = sorted(paths);
    boolean orderedRows = sorted(keys);
    if (orderedColumns && orderedRows) return;
    Integer[] columns = orderedColumns ? null : orderOf(paths);
    Integer[] rows = orderedRows ? null : orderOf(keys);
    if (columns != null) {
      paths = reorder(paths, columns);
      types = reorder(types, columns);
      if (tagsList != null && !tagsList.isEmpty()) tagsList = reorder(tagsList, columns);
    }
    if (rows != null) keys = reorder(keys, rows);
    boolean rowData = rawDataType == RawDataType.Row || rawDataType == RawDataType.NonAlignedRow;
    Integer[] vectors = rowData ? rows : columns;
    Integer[] positions = rowData ? columns : rows;
    Object[] reordered = new Object[values.length];
    List<Bitmap> masks = new ArrayList<>(values.length);
    for (int i = 0; i < values.length; i++) {
      int original = vectors == null ? i : vectors[i];
      Bitmap mask = bitmaps.get(original);
      Object[] packed = (Object[]) values[original];
      if (positions == null) {
        reordered[i] = packed;
        masks.add(mask);
        continue;
      }
      Object[] dense = new Object[positions.length];
      int n = 0;
      for (int j = 0; j < dense.length; j++) {
        if (mask.get(j)) dense[j] = packed[n++];
      }
      Bitmap target = new Bitmap(positions.length);
      n = 0;
      for (int j = 0; j < positions.length; j++) {
        if (mask.get(positions[j])) {
          target.mark(j);
          packed[n++] = dense[positions[j]];
        }
      }
      reordered[i] = packed;
      masks.add(target);
    }
    values = reordered;
    bitmaps = masks;
  }

  /** Sort target metadata once, retaining the original field positions for every CSV batch. */
  public Integer[] sortColumns() {
    Integer[] columns = orderOf(paths);
    paths = reorder(paths, columns);
    tagsList = reorder(tagsList, columns);
    return columns;
  }

  /** Literal VALUES arrive as dense columns. */
  public void sortData() {
    Integer[] columns = sortColumns();
    Integer[] rows = orderOf(keys);
    keys = reorder(keys, rows);
    types = reorder(types, columns);
    pack(columns, rows);
  }

  /** Query and CSV inputs are dense rows in declaration order, before any NULLs are removed. */
  public void sortRows(Integer[] columns, boolean rejectDuplicateKeys)
      throws StatementExecutionException {
    Integer[] rows = orderOf(keys);
    keys = reorder(keys, rows);
    if (rowPositions != null) {
      rowPositions = reorder(rowPositions, rows);
    }
    if (rejectDuplicateKeys) {
      for (int i = 1; i < keys.size(); i++) {
        if (keys.get(i).equals(keys.get(i - 1))) {
          throw new StatementExecutionException("Duplicate insert key: " + keys.get(i));
        }
      }
    }
    types = reorder(types, columns);
    pack(rows, columns);
  }

  // DataView uses bitmap positions for logical indices but indexes only non-null values.
  private void pack(Integer[] vectors, Integer[] positions) {
    Object[][] packed = new Object[vectors.length][];
    bitmaps = new ArrayList<>(vectors.length);
    for (int i = 0; i < vectors.length; i++) {
      Object[] source = (Object[]) values[vectors[i]];
      Object[] target = new Object[positions.length];
      Bitmap bitmap = new Bitmap(positions.length);
      int count = 0;
      for (int j = 0; j < positions.length; j++) {
        Object value = source[positions[j]];
        if (value != null) {
          bitmap.mark(j);
          target[count++] = value;
        }
      }
      packed[i] = count == target.length ? target : Arrays.copyOf(target, count);
      bitmaps.add(bitmap);
    }
    values = packed;
  }

  public RawData getRawData() {
    return new RawData(paths, tagsList, keys, values, types, bitmaps, rawDataType);
  }
}
