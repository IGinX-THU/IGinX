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
package cn.edu.tsinghua.iginx.session;

import static cn.edu.tsinghua.iginx.utils.ByteUtils.getBytesFromByteBufferByDataType;
import static cn.edu.tsinghua.iginx.utils.ByteUtils.getValueFromByteBufferByDataType;

import cn.edu.tsinghua.iginx.constant.GlobalConstant;
import cn.edu.tsinghua.iginx.exception.SessionException;
import cn.edu.tsinghua.iginx.thrift.ColumnRole;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.thrift.ExportCSV;
import cn.edu.tsinghua.iginx.thrift.QueryDataSetV2;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class QueryDataSet implements AutoCloseable {

  enum State {
    HAS_MORE,
    NO_MORE,
    UNKNOWN
  }

  private final Session session;

  private final long queryId;

  private final List<String> columnList;

  private final List<DataType> dataTypeList;

  private final List<ColumnRole> columnRoles;

  private final List<Map<String, String>> tagsList;

  private final boolean retainAllNullRows;

  private final int fetchSize;

  private List<ByteBuffer> valuesList;

  private List<ByteBuffer> bitmapList;

  private String exportStreamDir;

  private ExportCSV exportCSV;

  private State state;

  private int index;

  private String warningMsg;

  public QueryDataSet(
      Session session,
      long queryId,
      List<String> columnList,
      List<DataType> dataTypeList,
      int fetchSize,
      List<ByteBuffer> valuesList,
      List<ByteBuffer> bitmapList,
      String warningMsg,
      String exportStreamDir,
      ExportCSV exportCSV) {
    this(
        session,
        queryId,
        columnList,
        dataTypeList,
        fetchSize,
        valuesList,
        bitmapList,
        warningMsg,
        exportStreamDir,
        exportCSV,
        null,
        null,
        null,
        false);
  }

  public QueryDataSet(
      Session session,
      long queryId,
      List<String> columnList,
      List<DataType> dataTypeList,
      int fetchSize,
      List<ByteBuffer> valuesList,
      List<ByteBuffer> bitmapList,
      String warningMsg,
      String exportStreamDir,
      ExportCSV exportCSV,
      List<Map<String, String>> tagsList,
      List<ColumnRole> columnRoles,
      Boolean hasRowKey,
      boolean retainAllNullRows) {
    this.session = session;
    this.queryId = queryId;
    List<String> labels = columnList == null ? Collections.emptyList() : columnList;
    this.dataTypeList = dataTypeList == null ? Collections.emptyList() : dataTypeList;
    int width = labels.size();
    this.tagsList =
        tagsList == null ? Collections.nCopies(width, Collections.emptyMap()) : tagsList;
    boolean ordered = columnRoles != null;
    if (!ordered) {
      // A pre-layout server only indicated a streaming key by the first column's name.
      boolean keyed =
          hasRowKey != null
              ? hasRowKey
              : width > 0 && GlobalConstant.KEY_NAME.equals(labels.get(0));
      columnRoles = new ArrayList<>(Collections.nCopies(width, ColumnRole.VALUE));
      if (keyed && width > 0) {
        columnRoles.set(0, ColumnRole.ROW_KEY);
      }
    }
    if (columnRoles.size() != width
        || this.dataTypeList.size() != width
        || this.tagsList.size() != width
        || (hasRowKey != null && hasRowKey != columnRoles.contains(ColumnRole.ROW_KEY))) {
      throw new IllegalArgumentException("Inconsistent streaming SQL column layout");
    }
    this.columnRoles = Collections.unmodifiableList(new ArrayList<>(columnRoles));
    if (ordered) {
      this.columnList = new ArrayList<>(width);
      for (int i = 0; i < width; i++) {
        this.columnList.add(
            SessionExecuteSqlResult.displayLabel(labels.get(i), columnRoles.get(i)));
      }
    } else {
      this.columnList = labels;
    }
    this.retainAllNullRows = retainAllNullRows;
    this.fetchSize = fetchSize;
    this.valuesList = valuesList;
    this.bitmapList = bitmapList;
    this.exportStreamDir = exportStreamDir;
    this.exportCSV = exportCSV;
    this.state = valuesList == null ? State.NO_MORE : State.UNKNOWN;
    this.index = 0;
    this.warningMsg = warningMsg;
  }

  @Override
  public void close() throws SessionException {
    session.closeQuery(queryId);
  }

  private void fetch() throws SessionException {
    bitmapList = null;
    valuesList = null;
    index = 0;

    Pair<QueryDataSetV2, Boolean> pair = session.fetchResult(queryId, fetchSize);
    if (pair.k != null) {
      bitmapList = pair.k.bitmapList;
      valuesList = pair.k.valuesList;
    }
    state = pair.v ? State.HAS_MORE : State.NO_MORE;
  }

  public boolean hasMore() throws SessionException {
    while (valuesList == null || index >= valuesList.size()) {
      if (state == State.NO_MORE) {
        return false;
      }
      fetch();
    }
    return true;
  }

  public Object[] nextRow() throws SessionException {
    if (!hasMore()) {
      return null;
    }
    int row = index++;
    return decodeRow(dataTypeList, valuesList.get(row), bitmapList.get(row));
  }

  static Object[] decodeRow(List<DataType> types, ByteBuffer buffer, ByteBuffer bitmap) {
    ByteBuffer data = buffer.duplicate();
    Object[] values = new Object[types.size()];
    for (int i = 0; i < types.size(); i++) {
      if (isPresent(bitmap, i)) {
        values[i] = getValueFromByteBufferByDataType(data, types.get(i));
      }
    }
    return values;
  }

  private static boolean isPresent(ByteBuffer bitmap, int i) {
    return (bitmap.get(bitmap.position() + i / 8) & (1 << (i % 8))) != 0;
  }

  public List<byte[]> nextRowAsBytes() throws SessionException {
    if (!hasMore()) {
      return null;
    }
    // nextRow 只会返回本地的 row，如果本地没有，在进行 hasMore 操作时候，就一定也已经取回来了
    ByteBuffer valuesBuffer = valuesList.get(index).duplicate();
    ByteBuffer bitmapBuffer = bitmapList.get(index);
    index++;
    List<byte[]> bytesValues = new ArrayList<>(dataTypeList.size());
    for (int i = 0; i < dataTypeList.size(); i++) {
      if (isPresent(bitmapBuffer, i)) {
        bytesValues.add(getBytesFromByteBufferByDataType(valuesBuffer, dataTypeList.get(i)));
      } else {
        bytesValues.add(new byte[0]);
      }
    }
    return bytesValues;
  }

  public List<String> getColumnList() {
    return columnList;
  }

  public List<DataType> getDataTypeList() {
    return dataTypeList;
  }

  public List<ColumnRole> getColumnRoles() {
    return columnRoles;
  }

  public List<Map<String, String>> getTagsList() {
    return tagsList;
  }

  public boolean hasRowKey() {
    return columnRoles.contains(ColumnRole.ROW_KEY);
  }

  public boolean isRetainAllNullRows() {
    return retainAllNullRows;
  }

  public String getWarningMsg() {
    return warningMsg;
  }

  public String getExportStreamDir() {
    return exportStreamDir;
  }

  public ExportCSV getExportCSV() {
    return exportCSV;
  }

  public int getActualSize() {
    return valuesList == null ? 0 : valuesList.size();
  }
}
