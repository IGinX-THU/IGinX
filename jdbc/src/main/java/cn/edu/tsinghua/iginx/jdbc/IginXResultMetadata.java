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
package cn.edu.tsinghua.iginx.jdbc;

import cn.edu.tsinghua.iginx.thrift.ColumnRole;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Collections;
import java.util.List;

public class IginXResultMetadata implements ResultSetMetaData {

  private final List<String> columnNames;
  private final List<DataType> columnTypes;
  private final List<ColumnRole> columnRoles;

  public IginXResultMetadata(
      List<String> columnNames, List<DataType> columnTypes, boolean hasTime) {
    this(columnNames, columnTypes, hasTime ? Collections.singletonList(ColumnRole.ROW_KEY) : null);
  }

  public IginXResultMetadata(
      List<String> columnNames, List<DataType> columnTypes, List<ColumnRole> columnRoles) {
    this.columnNames = columnNames;
    this.columnTypes = columnTypes;
    this.columnRoles = columnRoles;
  }

  private boolean isRowKey(int column) {
    return columnRoles != null
        && column > 0
        && column <= columnRoles.size()
        && columnRoles.get(column - 1) == ColumnRole.ROW_KEY;
  }

  @Override
  public int getColumnCount() {
    return columnNames == null ? 0 : columnNames.size();
  }

  @Override
  public String getColumnLabel(int column) throws SQLException {
    checkColumnIndex(column);
    return columnNames.get(column - 1);
  }

  @Override
  public String getColumnName(int column) throws SQLException {
    return getColumnLabel(column);
  }

  @Override
  public int getColumnType(int column) throws SQLException {
    checkColumnIndex(column);
    if (isRowKey(column)) {
      return Types.TIMESTAMP;
    }
    DataType columnType = columnTypes.get(column - 1);
    if (columnType == null) return Types.NULL;
    switch (columnType) {
      case BOOLEAN:
        return Types.BOOLEAN;
      case INTEGER:
        return Types.INTEGER;
      case LONG:
        return Types.BIGINT;
      case FLOAT:
        return Types.FLOAT;
      case DOUBLE:
        return Types.DOUBLE;
      case BINARY:
        return Types.VARCHAR;
      default:
        return Types.NULL;
    }
  }

  @Override
  public String getColumnTypeName(int column) throws SQLException {
    checkColumnIndex(column);
    if (isRowKey(column)) {
      return "TIMESTAMP";
    }
    DataType columnType = columnTypes.get(column - 1);
    if (columnType == null) return "NULL";
    switch (columnType) {
      case BOOLEAN:
        return "BOOLEAN";
      case INTEGER:
        return "INTEGER";
      case LONG:
        return "BIGINT";
      case FLOAT:
        return "FLOAT";
      case DOUBLE:
        return "DOUBLE";
      case BINARY:
        return "VARCHAR";
      default:
        return "NULL";
    }
  }

  private void checkColumnIndex(int column) throws SQLException {
    if (columnNames == null || columnNames.isEmpty()) throw new SQLException("No column exists");
    if (column < 1) throw new SQLException("Column Index out of range, " + column + " < 1");
    if (column > columnNames.size())
      throw new SQLException("Column Index out of range, " + column + " > " + columnNames.size());
  }

  @Override
  public boolean isAutoIncrement(int column) {
    return false;
  }

  @Override
  public boolean isCaseSensitive(int column) {
    return false;
  }

  @Override
  public boolean isSearchable(int column) {
    return true;
  }

  @Override
  public boolean isCurrency(int column) {
    return false;
  }

  @Override
  public int isNullable(int column) {
    if (isRowKey(column)) return ResultSetMetaData.columnNoNulls;
    return ResultSetMetaData.columnNullable;
  }

  @Override
  public boolean isSigned(int column) throws SQLException {
    checkColumnIndex(column);
    if (isRowKey(column)) return false;
    DataType columnType = columnTypes.get(column - 1);
    if (columnType == null) return false;
    switch (columnType) {
      case INTEGER:
      case LONG:
      case FLOAT:
      case DOUBLE:
        return true;
      default:
        return false;
    }
  }

  @Override
  public int getColumnDisplaySize(int column) throws SQLException {
    throw new SQLException(Constant.METHOD_NOT_SUPPORTED);
  }

  @Override
  public String getSchemaName(int column) {
    return "";
  }

  @Override
  public int getPrecision(int column) throws SQLException {
    checkColumnIndex(column);
    DataType columnType = columnTypes.get(column - 1);
    if (columnType == null) return 0;
    switch (columnType) {
      case FLOAT:
        return 5;
      case DOUBLE:
        return 9;
      default:
        return 0;
    }
  }

  @Override
  public int getScale(int column) throws SQLException {
    return getPrecision(column);
  }

  @Override
  public String getTableName(int column) {
    return "";
  }

  @Override
  public String getCatalogName(int column) {
    return "";
  }

  @Override
  public boolean isReadOnly(int column) {
    return false;
  }

  @Override
  public boolean isWritable(int column) {
    return true;
  }

  @Override
  public boolean isDefinitelyWritable(int column) {
    return false;
  }

  @Override
  public String getColumnClassName(int column) throws SQLException {
    checkColumnIndex(column);
    DataType columnType = columnTypes.get(column - 1);
    if (columnType == null) return "";
    switch (columnType) {
      case BOOLEAN:
        return Boolean.class.getName();
      case INTEGER:
        return Integer.class.getName();
      case LONG:
        return Long.class.getName();
      case FLOAT:
        return Float.class.getName();
      case DOUBLE:
        return Double.class.getName();
      case BINARY:
        return String.class.getName();
      default:
        return "";
    }
  }

  @Override
  public <T> T unwrap(Class<T> iface) throws SQLException {
    throw new SQLException(Constant.METHOD_NOT_SUPPORTED);
  }

  @Override
  public boolean isWrapperFor(Class<?> iface) throws SQLException {
    throw new SQLException(Constant.METHOD_NOT_SUPPORTED);
  }
}
