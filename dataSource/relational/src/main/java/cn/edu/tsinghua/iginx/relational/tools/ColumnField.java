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
package cn.edu.tsinghua.iginx.relational.tools;

public class ColumnField {
  private final String tableName;
  private final String columnName;
  private final String logicalName;
  private final boolean rowKey;
  private final String columnType;
  private final int columnSize;
  private final int decimalDigits;

  public ColumnField(
      String tableName, String columnName, String columnType, int columnSize, int decimalDigits) {
    this(tableName, columnName, columnType, columnSize, decimalDigits, columnName, false);
  }

  public ColumnField(
      String tableName,
      String columnName,
      String columnType,
      int columnSize,
      int decimalDigits,
      String logicalName,
      boolean rowKey) {
    this.tableName = tableName;
    this.columnName = columnName;
    this.logicalName = logicalName;
    this.rowKey = rowKey;
    this.columnType = columnType;
    this.columnSize = columnSize;
    this.decimalDigits = decimalDigits;
  }

  public String getTableName() {
    return tableName;
  }

  public String getColumnName() {
    return columnName;
  }

  public String getLogicalName() {
    return logicalName;
  }

  public boolean isRowKey() {
    return rowKey;
  }

  public String getColumnType() {
    return columnType;
  }

  public int getColumnSize() {
    return columnSize;
  }

  public int getDecimalDigits() {
    return decimalDigits;
  }
}
