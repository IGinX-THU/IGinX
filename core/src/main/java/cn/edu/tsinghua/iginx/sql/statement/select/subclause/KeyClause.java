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
package cn.edu.tsinghua.iginx.sql.statement.select.subclause;

import cn.edu.tsinghua.iginx.engine.shared.expr.KeyExpression;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/**
 * How a query uses the row key. Expressions read it from a column whose name no stored column has,
 * so that {@code KEY} never stands for an ordinary column named key.
 */
public class KeyClause {

  /** What the names of expressions show instead of the column. */
  private static final String LABEL = "KEY";

  private String inputColumn;

  /** The columns with the row keys of the joined sources, for a join that has no row key. */
  private final List<String> sourceColumns = new ArrayList<>();

  /** The source whose row key KEY means at the moment. */
  private int currentSource;

  private String windowColumn;

  private String replacementColumn;

  private ResultUse resultUse = ResultUse.RowKey;

  /** What the query around a subquery reads of its result. */
  public enum ResultUse {
    /** The row key and the columns. */
    RowKey,
    /** Only the columns, as in a comparison. Values selected AS KEY are a column. */
    Columns,
    /** Only whether there are rows, as in EXISTS. */
    Rows
  }

  /** The column with the row key of the rows that the query reads, null if nothing needs it. */
  public String getInputColumn() {
    return inputColumn;
  }

  public void setInputColumn(String inputColumn) {
    this.inputColumn = inputColumn;
  }

  public List<String> getSourceColumns() {
    return sourceColumns;
  }

  public String getCurrentSourceColumn() {
    return sourceColumns.get(currentSource);
  }

  /** Let KEY mean the row key of the next source. Return false if there is none. */
  public boolean nextSource() {
    currentSource++;
    return currentSource < sourceColumns.size();
  }

  /** The column with the row key of each window, null if nothing needs it. */
  public String getWindowColumn() {
    return windowColumn;
  }

  public void setWindowColumn(String windowColumn) {
    this.windowColumn = windowColumn;
  }

  /** The column that AS KEY makes the row key of the result, null if there is none. */
  public String getReplacementColumn() {
    return replacementColumn;
  }

  public void setReplacementColumn(String replacementColumn) {
    this.replacementColumn = replacementColumn;
  }

  public ResultUse getResultUse() {
    return resultUse;
  }

  public void setResultUse(ResultUse resultUse) {
    this.resultUse = resultUse;
  }

  public boolean isUsed() {
    return inputColumn != null || windowColumn != null || replacementColumn != null;
  }

  /** Whether the column contains the row key of the rows that the select list describes. */
  public boolean isKeyColumn(String column) {
    return column.equals(windowColumn) || (windowColumn == null && column.equals(inputColumn));
  }

  /** Whether the path is a column with a row key instead of one that a source has. */
  public static boolean isInternal(String path) {
    return path.startsWith(KeyExpression.KEY_PREFIX);
  }

  public boolean contains(String column) {
    return column.equals(inputColumn)
        || column.equals(windowColumn)
        || sourceColumns.contains(column);
  }

  public static String getLabel(String columnName) {
    return columnName.replaceAll(Pattern.quote(KeyExpression.KEY_PREFIX) + "\\d+", LABEL);
  }
}
