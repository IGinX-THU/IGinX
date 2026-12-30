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
package cn.edu.tsinghua.iginx.engine.shared.operator;

import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/** Decides on the row key of a result and on the places where it is shown. */
public class ProjectKey extends AbstractUnaryOperator {

  public enum KeyType {
    /** The rows keep the row key they have, if any. */
    Unchanged,
    /** The result has no row key. */
    None,
    /** The key column contains the row key. */
    Selected,
    /** The values of the key column replace the row key. */
    Replaced,
    /** Like Replaced, but the key column with the converted values also remains a column. */
    Checked
  }

  private final KeyType keyType;

  private final String keyColumn;

  private final String sourceKeyColumn;

  private final boolean retainAllNullRows;

  /** The key column only identifies a row among those with the same values in these columns. */
  private List<String> groupColumns = Collections.emptyList();

  /**
   * @param keyColumn the column that is the row key wherever it occurs, null if there is none
   * @param sourceKeyColumn the column with the replaced row key, null if it is not part of the
   *     result
   * @param retainAllNullRows whether rows without any value belong to the result
   */
  public ProjectKey(
      Source source,
      KeyType keyType,
      String keyColumn,
      String sourceKeyColumn,
      boolean retainAllNullRows) {
    super(OperatorType.ProjectKey, source);
    this.keyType = keyType;
    this.keyColumn = keyColumn;
    this.sourceKeyColumn = sourceKeyColumn;
    this.retainAllNullRows = retainAllNullRows;
  }

  public KeyType getKeyType() {
    return keyType;
  }

  public String getKeyColumn() {
    return keyColumn;
  }

  public String getSourceKeyColumn() {
    return sourceKeyColumn;
  }

  public boolean isRetainAllNullRows() {
    return retainAllNullRows;
  }

  public List<String> getGroupColumns() {
    return groupColumns;
  }

  public void setGroupColumns(List<String> groupColumns) {
    this.groupColumns = groupColumns;
  }

  @Override
  public Operator copy() {
    return copyWithSource(getSource().copy());
  }

  @Override
  public UnaryOperator copyWithSource(Source source) {
    ProjectKey copy =
        new ProjectKey(source, keyType, keyColumn, sourceKeyColumn, retainAllNullRows);
    copy.setGroupColumns(groupColumns);
    return copy;
  }

  @Override
  public String getInfo() {
    StringBuilder builder = new StringBuilder("Key: ").append(keyType);
    if (keyColumn != null) {
      builder.append(", KeyColumn: ").append(keyColumn);
    }
    if (sourceKeyColumn != null) {
      builder.append(", SourceKeyColumn: ").append(sourceKeyColumn);
    }
    if (!groupColumns.isEmpty()) {
      builder.append(", GroupColumns: ").append(String.join(",", groupColumns));
    }
    return builder.append(", RetainAllNullRows: ").append(retainAllNullRows).toString();
  }

  @Override
  public boolean equals(Object object) {
    if (this == object) {
      return true;
    }
    if (object == null || getClass() != object.getClass()) {
      return false;
    }
    ProjectKey that = (ProjectKey) object;
    return keyType == that.keyType
        && Objects.equals(keyColumn, that.keyColumn)
        && Objects.equals(sourceKeyColumn, that.sourceKeyColumn)
        && groupColumns.equals(that.groupColumns)
        && retainAllNullRows == that.retainAllNullRows;
  }

  @Override
  public int hashCode() {
    return Objects.hash(keyType, keyColumn, sourceKeyColumn, retainAllNullRows);
  }
}
