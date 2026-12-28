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
import java.util.List;
import java.util.Objects;

/** Adds a column with the row key of each row, so that expressions can use it like any other. */
public class AddKeyColumn extends AbstractUnaryOperator {

  private final String column;

  private final List<String> rowPatterns;

  /**
   * @param rowPatterns the columns that decide which rows there are, a row exists if any of them
   *     has a value
   */
  public AddKeyColumn(Source source, String column, List<String> rowPatterns) {
    super(OperatorType.AddKeyColumn, source);
    this.column = column;
    this.rowPatterns = rowPatterns;
  }

  public String getColumn() {
    return column;
  }

  public List<String> getRowPatterns() {
    return rowPatterns;
  }

  @Override
  public Operator copy() {
    return copyWithSource(getSource().copy());
  }

  @Override
  public UnaryOperator copyWithSource(Source source) {
    return new AddKeyColumn(source, column, rowPatterns);
  }

  @Override
  public String getInfo() {
    return "Column: " + column;
  }

  @Override
  public boolean equals(Object object) {
    if (this == object) {
      return true;
    }
    if (object == null || getClass() != object.getClass()) {
      return false;
    }
    AddKeyColumn that = (AddKeyColumn) object;
    return column.equals(that.column) && rowPatterns.equals(that.rowPatterns);
  }

  @Override
  public int hashCode() {
    return Objects.hash(column, rowPatterns);
  }
}
