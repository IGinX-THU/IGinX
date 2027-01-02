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
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class Limit extends AbstractUnaryOperator {

  private final int limit;

  private final int offset;

  /** The limit applies to each group of rows with the same values in these columns. */
  private final List<String> groupByColumns;

  public Limit(Source source, int limit, int offset) {
    this(source, limit, offset, Collections.emptyList());
  }

  public Limit(Source source, int limit, int offset, List<String> groupByColumns) {
    super(OperatorType.Limit, source);
    if (limit < 0 || offset < 0) {
      throw new IllegalArgumentException("limit and offset shouldn't less than zero");
    }
    this.limit = limit;
    this.offset = offset;
    this.groupByColumns = new ArrayList<>(groupByColumns);
  }

  public int getLimit() {
    return limit;
  }

  public int getOffset() {
    return offset;
  }

  public List<String> getGroupByColumns() {
    return groupByColumns;
  }

  @Override
  public Operator copy() {
    return new Limit(getSource().copy(), limit, offset, groupByColumns);
  }

  @Override
  public UnaryOperator copyWithSource(Source source) {
    return new Limit(source, limit, offset, groupByColumns);
  }

  @Override
  public String getInfo() {
    String info = "Limit: " + limit + ", Offset: " + offset;
    return groupByColumns.isEmpty()
        ? info
        : info + ", GroupByColumns: " + String.join(",", groupByColumns);
  }

  @Override
  public boolean equals(Object object) {
    if (this == object) {
      return true;
    }
    if (object == null || getClass() != object.getClass()) {
      return false;
    }
    Limit limit1 = (Limit) object;
    return limit == limit1.limit
        && offset == limit1.offset
        && groupByColumns.equals(limit1.groupByColumns);
  }
}
