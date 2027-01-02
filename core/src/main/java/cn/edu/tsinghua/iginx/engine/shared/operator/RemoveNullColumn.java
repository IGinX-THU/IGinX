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
import java.util.Set;

public class RemoveNullColumn extends AbstractUnaryOperator {

  /** The columns that the query names, which remain even if they have no value. */
  private final Set<String> namedColumns;

  public RemoveNullColumn(Source source) {
    this(source, Collections.emptySet());
  }

  public RemoveNullColumn(Source source, Set<String> namedColumns) {
    super(OperatorType.RemoveNullColumn, source);
    this.namedColumns = namedColumns;
  }

  public Set<String> getNamedColumns() {
    return namedColumns;
  }

  @Override
  public Operator copy() {
    return copyWithSource(getSource().copy());
  }

  @Override
  public UnaryOperator copyWithSource(Source source) {
    return new RemoveNullColumn(source, namedColumns);
  }

  @Override
  public String getInfo() {
    return "RemoveNullColumn";
  }

  @Override
  public boolean equals(Object object) {
    if (this == object) {
      return true;
    }
    return object != null
        && getClass() == object.getClass()
        && namedColumns.equals(((RemoveNullColumn) object).namedColumns);
  }
}
