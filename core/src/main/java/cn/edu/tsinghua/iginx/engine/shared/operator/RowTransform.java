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

import cn.edu.tsinghua.iginx.engine.shared.function.FunctionCall;
import cn.edu.tsinghua.iginx.engine.shared.function.MappingType;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;

public class RowTransform extends AbstractUnaryOperator {

  private final List<FunctionCall> functionCallList;

  /**
   * A row without any value is not part of the result, no matter what is in these columns. A
   * function may name its columns in any way, so the others are not known. Null keeps all rows.
   */
  private Set<String> auxiliaryColumns = null;

  public RowTransform(Source source, List<FunctionCall> functionCallList) {
    super(OperatorType.RowTransform, source);
    this.functionCallList = new ArrayList<>();
    functionCallList.forEach(
        functionCall -> {
          if (functionCall == null || functionCall.getFunction() == null) {
            throw new IllegalArgumentException("function shouldn't be null");
          }
          if (functionCall.getFunction().getMappingType() != MappingType.RowMapping) {
            throw new IllegalArgumentException("function should be set mapping function");
          }
          this.functionCallList.add(functionCall);
        });
  }

  public List<FunctionCall> getFunctionCallList() {
    return functionCallList;
  }

  public Set<String> getAuxiliaryColumns() {
    return auxiliaryColumns;
  }

  public void setAuxiliaryColumns(Set<String> auxiliaryColumns) {
    this.auxiliaryColumns = auxiliaryColumns;
  }

  @Override
  public Operator copy() {
    return copyWithSource(getSource().copy());
  }

  @Override
  public UnaryOperator copyWithSource(Source source) {
    RowTransform rowTransform = new RowTransform(source, new ArrayList<>(functionCallList));
    rowTransform.setAuxiliaryColumns(auxiliaryColumns);
    return rowTransform;
  }

  public String getInfo() {
    StringBuilder sb = new StringBuilder();
    sb.append("FuncList(Name, FuncType): ");
    for (FunctionCall functionCall : functionCallList) {
      sb.append(functionCall.getNameAndFuncTypeStr());
      sb.append(", ");
    }

    sb.append("MappingType: RowMapping");

    return sb.toString();
  }

  @Override
  public boolean equals(Object object) {
    if (this == object) {
      return true;
    }
    if (object == null || getClass() != object.getClass()) {
      return false;
    }
    RowTransform that = (RowTransform) object;
    return functionCallList.equals(that.functionCallList)
        && Objects.equals(auxiliaryColumns, that.auxiliaryColumns);
  }
}
