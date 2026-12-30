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
import java.util.Collections;
import java.util.List;

public class RowTransform extends AbstractUnaryOperator {

  private final List<FunctionCall> functionCallList;

  /** A row that has no value in any of these columns is not part of the result, unless empty. */
  private List<String> valueColumns = Collections.emptyList();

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

  public List<String> getValueColumns() {
    return valueColumns;
  }

  public void setValueColumns(List<String> valueColumns) {
    this.valueColumns = valueColumns;
  }

  @Override
  public Operator copy() {
    return copyWithSource(getSource().copy());
  }

  @Override
  public UnaryOperator copyWithSource(Source source) {
    RowTransform rowTransform = new RowTransform(source, new ArrayList<>(functionCallList));
    rowTransform.setValueColumns(valueColumns);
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
    return functionCallList.equals(that.functionCallList) && valueColumns.equals(that.valueColumns);
  }
}
