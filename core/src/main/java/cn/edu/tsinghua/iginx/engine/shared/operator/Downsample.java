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

import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionCall;
import cn.edu.tsinghua.iginx.engine.shared.function.MappingType;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import java.util.ArrayList;
import java.util.List;

public class Downsample extends AbstractUnaryOperator {

  private final long precision;

  private final long slideDistance;

  private final List<FunctionCall> functionCallList;

  private final KeyRange keyRange;

  private final boolean implicitInterval;

  public Downsample(
      Source source,
      long precision,
      long slideDistance,
      List<FunctionCall> functionCallList,
      KeyRange keyRange) {
    this(source, precision, slideDistance, functionCallList, keyRange, false);
  }

  public Downsample(
      Source source,
      long precision,
      long slideDistance,
      List<FunctionCall> functionCallList,
      KeyRange keyRange,
      boolean implicitInterval) {
    super(OperatorType.Downsample, source);
    if (precision <= 0) {
      throw new IllegalArgumentException("precision should be greater than zero");
    }
    if (slideDistance <= 0) {
      throw new IllegalArgumentException("slide distance should be greater than zero");
    }

    if (keyRange == null) {
      throw new IllegalArgumentException("timeRange shouldn't be null");
    }
    this.precision = precision;
    this.slideDistance = slideDistance;
    this.keyRange = keyRange;
    this.implicitInterval = implicitInterval;

    for (FunctionCall functionCall : functionCallList) {
      if (functionCall == null || functionCall.getFunction() == null) {
        throw new IllegalArgumentException("function shouldn't be null");
      }
      if (functionCall.getFunction().getMappingType() != MappingType.SetMapping) {
        throw new IllegalArgumentException("function should be set mapping function");
      }
    }
    this.functionCallList = functionCallList;
  }

  public long getPrecision() {
    return precision;
  }

  public long getSlideDistance() {
    return slideDistance;
  }

  public List<FunctionCall> getFunctionCallList() {
    return functionCallList;
  }

  public KeyRange getKeyRange() {
    return keyRange;
  }

  @Override
  public Operator copy() {
    return copyWithSource(getSource().copy());
  }

  @Override
  public UnaryOperator copyWithSource(Source source) {
    return new Downsample(
        source,
        precision,
        slideDistance,
        new ArrayList<>(functionCallList),
        keyRange.copy(),
        implicitInterval);
  }

  @Override
  public String getInfo() {
    StringBuilder sb =
        new StringBuilder(
            "Precision: "
                + precision
                + ", SlideDistance: "
                + slideDistance
                + ", TimeRange: "
                + keyRange.toString()
                + ", FuncList(Name, FunctionType): ");

    if (functionCallList == null || functionCallList.isEmpty()) {
      return sb.toString();
    }

    for (FunctionCall functionCall : functionCallList) {
      sb.append(functionCall.getNameAndFuncTypeStr());
      sb.append(", ");
    }
    sb.append("MappingType: ");
    sb.append(functionCallList.get(0).getFunction().getMappingType());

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
    Downsample that = (Downsample) object;
    return precision == that.precision
        && slideDistance == that.slideDistance
        && implicitInterval == that.implicitInterval
        && functionCallList.equals(that.functionCallList)
        && keyRange.equals(that.keyRange);
  }

  public boolean notSetInterval() {
    return implicitInterval;
  }
}
