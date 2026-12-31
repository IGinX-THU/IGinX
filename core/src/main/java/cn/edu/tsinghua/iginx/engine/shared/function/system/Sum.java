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
package cn.edu.tsinghua.iginx.engine.shared.function.system;

import cn.edu.tsinghua.iginx.engine.physical.exception.IntegerOverflowException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.function.*;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.DataTypeUtils;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.List;

public class Sum implements SetMappingFunction {

  public static final String SUM = "sum";

  private static final Sum INSTANCE = new Sum();

  private Sum() {}

  public static Sum getInstance() {
    return INSTANCE;
  }

  @Override
  public FunctionType getFunctionType() {
    return FunctionType.System;
  }

  @Override
  public MappingType getMappingType() {
    return MappingType.SetMapping;
  }

  @Override
  public String getIdentifier() {
    return SUM;
  }

  @Override
  public Row transform(Table table, FunctionParams params) throws Exception {
    Pair<List<Field>, List<Integer>> pair = FunctionUtils.getFieldAndIndices(table, params, this);
    List<Field> targetFields = pair.k;
    List<Field> fields = table.getHeader().getFields();
    List<Integer> indices = pair.v;

    for (Field field : targetFields) {
      if (!DataTypeUtils.isNumber(field.getType())) {
        throw new IllegalArgumentException("only number can calculate sum");
      }
    }

    Object[] targetValues = new Object[targetFields.size()];
    long[] counts = new long[targetFields.size()];
    for (int i = 0; i < targetFields.size(); i++) {
      Field targetField = targetFields.get(i);
      if (targetField.getType() == DataType.LONG) {
        targetValues[i] = 0L;
      } else {
        targetValues[i] = 0.0D;
      }
    }
    for (Row row : table.getRows()) {
      for (int i = 0; i < indices.size(); i++) {
        int index = indices.get(i);
        Object value = row.getValue(index);
        if (value == null) {
          continue;
        }
        switch (fields.get(index).getType()) {
          case INTEGER:
            targetValues[i] = add((long) targetValues[i], (int) value, params);
            break;
          case LONG:
            targetValues[i] = add((long) targetValues[i], (long) value, params);
            break;
          case FLOAT:
            targetValues[i] = ((double) targetValues[i]) + (float) value;
            break;
          case DOUBLE:
            targetValues[i] = ((double) targetValues[i]) + (double) value;
            break;
          default:
            throw new IllegalStateException(
                "Unexpected field type: " + fields.get(index).getType().toString());
        }
        counts[i]++;
      }
    }
    for (int i = 0; i < targetValues.length; i++) {
      if (counts[i] == 0) {
        targetValues[i] = null;
      }
    }
    return new Row(new Header(targetFields), targetValues);
  }

  private static long add(long sum, long value, FunctionParams params) {
    long result = sum + value;
    if (params.isExact() && ((sum ^ result) & (value ^ result)) < 0) {
      throw new IntegerOverflowException(sum + " + " + value);
    }
    return result;
  }
}
