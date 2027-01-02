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
package cn.edu.tsinghua.iginx.engine.shared.operator.filter;

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

public class InFilterTest {

  private static Row row(DataType type, Object... values) {
    Field[] fields = new Field[values.length];
    for (int i = 0; i < fields.length; i++) {
      fields[i] = new Field("t.c" + i, type);
    }
    return new Row(new Header(Field.KEY, Arrays.asList(fields)), 1L, values);
  }

  private static boolean in(Row row, String path, InFilter.InOp op, Object... constants)
      throws Exception {
    List<Value> values = new ArrayList<>();
    for (Object constant : constants) {
      values.add(new Value(constant));
    }
    return FilterUtils.validate(new InFilter(path, op, values), row);
  }

  @Test
  public void inMatchesNumbersOfOtherTypes() throws Exception {
    Object[] constants = {2L, 4.25};
    for (Object value : new Object[] {2, 2L, 2.0f, 2.0, 4.25f, 4.25}) {
      Row row = row(new Value(value).getDataType(), value);
      assertTrue(in(row, "t.c0", InFilter.InOp.IN_OR, constants), "IN with " + value);
      assertFalse(in(row, "t.c0", InFilter.InOp.NOT_IN_OR, constants), "NOT IN with " + value);
    }
    for (Object value : new Object[] {4, 4L, 1.6f, 1.6, Float.NaN, Double.NEGATIVE_INFINITY}) {
      Row row = row(new Value(value).getDataType(), value);
      assertFalse(in(row, "t.c0", InFilter.InOp.IN_OR, constants), "IN with " + value);
      assertTrue(in(row, "t.c0", InFilter.InOp.NOT_IN_OR, constants), "NOT IN with " + value);
    }
  }

  @Test
  public void inAgreesWithComparisons() throws Exception {
    Object[] numbers = {
      0,
      2,
      0L,
      2L,
      9007199254740992L,
      9007199254740993L,
      -0.0f,
      0.1f,
      2.0f,
      Float.NaN,
      Float.POSITIVE_INFINITY,
      -0.0,
      0.0,
      0.1,
      (double) 0.1f,
      2.0,
      9007199254740992.0,
      Double.NaN,
      Double.POSITIVE_INFINITY
    };
    for (Object value : numbers) {
      Row row = row(new Value(value).getDataType(), value);
      for (Object first : numbers) {
        for (Object second : numbers) {
          boolean equal =
              FilterUtils.validate(
                  new OrFilter(
                      Arrays.asList(
                          new ValueFilter("t.c0", Op.E, new Value(first)),
                          new ValueFilter("t.c0", Op.E, new Value(second)))),
                  row);
          String message = value + " and (" + first + ", " + second + ")";
          assertEquals(equal, in(row, "t.c0", InFilter.InOp.IN_OR, first, second), message);
          assertEquals(!equal, in(row, "t.c0", InFilter.InOp.NOT_IN_OR, first, second), message);
        }
      }
    }
  }

  @Test
  public void inWithWildcardMatchesNumbersOfOtherTypes() throws Exception {
    Row some = row(DataType.DOUBLE, 2.0, 1.6);
    assertTrue(in(some, "t.*", InFilter.InOp.IN_OR, 2L));
    assertFalse(in(some, "t.*", InFilter.InOp.IN_AND, 2L));
    assertTrue(in(some, "t.*", InFilter.InOp.NOT_IN_OR, 2L));
    assertFalse(in(some, "t.*", InFilter.InOp.NOT_IN_AND, 2L));
    Row all = row(DataType.INTEGER, 2, 3);
    assertTrue(in(all, "t.*", InFilter.InOp.IN_AND, 2L, 3.0));
    assertFalse(in(all, "t.*", InFilter.InOp.NOT_IN_OR, 2L, 3.0));
  }

  @Test
  public void inMatchesOnlyNumbersWithNumbers() throws Exception {
    assertFalse(in(row(DataType.BOOLEAN, true), "t.c0", InFilter.InOp.IN_OR, 1L, 1.0));
    assertFalse(in(row(DataType.LONG, 2L), "t.c0", InFilter.InOp.IN_OR, "2".getBytes(), true));
    Row text = row(DataType.BINARY, (Object) "2".getBytes());
    assertFalse(in(text, "t.c0", InFilter.InOp.IN_OR, 2L));
    assertTrue(in(text, "t.c0", InFilter.InOp.IN_OR, "2".getBytes()));
    Row empty = row(DataType.DOUBLE, (Object) null);
    assertFalse(in(empty, "t.c0", InFilter.InOp.IN_OR, 2L));
    assertFalse(in(empty, "t.c0", InFilter.InOp.NOT_IN_OR, 2L));
  }
}
