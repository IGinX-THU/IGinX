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
package cn.edu.tsinghua.iginx.engine.shared.function.system.utils;

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.InFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.Collections;
import org.junit.jupiter.api.Test;

public class ValueUtilsBinaryTest {

  private static final byte[] A = {(byte) 0x80};
  private static final byte[] B = {(byte) 0x81};

  private static Value binary(byte[] bytes) {
    return new Value(DataType.BINARY, bytes);
  }

  @Test
  public void invalidUtf8ValuesAreDistinct() throws PhysicalException {
    assertTrue(ValueUtils.compare(binary(A), binary(B)) < 0);
    assertTrue(ValueUtils.compare(binary(B), binary(A)) > 0);
    assertEquals(0, ValueUtils.compare(binary(A), binary(new byte[] {(byte) 0x80})));
    assertTrue(ValueUtils.compare(A, B, DataType.BINARY) < 0);
    assertTrue(ValueUtils.compare(A, B, DataType.BINARY, DataType.BINARY) < 0);
  }

  @Test
  public void stringOrderIsCodePointOrder() throws PhysicalException {
    Value bmp = new Value("\uFFFF");
    Value supplementary = new Value("\uD83D\uDE00");
    assertTrue(ValueUtils.compare(bmp, supplementary) < 0);
    assertTrue(ValueUtils.compare(new Value("abc"), new Value("abd")) < 0);
    assertTrue(ValueUtils.compare(new Value("ab"), new Value("abc")) < 0);
  }

  @Test
  public void valueFilterAgreesWithInFilter() throws PhysicalException {
    Header header =
        new Header(Field.KEY, Collections.singletonList(new Field("t.c", DataType.BINARY)));
    Row row = new Row(header, 0L, new Object[] {A});

    ValueFilter eq = new ValueFilter("t.c", Op.E, binary(B));
    ValueFilter ne = new ValueFilter("t.c", Op.NE, binary(B));
    InFilter in = new InFilter("t.c", InFilter.InOp.IN_AND, Collections.singleton(binary(B)));

    assertFalse(FilterUtils.validate(eq, row));
    assertTrue(FilterUtils.validate(ne, row));
    assertFalse(FilterUtils.validate(in, row));

    assertTrue(FilterUtils.validate(new ValueFilter("t.c", Op.E, binary(A)), row));
    assertTrue(
        FilterUtils.validate(
            new InFilter("t.c", InFilter.InOp.IN_AND, Collections.singleton(binary(A))), row));
  }
}
