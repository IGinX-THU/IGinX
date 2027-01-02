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
package cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.function.system.utils.ValueUtils;
import cn.edu.tsinghua.iginx.thrift.DataType;

/** Converts numbers to the types of another header, which has to be LONG or DOUBLE. */
public class NumericCastLazyStream extends UnaryLazyStream {

  private final Header header;

  /** The type to convert a column to, null if the column is not converted. */
  private final DataType[] targetTypes;

  private NumericCastLazyStream(RowStream stream, Header header) throws PhysicalException {
    super(stream);
    this.header = header;
    this.targetTypes = new DataType[header.getFieldSize()];
    for (int i = 0; i < targetTypes.length; i++) {
      DataType type = header.getField(i).getType();
      targetTypes[i] = type == stream.getHeader().getField(i).getType() ? null : type;
    }
  }

  /** Returns the stream itself if it already has the given header. */
  public static RowStream cast(RowStream stream, Header header) throws PhysicalException {
    return stream.getHeader() == header ? stream : new NumericCastLazyStream(stream, header);
  }

  @Override
  public Header getHeader() {
    return header;
  }

  @Override
  public boolean hasNext() throws PhysicalException {
    return stream.hasNext();
  }

  @Override
  public Row next() throws PhysicalException {
    Row row = stream.next();
    Object[] values = row.getValues().clone();
    for (int i = 0; i < targetTypes.length; i++) {
      if (targetTypes[i] != null && values[i] != null) {
        values[i] =
            targetTypes[i] == DataType.LONG
                ? (Object) ((Number) values[i]).longValue()
                : (Object) toDouble((Number) values[i]);
      }
    }
    return new Row(header, row.getKey(), values);
  }

  private static double toDouble(Number value) {
    if (value instanceof Float) { // 0.1f becomes 0.1, just as in comparisons
      return ValueUtils.transformToDouble(new Value(value)).getDoubleV();
    }
    return value.doubleValue();
  }
}
