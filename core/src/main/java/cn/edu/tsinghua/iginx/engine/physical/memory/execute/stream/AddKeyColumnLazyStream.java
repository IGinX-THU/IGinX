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
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalTaskExecuteFailureException;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.AddKeyColumn;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class AddKeyColumnLazyStream extends UnaryLazyStream {

  private final AddKeyColumn addKeyColumn;

  private Header header;

  public AddKeyColumnLazyStream(AddKeyColumn addKeyColumn, RowStream stream) {
    super(stream);
    this.addKeyColumn = addKeyColumn;
  }

  @Override
  public Header getHeader() throws PhysicalException {
    if (header == null) {
      Header input = stream.getHeader();
      List<Field> fields = new ArrayList<>(input.getFields());
      fields.add(new Field(addKeyColumn.getColumn(), DataType.LONG));
      header = new Header(input.getKey(), fields);
    }
    return header;
  }

  @Override
  public boolean hasNext() throws PhysicalException {
    return stream.hasNext();
  }

  @Override
  public Row next() throws PhysicalException {
    Header header = getHeader();
    if (!header.hasKey()) {
      throw new PhysicalTaskExecuteFailureException("The current query does not have a row key.");
    }
    Row row = stream.next();
    int size = row.getValues().length;
    Object[] values = Arrays.copyOf(row.getValues(), size + 1);
    values[size] = row.getKey();
    return new Row(header, row.getKey(), values);
  }
}
