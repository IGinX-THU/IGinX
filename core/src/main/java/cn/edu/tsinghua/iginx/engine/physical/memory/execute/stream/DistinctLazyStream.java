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

import static cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.RowUtils.addIfAbsent;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;

public class DistinctLazyStream extends UnaryLazyStream {

  private final Deque<Row> cache;

  private final HashMap<Integer, List<Row>> rowsHashMap;
  private Header header;

  public DistinctLazyStream(RowStream stream) {
    super(stream);
    this.cache = new LinkedList<>();
    this.rowsHashMap = new HashMap<>();
  }

  @Override
  public Header getHeader() throws PhysicalException {
    if (header == null) {
      Header source = stream.getHeader();
      // 去重后的行不再有行键
      header = source.getFields().isEmpty() ? source : new Header(source.getFields());
    }
    return header;
  }

  @Override
  public boolean hasNext() throws PhysicalException {
    while (cache.isEmpty() && (stream.hasNext())) {
      update();
    }
    return !cache.isEmpty();
  }

  public void update() throws PhysicalException {
    Row row;
    if (stream.hasNext()) {
      row = stream.next();
      if (!getHeader().hasKey() && row.getHeader().hasKey()) {
        row = new Row(getHeader(), row.getValues());
      }
    } else {
      throw new IllegalStateException("row stream doesn't have more data!");
    }
    if (addIfAbsent(rowsHashMap, row)) {
      cache.addLast(row);
    }
  }

  @Override
  public Row next() throws PhysicalException {
    if (!hasNext()) {
      throw new IllegalStateException("row stream doesn't have more data!");
    }
    return cache.pollFirst();
  }
}
