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
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Deque;
import java.util.List;

/** 去除所有行都为空值的列。只缓存确定结果表头所需的行：每一列都出现过非空值之后，剩余的行不再缓存 */
public class RemoveNullColumnLazyStream extends UnaryLazyStream {

  private final Deque<Row> cache = new ArrayDeque<>();

  private int[] remainIndexes;

  private Header header;

  public RemoveNullColumnLazyStream(RowStream stream) {
    super(stream);
  }

  private void initialize() throws PhysicalException {
    if (header != null) {
      return;
    }
    Header inputHeader = stream.getHeader();
    int fieldSize = inputHeader.getFieldSize();
    BitSet nonNullColumns = new BitSet(fieldSize);
    while (nonNullColumns.cardinality() < fieldSize && stream.hasNext()) {
      Row row = stream.next();
      for (int i = nonNullColumns.nextClearBit(0);
          i < fieldSize;
          i = nonNullColumns.nextClearBit(i + 1)) {
        if (row.getValue(i) != null) {
          nonNullColumns.set(i);
        }
      }
      cache.addLast(row);
    }

    if (cache.isEmpty() || nonNullColumns.cardinality() == fieldSize) { // 没有数据或没有空列
      header = inputHeader;
      return;
    }

    // 全是空列时，结果没有列，也没有行
    if (nonNullColumns.isEmpty()) {
      cache.clear();
    }
    remainIndexes = nonNullColumns.stream().toArray();
    List<Field> fields = new ArrayList<>(remainIndexes.length);
    for (int index : remainIndexes) {
      fields.add(inputHeader.getField(index));
    }
    header = new Header(inputHeader.getKey(), fields);
  }

  @Override
  public Header getHeader() throws PhysicalException {
    initialize();
    return header;
  }

  @Override
  public boolean hasNext() throws PhysicalException {
    initialize();
    return !cache.isEmpty() || stream.hasNext();
  }

  @Override
  public Row next() throws PhysicalException {
    if (!hasNext()) {
      throw new IllegalStateException("row stream doesn't have more data!");
    }
    Row row = cache.isEmpty() ? stream.next() : cache.pollFirst();
    if (remainIndexes == null) {
      return row;
    }
    Object[] values = new Object[remainIndexes.length];
    for (int i = 0; i < values.length; i++) {
      values[i] = row.getValue(remainIndexes[i]);
    }
    return new Row(header, row.getKey(), values);
  }
}
