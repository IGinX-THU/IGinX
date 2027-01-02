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

import static cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.HeaderUtils.checkHeadersComparable;
import static cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.HeaderUtils.getUnionHeader;
import static cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.RowUtils.getSetHash;
import static cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.RowUtils.isValueEqualRow;
import static cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.RowUtils.needTypeCastInSet;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;

public class UnionDistinctLazyStream extends BinaryLazyStream {

  private final HashMap<Integer, List<Row>> hashMap;

  private final Deque<Row> cache;

  private RowStream inputA;

  private RowStream inputB;

  private Header header;

  private boolean hasKey;

  private boolean needTypeCast;

  private boolean hasInitialized = false;

  public UnionDistinctLazyStream(RowStream streamA, RowStream streamB) {
    super(streamA, streamB);
    this.hashMap = new HashMap<>();
    this.cache = new LinkedList<>();
  }

  private void initialize() throws PhysicalException {
    // 检查输入两表的header是否可比较
    checkHeadersComparable(streamA.getHeader(), streamB.getHeader());

    // 两侧类型不同的数值列先转换为公共类型
    Header headerA = getUnionHeader(streamA.getHeader(), streamB.getHeader());
    Header headerB = getUnionHeader(streamB.getHeader(), streamA.getHeader());
    this.inputA = NumericCastLazyStream.cast(streamA, headerA);
    this.inputB = NumericCastLazyStream.cast(streamB, headerB);

    // 检查是否需要类型转换
    this.needTypeCast = needTypeCastInSet(headerA, headerB);

    this.header = headerA;
    this.hasKey = header.hasKey();
    this.hasInitialized = true;
  }

  @Override
  public Header getHeader() throws PhysicalException {
    if (!hasInitialized) {
      initialize();
    }
    return header;
  }

  @Override
  public boolean hasNext() throws PhysicalException {
    if (!hasInitialized) {
      initialize();
    }
    while (cache.isEmpty() && (inputA.hasNext() || inputB.hasNext())) {
      tryMatch();
    }
    return !cache.isEmpty();
  }

  private void tryMatch() throws PhysicalException {
    Row row;
    if (inputA.hasNext()) {
      row = inputA.next();
    } else if (inputB.hasNext()) {
      row = inputB.next();
    } else {
      throw new IllegalStateException("row stream doesn't have more data!");
    }

    int hash;
    hash = getSetHash(row, hasKey, needTypeCast);

    List<Row> rowsExist = hashMap.computeIfAbsent(hash, k -> new ArrayList<>());
    // 去重
    for (Row rowExist : rowsExist) {
      if (isValueEqualRow(rowExist, row, hasKey)) {
        return;
      }
    }

    Row targetRow;
    if (hasKey) {
      targetRow = new Row(header, row.getKey(), row.getValues());
    } else {
      targetRow = new Row(header, row.getValues());
    }
    rowsExist.add(targetRow);
    cache.addLast(targetRow);
  }

  @Override
  public Row next() throws PhysicalException {
    if (!hasNext()) {
      throw new IllegalStateException("row stream doesn't have more data!");
    }
    return cache.pollFirst();
  }
}
