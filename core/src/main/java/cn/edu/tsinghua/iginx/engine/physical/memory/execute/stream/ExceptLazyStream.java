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
import static cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.RowUtils.getSetHash;
import static cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.RowUtils.isValueEqualRow;
import static cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.RowUtils.needTypeCastInSet;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.Except;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;

public class ExceptLazyStream extends BinaryLazyStream {

  private final Except except;

  private final HashMap<Integer, List<Row>> targetHashMap;

  private final HashMap<Integer, List<Row>> rowsBHashMap;

  private final Deque<Row> cache;

  private Header header;

  private boolean isDistinct;

  private boolean hasKey;

  private boolean[] needTypeCast;

  private boolean hasInitialized = false;

  public ExceptLazyStream(Except except, RowStream streamA, RowStream streamB) {
    super(streamA, streamB);
    this.except = except;
    this.targetHashMap = new HashMap<>();
    this.rowsBHashMap = new HashMap<>();
    this.cache = new LinkedList<>();
  }

  private void initialize() throws PhysicalException {
    // 检查输入两表的header是否可比较
    checkHeadersComparable(streamA.getHeader(), streamB.getHeader());

    // 检查是否需要类型转换
    this.needTypeCast = needTypeCastInSet(streamA.getHeader(), streamB.getHeader());

    this.header = streamA.getHeader();
    this.isDistinct = except.isDistinct();
    this.hasKey = header.hasKey();

    // 扫描右表建立哈希表
    int hash;
    while (streamB.hasNext()) {
      Row rowB = streamB.next();
      hash = getSetHash(rowB, hasKey, needTypeCast);
      List<Row> rowsBExist = rowsBHashMap.computeIfAbsent(hash, k -> new ArrayList<>());
      rowsBExist.add(rowB);
    }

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
    while (cache.isEmpty() && streamA.hasNext()) {
      tryMatch();
    }
    return !cache.isEmpty();
  }

  private void tryMatch() throws PhysicalException {
    Row rowA = streamA.next();

    int hash;
    hash = getSetHash(rowA, hasKey, needTypeCast);

    // 筛去左表和右表的公共部分
    List<Row> rowsB = rowsBHashMap.computeIfAbsent(hash, k -> new ArrayList<>());
    for (Row rowB : rowsB) {
      if (isValueEqualRow(rowA, rowB, hasKey)) {
        return;
      }
    }

    // 去重
    if (isDistinct) {
      List<Row> rowsExist = targetHashMap.computeIfAbsent(hash, k -> new ArrayList<>());
      for (Row rowExist : rowsExist) {
        if (isValueEqualRow(rowA, rowExist, hasKey)) {
          return;
        }
      }
      rowsExist.add(rowA);
    }

    cache.addLast(rowA);
  }

  @Override
  public Row next() throws PhysicalException {
    if (!hasNext()) {
      throw new IllegalStateException("row stream doesn't have more data!");
    }
    return cache.pollFirst();
  }
}
