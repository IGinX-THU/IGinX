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
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.HeaderUtils;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.RowUtils;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.InnerJoin;
import java.util.ArrayList;
import java.util.List;

public class NestedLoopInnerJoinLazyStream extends NestedLoopLazyStream {

  private final InnerJoin innerJoin;

  private List<String> joinColumns;

  private List<String> extraJoinPaths;

  private Header header;

  private boolean hasInitialized = false;

  private Row nextRow;

  public NestedLoopInnerJoinLazyStream(InnerJoin innerJoin, RowStream streamA, RowStream streamB) {
    super(streamA, streamB);
    this.innerJoin = innerJoin;
  }

  private void initialize() throws PhysicalException {
    Header headerA = streamA.getHeader();
    Header headerB = streamB.getHeader();
    this.joinColumns = new ArrayList<>(innerJoin.getJoinColumns());

    // 计算自然连接的连接列名
    if (innerJoin.isNaturalJoin()) {
      RowUtils.fillNaturalJoinColumns(
          joinColumns, headerA, headerB, innerJoin.getPrefixA(), innerJoin.getPrefixB());
    }

    // 检查连接列名是否合法
    RowUtils.checkJoinColumns(
        joinColumns, headerA, headerB, innerJoin.getPrefixA(), innerJoin.getPrefixB());

    // 检查左右两表需要进行额外连接的path
    extraJoinPaths = new ArrayList<>();
    if (!innerJoin.getExtraJoinPrefix().isEmpty()) {
      extraJoinPaths =
          RowUtils.getSamePathWithSpecificPrefix(headerA, headerB, innerJoin.getExtraJoinPrefix());
    }

    // 计算连接之后的header
    this.header =
        HeaderUtils.constructNewHead(
            headerA,
            headerB,
            innerJoin.getPrefixA(),
            innerJoin.getPrefixB(),
            true,
            joinColumns,
            extraJoinPaths);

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
    if (nextRow != null) {
      return true;
    }
    if (!hasInitialized) {
      initialize();
    }
    while (nextRow == null && advance()) {
      nextRow = tryMatch();
    }
    return nextRow != null;
  }

  private Row tryMatch() throws PhysicalException {
    if (!RowUtils.equalOnSpecificPaths(nextA, nextB, extraJoinPaths)) {
      return null;
    } else if (!RowUtils.equalOnSpecificPaths(
        nextA, nextB, innerJoin.getPrefixA(), innerJoin.getPrefixB(), joinColumns)) {
      return null;
    }
    Row joinedRow =
        RowUtils.constructNewRow(
            header,
            nextA,
            nextB,
            innerJoin.getPrefixA(),
            innerJoin.getPrefixB(),
            true,
            joinColumns,
            extraJoinPaths);
    if (innerJoin.getFilter() != null) {
      if (!FilterUtils.validate(innerJoin.getFilter(), joinedRow)) {
        return null;
      }
    }
    return joinedRow;
  }

  @Override
  public Row next() throws PhysicalException {
    if (!hasNext()) {
      throw new IllegalStateException("row stream doesn't have more data!");
    }

    Row ret = nextRow;
    nextRow = null;
    return ret;
  }
}
