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
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.HeaderUtils;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.RowUtils;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.CrossJoin;

public class CrossJoinLazyStream extends NestedLoopLazyStream {

  private final CrossJoin crossJoin;

  private Header header;

  private boolean hasNextPair = false;

  public CrossJoinLazyStream(CrossJoin crossJoin, RowStream streamA, RowStream streamB) {
    super(streamA, streamB);
    this.crossJoin = crossJoin;
  }

  @Override
  public Header getHeader() throws PhysicalException {
    if (header == null) {
      header =
          HeaderUtils.constructNewHead(
              streamA.getHeader(),
              streamB.getHeader(),
              crossJoin.getPrefixA(),
              crossJoin.getPrefixB());
    }
    return header;
  }

  @Override
  public boolean hasNext() throws PhysicalException {
    if (!hasNextPair) {
      hasNextPair = advance();
    }
    return hasNextPair;
  }

  @Override
  public Row next() throws PhysicalException {
    if (!hasNext()) {
      throw new IllegalStateException("row stream doesn't have more data!");
    }
    hasNextPair = false;
    return RowUtils.constructNewRow(
        getHeader(), nextA, nextB, crossJoin.getPrefixA(), crossJoin.getPrefixB());
  }
}
