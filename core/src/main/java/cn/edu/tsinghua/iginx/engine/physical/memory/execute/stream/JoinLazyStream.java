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

import cn.edu.tsinghua.iginx.engine.physical.exception.InvalidOperatorParameterException;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.HeaderUtils;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.RowUtils;
import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.Join;
import java.util.Arrays;

public class JoinLazyStream extends BinaryLazyStream {

  private final Join join;

  private boolean joinByTime = false;

  private boolean joinByOrdinal = false;

  private boolean hasInitialized = false;

  private Header header;

  private Row nextA;

  private Row nextB;

  public JoinLazyStream(Join join, RowStream streamA, RowStream streamB) {
    super(streamA, streamB);
    this.join = join;
  }

  private void initialize() throws PhysicalException {
    if (hasInitialized) {
      return;
    }
    if (this.join.getJoinBy().equals(Constants.KEY)) {
      joinByTime = true;
    }
    if (this.join.getJoinBy().equals(Constants.ORDINAL)) {
      joinByOrdinal = true;
    }
    if (!joinByTime && !joinByOrdinal) {
      throw new InvalidOperatorParameterException(
          "join operator is not support for field "
              + join.getJoinBy()
              + " except for "
              + Constants.KEY
              + " and "
              + Constants.ORDINAL);
    }
    Header headerA = streamA.getHeader();
    Header headerB = streamB.getHeader();
    HeaderUtils.checkFragmentOverlap(headerA, headerB);

    if (joinByTime) {
      if (!headerA.hasKey() || !headerB.hasKey()) {
        throw new InvalidOperatorParameterException(
            "row streams for join operator by time should have timestamp.");
      }
    } else {
      if (headerA.hasKey() || headerB.hasKey()) {
        throw new InvalidOperatorParameterException(
            "row streams for join operator by ordinal shouldn't have timestamp.");
      }
    }
    header = Header.mergeFragments(Arrays.asList(headerA, headerB));
    hasInitialized = true;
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
    return nextA != null || nextB != null || streamA.hasNext() || streamB.hasNext();
  }

  @Override
  public Row next() throws PhysicalException {
    if (!hasNext()) {
      throw new IllegalStateException("row stream doesn't have more data!");
    }
    if (nextA == null && streamA.hasNext()) {
      nextA = streamA.next();
    }
    if (nextB == null && streamB.hasNext()) {
      nextB = streamB.next();
    }
    if (nextA == null) { // 流 A 被消费完毕
      Row row = nextB;
      nextB = null;
      // 做一个转换
      return buildRow(null, row);
    }
    if (nextB == null) { // 流 B 被消费完毕
      Row row = nextA;
      nextA = null;
      return buildRow(row, null);
    }
    if (joinByOrdinal) {
      Row row = buildRow(nextA, nextB);
      nextA = null;
      nextB = null;
      return row;
    }
    if (joinByTime) {
      Row row;
      if (nextA.getKey() == nextB.getKey()) {
        row = buildRow(nextA, nextB);
        nextA = null;
        nextB = null;
      } else if (nextA.getKey() < nextB.getKey()) {
        row = buildRow(nextA, null);
        nextA = null;
      } else {
        row = buildRow(null, nextB);
        nextB = null;
      }
      return row;
    }
    return null;
  }

  private Row buildRow(Row rowA, Row rowB) {
    Object[] values = new Object[header.getFieldSize()];
    if (rowA != null) {
      RowUtils.writeFragment(values, rowA, header);
    }
    if (rowB != null) {
      RowUtils.writeFragment(values, rowB, header);
    }
    return joinByTime
        ? new Row(header, rowA != null ? rowA.getKey() : rowB.getKey(), values)
        : new Row(header, values);
  }
}
