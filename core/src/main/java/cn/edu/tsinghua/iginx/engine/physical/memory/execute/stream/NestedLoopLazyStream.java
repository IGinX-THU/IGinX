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
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import java.util.ArrayList;
import java.util.List;

/**
 * Pairs every row of the first stream with every row of the second one, which is kept in memory.
 */
abstract class NestedLoopLazyStream extends BinaryLazyStream {

  protected List<Row> rowsB;

  protected Row nextA;

  protected Row nextB;

  protected int indexB;

  protected NestedLoopLazyStream(RowStream streamA, RowStream streamB) {
    super(streamA, streamB);
  }

  /** Moves on to the next pair of rows, false if there is none. */
  protected boolean advance() throws PhysicalException {
    if (rowsB == null) {
      rowsB = new ArrayList<>();
      while (streamB.hasNext()) {
        rowsB.add(streamB.next());
      }
    }
    while (nextA == null || indexB + 1 >= rowsB.size()) {
      if (nextA != null) {
        finishA();
        nextA = null;
      }
      if (!streamA.hasNext()) {
        return false;
      }
      nextA = streamA.next();
      indexB = -1;
    }
    nextB = rowsB.get(++indexB);
    return true;
  }

  /**
   * Called when the current row of the first stream has been paired with all rows of the second.
   */
  protected void finishA() {}
}
