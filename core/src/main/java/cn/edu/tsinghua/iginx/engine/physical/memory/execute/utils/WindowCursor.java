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
package cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStreamWrapper;
import cn.edu.tsinghua.iginx.engine.shared.operator.Downsample;
import java.math.BigInteger;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.List;

/** Nonempty windows over ascending signed keys. Keep only samples needed by overlapping windows. */
public final class WindowCursor {
  private final RowStreamWrapper input;
  private final Deque<Row> active = new ArrayDeque<>();
  private final BigInteger width;
  private final BigInteger slide;
  private final long upper;
  private final boolean implicit;
  private BigInteger next;
  private boolean done;
  private long start;
  private long end;

  public WindowCursor(Downsample op, RowStream stream) {
    // Physical scan streams are ordered. Materialized transforms and set results need
    // not be, and can be passed to either memory executor.
    if (stream instanceof Table) {
      Table table = (Table) stream;
      List<Row> rows = new ArrayList<>(table.getRows());
      rows.sort(Comparator.comparingLong(Row::getKey));
      stream = new Table(table.getHeader(), rows);
    }
    input = new RowStreamWrapper(stream);
    width = BigInteger.valueOf(op.getPrecision());
    slide = BigInteger.valueOf(op.getSlideDistance());
    implicit = op.notSetInterval();
    upper = op.getKeyRange().getActualEndKey();
    if (!implicit) next = BigInteger.valueOf(op.getKeyRange().getActualBeginKey());
  }

  public long start() {
    return start;
  }

  public long end() {
    return end;
  }

  private boolean available() throws PhysicalException {
    return input.hasNext() && input.nextTimestamp() <= upper;
  }

  public List<Row> advance() throws PhysicalException {
    if (next == null && available()) next = BigInteger.valueOf(input.nextTimestamp());
    while (!done && next != null && next.compareTo(BigInteger.valueOf(upper)) <= 0) {
      start = next.longValueExact();
      while (!active.isEmpty() && active.getFirst().getKey() < start) active.removeFirst();
      while (available() && input.nextTimestamp() < start) input.next();
      if (active.isEmpty() && !available()) return null;
      BigInteger last = next.add(width).subtract(BigInteger.ONE);
      if (active.isEmpty()) {
        BigInteger gap = BigInteger.valueOf(input.nextTimestamp()).subtract(last);
        if (gap.signum() > 0) {
          // A sparse range can span more than Long.MAX_VALUE empty windows.
          next = next.add(gap.add(slide).subtract(BigInteger.ONE).divide(slide).multiply(slide));
          continue;
        }
      }
      try {
        end = last.longValueExact();
      } catch (ArithmeticException e) {
        throw new PhysicalException("Window end exceeds LONG range at " + start);
      }
      while (available() && input.nextTimestamp() <= end) active.addLast(input.next());
      done = implicit ? !available() : end >= upper;
      next = next.add(slide);
      return new ArrayList<>(active);
    }
    return null;
  }
}
