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
package cn.edu.tsinghua.iginx.engine.key;

import static cn.edu.tsinghua.iginx.engine.key.KeyPlan.error;
import static cn.edu.tsinghua.iginx.engine.shared.SqlControl.checkCancelled;

import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Binder;
import cn.edu.tsinghua.iginx.sql.SqlParser.SequenceContext;
import java.util.List;

/** The values of sequence(), assigned to the rows of the final page. */
final class KeySequence {
  final long start;
  final long increment;

  KeySequence(Binder binder, SequenceContext ctx) {
    start = ctx.start == null ? 0L : number(binder.constant(ctx.start), "start");
    increment = ctx.increment == null ? 1L : number(binder.constant(ctx.increment), "increment");
  }

  private static long number(Object value, String name) {
    if (!(value instanceof Long || value instanceof Integer)) {
      throw error("The value of " + name + " in sequence should be a long.");
    }
    return ((Number) value).longValue();
  }

  void fill(List<Object[]> rows, int index) {
    long next = start;
    for (int i = 0; i < rows.size(); i++) {
      checkCancelled();
      try {
        if (i > 0) {
          next = Math.addExact(next, increment);
        }
      } catch (ArithmeticException ex) {
        throw error("sequence() exceeds LONG range.");
      }
      rows.get(i)[index] = next;
    }
  }
}
