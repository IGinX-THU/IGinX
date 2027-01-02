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

import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.operator.Limit;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Applies the limit and the offset of a {@link Limit} to each group of rows. */
public class GroupLimiter {

  private final Limit limit;

  private final Map<List<Object>, Integer> counts = new HashMap<>();

  public GroupLimiter(Limit limit) {
    this.limit = limit;
  }

  /** Call once for each row, in order. */
  public boolean accepts(Row row) {
    List<Object> group = new ArrayList<>();
    for (String column : limit.getGroupByColumns()) {
      Object value = row.getValue(column);
      group.add(value instanceof byte[] ? ByteBuffer.wrap((byte[]) value) : value);
    }
    int position = counts.merge(group, 1, Integer::sum) - 1;
    return position >= limit.getOffset() && position - limit.getOffset() < limit.getLimit();
  }
}
