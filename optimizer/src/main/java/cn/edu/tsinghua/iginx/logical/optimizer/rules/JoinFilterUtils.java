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
package cn.edu.tsinghua.iginx.logical.optimizer.rules;

import cn.edu.tsinghua.iginx.engine.shared.operator.AbstractJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.JoinLogicalSchema;
import cn.edu.tsinghua.iginx.engine.shared.operator.JoinLogicalSchema.Origin;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import java.util.ArrayList;
import java.util.List;

/** Classify only complete, null-rejecting comparisons. Never split OR or move a NOT's child. */
final class JoinFilterUtils {
  private JoinFilterUtils() {}

  enum Target {
    LEFT,
    RIGHT,
    CROSS_INPUT,
    KEEP
  }

  static List<Filter> conjuncts(Filter filter) {
    List<Filter> result = new ArrayList<>();
    if (filter instanceof AndFilter) {
      for (Filter child : ((AndFilter) filter).getChildren()) {
        result.addAll(conjuncts(child));
      }
    } else if (filter != null) {
      result.add(filter);
    }
    return result;
  }

  static Target target(AbstractJoin join, Filter filter) {
    if (filter instanceof ValueFilter) {
      ValueFilter value = (ValueFilter) filter;
      return value.getValue().isNull() ? Target.KEEP : target(join, value.getPath());
    }
    if (filter instanceof PathFilter) {
      PathFilter path = (PathFilter) filter;
      Target a = target(join, path.getPathA());
      Target b = target(join, path.getPathB());
      if (a == Target.KEEP || b == Target.KEEP) {
        return Target.KEEP;
      }
      return a == b ? a : Target.CROSS_INPUT;
    }
    return Target.KEEP;
  }

  private static Target target(AbstractJoin join, String path) {
    JoinLogicalSchema schema = join.getJoinLogicalSchema();
    if (schema == null) {
      return Target.KEEP;
    }
    Origin origin = schema.originOf(path);
    if (origin == Origin.LEFT) {
      return Target.LEFT;
    }
    if (origin == Origin.RIGHT) {
      return Target.RIGHT;
    }
    return Target.KEEP;
  }
}
