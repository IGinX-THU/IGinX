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

import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Frame;
import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Plan;
import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Slot;
import java.util.ArrayList;
import java.util.List;

/** One evaluation for every group of adjacent columns contributed by one SELECT subquery. */
final class SubqueryColumns {
  final Plan plan;
  final List<Integer> indices = new ArrayList<>();

  SubqueryColumns(Plan plan) {
    this.plan = plan;
    for (int i = 0; i < plan.slots().size(); i++) {
      Slot slot = plan.slots().get(i);
      if (slot.explicit && !slot.hidden) {
        indices.add(i);
      }
    }
    if (indices.isEmpty()) {
      throw error("The subquery has no explicit columns.");
    }
  }

  Object[] single(Frame frame) {
    List<Object[]> rows = plan.run(frame).rows;
    if (rows.size() > 1) {
      throw error("The scalar subquery returned more than one row.");
    }
    return rows.isEmpty() ? null : rows.get(0);
  }
}
