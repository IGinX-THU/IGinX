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
import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Data;
import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Expr;
import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Frame;
import cn.edu.tsinghua.iginx.sql.SqlParser.ExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.LimitClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.OrderByClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.OrderItemContext;
import java.util.ArrayList;
import java.util.List;

/** ORDER BY, LIMIT and OFFSET over materialized rows. */
final class KeyOrder {
  private KeyOrder() {}

  static Data tail(
      Data input,
      Binder binder,
      Frame parent,
      OrderByClauseContext order,
      LimitClauseContext limit) {
    if (order == null && limit == null) {
      return input;
    }
    List<Sort> sorts = bind(binder, order);
    List<Candidate> candidates = new ArrayList<>(input.rows.size());
    for (Object[] row : input.rows) {
      checkCancelled();
      candidates.add(new Candidate(row, new Frame(row, parent), sorts));
    }
    return new Data(input.slots, page(candidates, sorts, limit));
  }

  static List<Sort> bind(Binder binder, OrderByClauseContext order) {
    List<Sort> sorts = new ArrayList<>();
    if (order != null) {
      if (order.KEY() != null) {
        sorts.add(new Sort(binder.key(), null, order.DESC() != null));
      }
      for (OrderItemContext item : order.orderItem()) {
        Expr expr = item.path() != null ? binder.path(item.path()) : binder.expr(item.expression());
        sorts.add(new Sort(expr, item.expression(), item.DESC() != null));
      }
    }
    return sorts;
  }

  static List<Object[]> page(
      List<Candidate> candidates, List<Sort> sorts, LimitClauseContext limit) {
    if (!sorts.isEmpty()) {
      candidates.sort(
          (a, b) -> {
            checkCancelled();
            for (int i = 0; i < sorts.size(); i++) {
              Object x = a.sortKeys[i];
              Object y = b.sortKeys[i];
              int cmp = sorts.get(i).descending ? compare(y, x) : compare(x, y);
              if (cmp != 0) {
                return cmp;
              }
            }
            return 0;
          });
    }
    int start = 0;
    int end = candidates.size();
    if (limit != null) {
      try {
        if (limit.offsetClause() != null) {
          start = (int) Math.min(end, Long.parseLong(limit.offsetClause().INT().getText()));
        }
        end = start + (int) Math.min(end - start, Long.parseLong(limit.INT().getText()));
      } catch (NumberFormatException ex) {
        throw error("The LIMIT or OFFSET in '" + limit.getText() + "' is out of range.");
      }
    }
    List<Object[]> rows = new ArrayList<>(end - start);
    for (int i = start; i < end; i++) {
      rows.add(candidates.get(i).values);
    }
    return rows;
  }

  private static int compare(Object a, Object b) {
    if (a == b) {
      return 0;
    }
    if (a == null || b == null) {
      return a == null ? 1 : -1;
    }
    return a instanceof Long && b instanceof Long
        ? Long.compare((Long) a, (Long) b)
        : KeyExpressions.compare(a, b);
  }

  static final class Sort {
    Expr expr;
    final ExpressionContext expression;
    final boolean descending;
    int projected = -1;

    Sort(Expr expr, ExpressionContext expression, boolean descending) {
      this.expr = expr;
      this.expression = expression;
      this.descending = descending;
    }
  }

  static final class Candidate {
    private static final Object[] NO_SORT_KEYS = new Object[0];
    final Object[] values;
    final Object[] sortKeys;

    Candidate(Object[] values, Frame frame, List<Sort> sorts) {
      this.values = values;
      sortKeys = sorts.isEmpty() ? NO_SORT_KEYS : new Object[sorts.size()];
      for (int i = 0; i < sorts.size(); i++) {
        Sort sort = sorts.get(i);
        sortKeys[i] = sort.projected < 0 ? sort.expr.get(frame) : values[sort.projected];
      }
    }
  }
}
