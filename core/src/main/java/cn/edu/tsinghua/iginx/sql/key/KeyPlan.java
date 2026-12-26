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
package cn.edu.tsinghua.iginx.sql.key;

import cn.edu.tsinghua.iginx.engine.shared.SqlControl;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.sql.SqlParser.*;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.thrift.ColumnRole;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.*;
import java.util.function.Function;

/** Late-bound SQL blocks. A slot is addressed by its index within one scope, never its label. */
final class KeyPlan {
  private KeyPlan() {}

  /** name is relative to source; field holds the output label, physical type and tags. */
  static final class Slot {
    final String source;
    final String name;
    final Field field;
    final ColumnRole role;
    final boolean hidden;
    final boolean explicit;

    Slot(
        String source,
        String name,
        Field field,
        ColumnRole role,
        boolean hidden,
        boolean explicit) {
      this.source = source;
      this.name = name;
      this.field = field;
      this.role = role;
      this.hidden = hidden;
      this.explicit = explicit;
    }

    boolean key() {
      return role == ColumnRole.ROW_KEY;
    }
  }

  /**
   * A query-local result; rows contain a value per slot, including the key and hidden join slots.
   */
  static final class Data {
    final List<Slot> slots;
    final List<Object[]> rows;

    Data(List<Slot> slots, List<Object[]> rows) {
      this.slots = slots;
      this.rows = rows;
    }

    int keyIndex() {
      for (int i = 0; i < slots.size(); i++) if (slots.get(i).key()) return i;
      return -1;
    }

    List<Integer> explicitIndices() {
      List<Integer> indices = new ArrayList<>();
      for (int i = 0; i < slots.size(); i++) {
        Slot slot = slots.get(i);
        if (slot.explicit && !slot.hidden) indices.add(i);
      }
      return indices;
    }
  }

  /** Parent frames are immutable correlated inputs; group is non-null only after aggregation. */
  static final class Frame {
    final Object[] row;
    final Frame parent;
    final List<Frame> group;
    final Long windowStart;
    final Long windowEnd;
    // Set only while evaluating the whole WHERE predicate for one JOIN input.
    int predicateKey = -1;
    Map<KeyFunctions.Call, Object> predicateValues;

    Frame(Object[] row, Frame parent) {
      this(row, parent, null, null, null);
    }

    Frame(Object[] row, Frame parent, List<Frame> group, Long windowStart, Long windowEnd) {
      this.row = row;
      this.parent = parent;
      this.group = group;
      this.windowStart = windowStart;
      this.windowEnd = windowEnd;
    }
  }

  /** Evaluation is separate from binding, including for an empty source or inactive CASE branch. */
  static final class Expr {
    final String name;
    final DataType type;
    final boolean aggregate;
    final boolean usesKey;
    final int direct;
    final Function<Frame, Object> eval;

    Expr(
        String name,
        DataType type,
        boolean aggregate,
        boolean usesKey,
        int direct,
        Function<Frame, Object> eval) {
      this.name = name;
      this.type = type;
      this.aggregate = aggregate;
      this.usesKey = usesKey;
      this.direct = direct;
      this.eval = eval;
    }

    Object get(Frame frame) {
      try {
        return eval.apply(frame);
      } catch (ArithmeticException e) {
        throw error("Arithmetic error in " + name + ": " + e.getMessage());
      }
    }
  }

  /** Subqueries are bound once; only correlated plans need to execute per outer row. */
  interface Plan {
    List<Slot> slots();

    Data run(Frame parent);

    // Each input relation contributes one key, even if projected repeatedly. A missing
    // key is a schema error for AllKeys, unlike a NULL supplied by an outer join.
    default int[] sourceKeys() {
      List<Slot> fields = slots();
      for (int i = 0; i < fields.size(); i++) {
        if (fields.get(i).key() && !fields.get(i).hidden) return new int[] {i};
      }
      return new int[] {-1};
    }
  }

  interface Binder {
    Expr expr(ExpressionContext ctx);

    Expr path(PathContext ctx);

    Expr key();

    Expr condition(OrExpressionContext ctx);

    Plan subquery(SubqueryContext ctx);

    Object constant(ConstantContext ctx);
  }

  static SQLParserException error(String message) {
    return new SQLParserException(message);
  }

  static SQLParserException ambiguousColumn(String name) {
    return error(Header.ambiguousColumnMessage(name));
  }

  static SQLParserException missingKey(String path) {
    return error("No row key is available for '" + path + "'.");
  }

  static void checkCancelled() {
    SqlControl control = SqlControl.current();
    if (control != null && control.getCancellation() != null) {
      throw error(control.getCancellation());
    }
  }
}
