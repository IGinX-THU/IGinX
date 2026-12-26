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
package cn.edu.tsinghua.iginx.sql;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MAX_VAL;
import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MIN_VAL;
import static cn.edu.tsinghua.iginx.sql.statement.DeleteStatement.MAX_KEY_RANGES;

import cn.edu.tsinghua.iginx.engine.logical.utils.DeleteKeyRanges;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.SqlControl;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Exact reduction of an already authorized, complete single-column read. */
final class DeleteQueryValues {
  private DeleteQueryValues() {}

  static void checkCancelled() {
    SqlControl control = SqlControl.current();
    String cancellation = control == null ? null : control.getCancellation();
    if (cancellation != null) {
      throw new SQLParserException(cancellation);
    }
  }

  static DeleteKeyRanges checked(DeleteKeyRanges ranges) {
    checkSize(ranges.matches().size());
    return ranges;
  }

  private static void checkSize(int size) {
    if (size > MAX_KEY_RANGES) {
      throw new SQLParserException("DELETE exceeds the exact key range limit.");
    }
  }

  static DeleteKeyRanges truth(Boolean truth) {
    DeleteKeyRanges empty = DeleteKeyRanges.membership(Collections.emptyList(), truth == null);
    return Boolean.TRUE.equals(truth) ? empty.not() : empty;
  }

  static BigDecimal scalar(List<Object> rows) {
    if (rows.size() > 1) {
      throw new SQLParserException("Scalar DELETE subquery returned more than one row.");
    }
    return rows.isEmpty() ? null : numeric(rows.get(0));
  }

  static DeleteKeyRanges compareScalars(BigDecimal left, Op op, BigDecimal right) {
    if (left == null || right == null) {
      return truth(null);
    }
    int cmp = left.compareTo(right);
    switch (op) {
      case E:
      case E_AND:
        return truth(cmp == 0);
      case NE:
      case NE_AND:
        return truth(cmp != 0);
      case L:
      case L_AND:
        return truth(cmp < 0);
      case LE:
      case LE_AND:
        return truth(cmp <= 0);
      case G:
      case G_AND:
        return truth(cmp > 0);
      case GE:
      case GE_AND:
        return truth(cmp >= 0);
      default:
        throw new SQLParserException("Unsupported DELETE scalar comparison: " + op);
    }
  }

  private static BigDecimal numeric(Object value) {
    if (value == null) {
      return null;
    }
    if (value instanceof Long
        || value instanceof Integer
        || value instanceof Short
        || value instanceof Byte) {
      return BigDecimal.valueOf(((Number) value).longValue());
    }
    if (value instanceof Float || value instanceof Double) {
      double number = ((Number) value).doubleValue();
      if (Double.isFinite(number)) {
        // Widen FLOAT exactly; never round an integer key via DOUBLE, or a fraction via LONG.
        return new BigDecimal(number);
      }
    }
    if (value instanceof BigInteger || value instanceof BigDecimal) {
      BigDecimal number =
          value instanceof BigInteger ? new BigDecimal((BigInteger) value) : (BigDecimal) value;
      // Bound the cost of decimal endpoint conversion for non-native numeric readers.
      if (number.precision() <= 4096 && Math.abs((long) number.scale()) <= 4096) {
        return number;
      }
    }
    throw new SQLParserException("DELETE KEY subquery requires finite numeric values or NULL.");
  }

  static DeleteKeyRanges quantify(Op op, boolean all, List<Object> rows) {
    // x op ALL S = NOT (x opposite(op) ANY S), including empty S and UNKNOWN.
    DeleteKeyRanges any = any(all ? Op.getOpposite(op) : op, rows);
    return all ? any.not() : any;
  }

  private static DeleteKeyRanges any(Op op, List<Object> rows) {
    Points points = Op.isEqualOp(op) ? new Points() : null;
    BigDecimal min = null, max = null;
    boolean hasNull = false;
    int index = 0;
    for (Object row : rows) {
      if ((index++ & 1023) == 0) {
        checkCancelled();
      }
      BigDecimal value = numeric(row);
      if (points != null) {
        points.add(value);
      } else if (value == null) {
        hasNull = true;
      } else {
        min = min == null ? value : min.min(value);
        max = max == null ? value : max.max(value);
      }
    }
    if (points != null) {
      return points.build();
    }
    if (min == null) {
      return truth(hasNull ? null : Boolean.FALSE);
    }
    // For two distinct numbers at least one != comparison is true for every key.
    if (Op.isNotEqualOp(op) && min.compareTo(max) != 0) {
      return truth(true);
    }
    boolean useMax = op == Op.L || op == Op.L_AND || op == Op.LE || op == Op.LE_AND;
    DeleteKeyRanges result = DeleteKeyRanges.compare(op, useMax ? max : min);
    return hasNull ? result.or(truth(null)) : result;
  }

  /** Merge points on insertion: duplicates and long consecutive runs do not expand the plan. */
  static final class Points {
    private final TreeMap<Long, Long> intervals = new TreeMap<>();
    private boolean hasNull;

    void add(BigDecimal number) {
      if (number == null) {
        hasNull = true;
        return;
      }
      if (number.stripTrailingZeros().scale() > 0
          || number.compareTo(BigDecimal.valueOf(KEY_MIN_VAL)) < 0
          || number.compareTo(BigDecimal.valueOf(KEY_MAX_VAL)) >= 0) {
        return; // No routable integer key equals this non-NULL value.
      }
      long start = number.longValueExact();
      long end = start + 1; // strictly below KEY_MAX_VAL above
      Map.Entry<Long, Long> previous = intervals.floorEntry(start);
      if (previous != null && previous.getValue() >= start) {
        if (previous.getValue() > start) {
          return;
        }
        start = previous.getKey();
        intervals.remove(start);
      }
      Long nextEnd = intervals.remove(end);
      intervals.put(start, nextEnd == null ? end : nextEnd);
      checkSize(intervals.size());
    }

    DeleteKeyRanges build() {
      List<KeyRange> ranges = new ArrayList<>(intervals.size());
      intervals.forEach((start, end) -> ranges.add(new KeyRange(start, end)));
      return DeleteKeyRanges.membership(ranges, hasNull);
    }
  }
}
