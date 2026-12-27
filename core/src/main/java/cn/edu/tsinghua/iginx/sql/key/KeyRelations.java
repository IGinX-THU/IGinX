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

import static cn.edu.tsinghua.iginx.engine.shared.SqlControl.checkCancelled;
import static cn.edu.tsinghua.iginx.engine.shared.function.system.utils.ValueUtils.isNumericType;
import static cn.edu.tsinghua.iginx.sql.key.KeyPlan.error;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.SOURCE_KEY;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.VALUE;

import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Binder;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Data;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Expr;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Frame;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Plan;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Slot;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import org.antlr.v4.runtime.tree.ParseTree;

/** Binary SQL relations. Bind layouts once, but keep all row state local to each invocation. */
final class KeyRelations {
  private KeyRelations() {}

  static Plan join(
      Plan left,
      Plan right,
      SqlParser.JoinPartContext ctx,
      boolean commaByKey,
      Function<List<Slot>, Binder> binderFactory) {
    SqlParser.JoinContext kind = ctx.join();
    // Sources aligned by a comma are a FULL JOIN ... USING KEY.
    boolean byKey = commaByKey && ctx.COMMA() != null;
    boolean keepLeft = byKey || (kind != null && (kind.LEFT() != null || kind.FULL() != null));
    boolean keepRight = byKey || (kind != null && (kind.RIGHT() != null || kind.FULL() != null));
    List<Using> using =
        byKey
            ? Collections.singletonList(
                new Using(currentKey(left.slots()), currentKey(right.slots())))
            : bindUsing(left.slots(), right.slots(), ctx);
    JoinLayout layout = new JoinLayout(left.slots(), right.slots(), using, keepRight && !keepLeft);
    int[] origins = layout.origins(left, right);
    // ON can narrow the candidate set, but only USING/NATURAL may merge output slots.
    List<ColumnPair> keys = new ArrayList<>(using);
    Expr on;
    if (ctx.orExpression() == null) {
      on = null;
    } else {
      Binder binder = binderFactory.apply(layout.slots);
      on = binder.condition(ctx.orExpression());
      if (on.aggregate) {
        throw error("Aggregate functions are not allowed in JOIN ON.");
      }
      collectEqualities(ctx.orExpression(), binder, layout.left.length, keys);
    }

    return new Plan() {
      @Override
      public List<Slot> slots() {
        return layout.slots;
      }

      @Override
      public int[] sourceKeys() {
        return origins;
      }

      @Override
      public Data run(Frame parent) {
        List<Object[]> a = left.run(parent).rows;
        List<Object[]> b = right.run(parent).rows;
        List<Object[]> rows = new ArrayList<>();
        List<Object[]> unmatchedLeft = keepLeft ? new ArrayList<>() : Collections.emptyList();
        boolean[] matchedRight = keepRight ? new boolean[b.size()] : null;
        Map<Object, List<Integer>> index = new HashMap<>();
        if (!keys.isEmpty() && !a.isEmpty()) {
          for (int i = 0; i < b.size(); i++) {
            checkCancelled();
            Object key = joinKey(b.get(i), keys, false);
            if (key != null) {
              index.computeIfAbsent(key, k -> new ArrayList<>()).add(i);
            }
          }
        }
        for (Object[] l : a) {
          checkCancelled();
          List<Integer> hits = null;
          if (!keys.isEmpty()) {
            hits = index.getOrDefault(joinKey(l, keys, true), Collections.emptyList());
          }
          boolean matched = false;
          int count = hits == null ? b.size() : hits.size();
          for (int i = 0; i < count; i++) {
            checkCancelled();
            int j = hits == null ? i : hits.get(i);
            Object[] combined = layout.row(l, b.get(j));
            if (on != null && !Boolean.TRUE.equals(on.get(new Frame(combined, parent)))) {
              continue;
            }
            rows.add(combined);
            matched = true;
            if (keepRight) {
              matchedRight[j] = true;
            }
          }
          if (keepLeft && !matched) {
            unmatchedLeft.add(l);
          }
        }
        // Preserve the legacy outer JOIN order: matches, left padding, right padding.
        for (Object[] l : unmatchedLeft) {
          checkCancelled();
          rows.add(layout.row(l, null));
        }
        if (keepRight) {
          for (int i = 0; i < b.size(); i++) {
            checkCancelled();
            if (!matchedRight[i]) {
              rows.add(layout.row(null, b.get(i)));
            }
          }
        }
        // Unmatched right rows were appended last. Stable sorting keeps every equal-key
        // match in encounter order; the SELECT's explicit ORDER BY still runs afterwards.
        int key = layout.commonKeyIndex;
        if (key >= 0) {
          rows.sort(
              (x, y) -> {
                checkCancelled();
                return Long.compare((Long) x[key], (Long) y[key]);
              });
        }
        return new Data(slots(), rows);
      }
    };
  }

  // Only positive conjuncts are necessary for ON to be true. Never descend into OR or NOT.
  private static void collectEqualities(
      SqlParser.OrExpressionContext ctx, Binder binder, int leftWidth, List<ColumnPair> keys) {
    if (ctx.andExpression().size() != 1) {
      return;
    }
    for (SqlParser.PredicateContext term : ctx.andExpression(0).predicate()) {
      if (term.NOT() != null || term.EXCLAMATION() != null) {
        continue;
      }
      if (term.orExpression() != null) {
        collectEqualities(term.orExpression(), binder, leftWidth, keys);
      } else if (term.comparisonOperator() != null
          && Op.isEqualOp(Op.str2Op(term.comparisonOperator().getText()))) {
        int a = directSlot(term.getChild(0), binder);
        int b = directSlot(term.getChild(2), binder);
        // ON slots are concatenated, including hidden columns from earlier joins.
        int left = Math.min(a, b);
        int right = Math.max(a, b);
        if (left >= 0 && left < leftWidth && right >= leftWidth) {
          keys.add(new ColumnPair(left, right - leftWidth));
        }
      }
    }
  }

  private static int directSlot(ParseTree node, Binder binder) {
    while (node instanceof SqlParser.ExpressionContext) {
      SqlParser.ExpressionContext expr = (SqlParser.ExpressionContext) node;
      node = expr.inBracketExpr != null ? expr.inBracketExpr : expr.path();
    }
    if (!(node instanceof SqlParser.PathContext)) {
      return -1;
    }
    SqlParser.PathContext path = (SqlParser.PathContext) node;
    for (SqlParser.NodeNameContext part : path.nodeName()) {
      if (part.STAR() != null) {
        return -1;
      }
    }
    // The binder distinguishes KEY from quoted values and marks outer references as non-direct.
    return binder.path(path).direct;
  }

  private static class ColumnPair {
    final int left;
    final int right;

    ColumnPair(int left, int right) {
      this.left = left;
      this.right = right;
    }
  }

  private static final class Using extends ColumnPair {
    int output;

    Using(int left, int right) {
      super(left, right);
    }
  }

  private static List<Using> bindUsing(
      List<Slot> left, List<Slot> right, SqlParser.JoinPartContext ctx) {
    boolean natural = ctx.join() != null && ctx.join().NATURAL() != null;
    if (natural && (ctx.USING() != null || ctx.orExpression() != null)) {
      throw error("NATURAL JOIN cannot specify ON or USING.");
    }
    if (!natural && ctx.USING() == null) {
      return Collections.emptyList();
    }
    // The grammar also accepts a bare KEY token outside colList.
    boolean key = ctx.getToken(SqlParser.KEY, 0) != null;
    Set<String> names = new LinkedHashSet<>();
    if (ctx.colList() != null) {
      for (SqlParser.PathContext path : ctx.colList().path()) {
        if (KeyNames.isKey(path)) {
          if (key || path.nodeName().size() != 1) {
            throw error("Duplicate or qualified KEY in USING.");
          }
          key = true;
        } else if (!names.add(KeyNames.path(path))) {
          throw error("Column '" + path.getText() + "' occurs more than once in USING.");
        }
      }
    }
    List<Using> items = new ArrayList<>();
    if (key) {
      items.add(new Using(currentKey(left), currentKey(right)));
    }
    if (!natural && names.isEmpty()) {
      if (!key) {
        throw error("USING requires at least one column.");
      }
      return items;
    }
    Map<Pair<String, Map<String, String>>, Integer> a = columns(left, natural, names);
    Map<Pair<String, Map<String, String>>, Integer> b = columns(right, natural, names);
    if (!natural && !a.keySet().equals(b.keySet())) {
      throw error("USING columns must have matching paths and tags: " + names);
    }
    for (Map.Entry<Pair<String, Map<String, String>>, Integer> entry : a.entrySet()) {
      Integer r = b.get(entry.getKey());
      if (r != null) {
        if (entry.getValue() < 0 || r < 0) {
          throw error("Join column '" + entry.getKey().k + "' is ambiguous.");
        }
        items.add(new Using(entry.getValue(), r));
      }
    }
    return items;
  }

  private static int currentKey(List<Slot> slots) {
    // Repeated ROW_KEY positions all refer to a single current key.
    for (int i = 0; i < slots.size(); i++) {
      if (slots.get(i).key() && !slots.get(i).hidden) {
        return i;
      }
    }
    throw error("USING KEY requires a row key on both sides.");
  }

  private static Map<Pair<String, Map<String, String>>, Integer> columns(
      List<Slot> slots, boolean natural, Set<String> names) {
    Map<Pair<String, Map<String, String>>, Integer> columns = new LinkedHashMap<>();
    Set<String> missing = new LinkedHashSet<>(names);
    for (int i = 0; i < slots.size(); i++) {
      Slot s = slots.get(i);
      if (s.hidden || s.role != VALUE || (!natural && !names.contains(s.name))) {
        continue;
      }
      missing.remove(s.name);
      // A quoted alias can literally contain the text used to display a tag set.
      columns.merge(new Pair<>(s.name, s.field.getTags()), i, (a, b) -> -1);
    }
    if (!missing.isEmpty()) {
      throw error("The following USING columns are missing: " + missing + ".");
    }
    return columns;
  }

  /** NULL in any component is never indexed, unlike NULL in a set operation. */
  private static Object joinKey(Object[] row, List<ColumnPair> items, boolean left) {
    List<Object> tuple = items.size() == 1 ? null : new ArrayList<>(items.size());
    for (ColumnPair item : items) {
      Object value = row[left ? item.left : item.right];
      if (value == null) {
        return null;
      }
      if (tuple == null) {
        return KeyExpressions.normalize(value);
      }
      tuple.add(KeyExpressions.normalize(value));
    }
    return tuple;
  }

  /** Original slots stay in source order for qualified stars, including hidden USING values. */
  private static final class JoinLayout {
    final List<Slot> slots = new ArrayList<>();
    final List<Using> items;
    final int[] left;
    final int[] right;
    final int commonKeyIndex;

    JoinLayout(List<Slot> a, List<Slot> b, List<Using> items, boolean favorRight) {
      this.items = items;
      boolean commonKey = !items.isEmpty() && a.get(items.get(0).left).key();
      left = addSide(a, b, true, !favorRight);
      right = addSide(b, a, false, favorRight);
      commonKeyIndex = commonKey ? items.get(0).output : -1;
    }

    private int[] origins(Plan a, Plan b) {
      // A merged key is one source for the next JOIN, not its two nullable operands.
      if (commonKeyIndex >= 0) return new int[] {commonKeyIndex};
      int[] x = a.sourceKeys();
      int[] y = b.sourceKeys();
      int[] result = new int[x.length + y.length];
      for (int i = 0; i < x.length; i++) result[i] = x[i] < 0 ? -1 : left[x[i]];
      for (int i = 0; i < y.length; i++) result[x.length + i] = y[i] < 0 ? -1 : right[y[i]];
      return result;
    }

    private int[] addSide(List<Slot> side, List<Slot> other, boolean isLeft, boolean favor) {
      int[] positions = new int[side.size()];
      Map<Integer, Using> merged = new HashMap<>();
      for (Using item : items) {
        merged.put(isLeft ? item.left : item.right, item);
      }
      for (int i = 0; i < side.size(); i++) {
        Slot s = side.get(i);
        Using item = merged.get(i);
        if (item != null && favor) {
          item.output = slots.size();
          Slot peer = other.get(isLeft ? item.right : item.left);
          DataType type = commonType(s.field.getType(), peer.field.getType());
          Field field = s.key() ? Field.KEY : withType(s.field, type);
          slots.add(new Slot(null, s.name, field, s.role, false, !s.key()));
        }
        positions[i] = slots.size();
        if (s.key()) {
          // Internal, positional only. Never manufacture a path that can shadow a real column.
          slots.add(new Slot(s.source, "key", Field.KEY, SOURCE_KEY, true, false));
        } else if (item != null) {
          slots.add(new Slot(s.source, s.name, s.field, s.role, true, s.explicit));
        } else {
          slots.add(s);
        }
      }
      return positions;
    }

    Object[] row(Object[] a, Object[] b) {
      Object[] row = new Object[slots.size()];
      if (items.isEmpty()) {
        if (a != null) {
          System.arraycopy(a, 0, row, 0, left.length);
        }
        if (b != null) {
          System.arraycopy(b, 0, row, left.length, right.length);
        }
        return row;
      }
      if (a != null) {
        for (int i = 0; i < left.length; i++) {
          row[left[i]] = a[i];
        }
      }
      if (b != null) {
        for (int i = 0; i < right.length; i++) {
          row[right[i]] = b[i];
        }
      }
      for (Using item : items) {
        Object value = row[left[item.left]];
        if (value == null) {
          value = row[right[item.right]];
        }
        row[item.output] = widen(value, slots.get(item.output).field.getType());
      }
      return row;
    }
  }

  static Plan combine(Plan left, Plan right, SqlParser.QueryClauseContext ctx) {
    boolean union = ctx.UNION() != null;
    boolean intersect = ctx.INTERSECT() != null;
    if (!union && !intersect && ctx.EXCEPT() == null) {
      throw error("Expected UNION, INTERSECT or EXCEPT.");
    }
    boolean all = ctx.ALL() != null;
    boolean mixed = hasKey(left.slots()) != hasKey(right.slots());
    int[] a = positions(left.slots(), mixed);
    int[] b = positions(right.slots(), mixed);
    if (a.length != b.length || a.length == 0) {
      throw error("Both set operands must have the same nonzero number of columns.");
    }
    if (!mixed) {
      for (int i = 0; i < a.length; i++) {
        if (left.slots().get(a[i]).key() != right.slots().get(b[i]).key()) {
          throw error("The set operands disagree on the row key at column " + (i + 1) + ".");
        }
      }
    }
    List<Slot> output = new ArrayList<>();
    for (int i = 0; i < a.length; i++) {
      Slot l = left.slots().get(a[i]);
      Slot r = right.slots().get(b[i]);
      DataType lt = l.field.getType();
      DataType rt = r.field.getType();
      if (mixed && lt != rt) {
        throw error("Explicit columns of the set operands must have identical types.");
      }
      if (mixed && l.key()) {
        output.add(
            new Slot(null, "key_value", new Field("key_value", DataType.LONG), VALUE, false, true));
      } else {
        DataType type = commonType(lt, rt);
        Field field = union ? withType(l.field, type) : l.field;
        output.add(new Slot(l.source, l.name, field, l.role, false, l.explicit));
      }
    }

    return new Plan() {
      @Override
      public List<Slot> slots() {
        return output;
      }

      @Override
      public Data run(Frame parent) {
        List<Object[]> lhs = left.run(parent).rows;
        List<Object[]> rhs = right.run(parent).rows;
        List<Object[]> rows = new ArrayList<>();
        Set<List<Object>> seen = all ? null : new HashSet<>();
        if (union) {
          append(lhs, a, rows, seen, null);
          append(rhs, b, rows, seen, null);
        } else {
          // IGinX INTERSECT/EXCEPT ALL test membership; they never consume right duplicates.
          Set<List<Object>> membership = new HashSet<>();
          for (Object[] row : rhs) {
            checkCancelled();
            membership.add(setKey(row, b));
          }
          append(lhs, a, rows, seen, membership);
        }
        return new Data(output, rows);
      }

      private void append(
          List<Object[]> input,
          int[] positions,
          List<Object[]> rows,
          Set<List<Object>> seen,
          Set<List<Object>> membership) {
        for (Object[] row : input) {
          checkCancelled();
          if (membership != null || seen != null) {
            List<Object> key = setKey(row, positions);
            if (membership != null && membership.contains(key) != intersect) {
              continue;
            }
            if (seen != null && !seen.add(key)) {
              continue;
            }
          }
          Object[] result = new Object[positions.length];
          for (int i = 0; i < positions.length; i++) {
            result[i] = widen(row[positions[i]], output.get(i).field.getType());
          }
          rows.add(result);
        }
      }
    };
  }

  private static boolean hasKey(List<Slot> slots) {
    return slots.stream().anyMatch(s -> !s.hidden && s.key());
  }

  private static int[] positions(List<Slot> slots, boolean explicitOnly) {
    List<Integer> indices = new ArrayList<>();
    for (int i = 0; i < slots.size(); i++) {
      Slot s = slots.get(i);
      if (s.hidden) {
        continue;
      }
      if (explicitOnly && !s.explicit) {
        if (s.key()) {
          throw error(
              "Select KEY explicitly or convert it to an ordinary column before combining keyed and unkeyed results.");
        }
        continue;
      }
      indices.add(i);
    }
    return indices.stream().mapToInt(Integer::intValue).toArray();
  }

  private static List<Object> setKey(Object[] row, int[] indices) {
    List<Object> tuple = new ArrayList<>(indices.length);
    for (int i : indices) {
      tuple.add(row[i] == null ? null : KeyExpressions.normalize(row[i]));
    }
    return tuple;
  }

  private static DataType commonType(DataType a, DataType b) {
    if (a == b) {
      return a;
    }
    if (!isNumericType(a) || !isNumericType(b)) {
      throw error("Incompatible column types: " + a + " and " + b);
    }
    boolean floating =
        a == DataType.FLOAT || a == DataType.DOUBLE || b == DataType.FLOAT || b == DataType.DOUBLE;
    return floating ? DataType.DOUBLE : DataType.LONG;
  }

  private static Field withType(Field field, DataType type) {
    return field.getType() == type
        ? field
        : new Field(field.getName(), field.getFullName(), type, field.getTags());
  }

  /** Widen only after matching; in particular, never hash large integral keys as doubles. */
  private static Object widen(Object value, DataType type) {
    if (value instanceof Number) {
      if (type == DataType.LONG) {
        return ((Number) value).longValue();
      }
      if (type == DataType.DOUBLE) {
        double widened = ((Number) value).doubleValue();
        // Casting 2^63 back to long saturates at MAX_VALUE, so a round-trip alone is unsafe.
        if (value instanceof Long && (widened >= 0x1p63 || (long) widened != (Long) value)) {
          throw error("Cannot represent LONG " + value + " exactly as DOUBLE");
        }
        return widened;
      }
    }
    return value;
  }
}
