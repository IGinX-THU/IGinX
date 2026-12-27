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
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream.ResolvedJoinCondition.Column;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.function.system.utils.ValueUtils;
import cn.edu.tsinghua.iginx.engine.shared.operator.JoinLogicalSchema;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** A single layout for matched pairs and both kinds of null-extended rows. */
final class JoinProjectionPlan {
  private static final int KEY = -2;
  private static final int ABSENT = -1;

  private static final class Slot {
    final int left;
    final int right;
    final Field field;

    Slot(int left, int right, Field field) {
      this.left = left;
      this.right = right;
      this.field = field;
    }

    Object read(Row a, Row b) {
      boolean useLeft = a != null && left != ABSENT;
      Row source = useLeft ? a : b;
      int index = useLeft ? left : right;
      if (source == null || index == ABSENT) {
        return null;
      }
      if (index == KEY) {
        return source.getKey();
      }
      if (source.getValue(index) != null && source.getType(index) != field.getType()) {
        return ValueUtils.transformToDouble(source.getAsValue(index)).getDoubleV();
      }
      return source.getValue(index);
    }
  }

  final Header header;
  private final List<Slot> slots = new ArrayList<>();
  private final ResolvedJoinCondition condition;

  JoinProjectionPlan(
      JoinInputSchema left,
      JoinInputSchema right,
      ResolvedJoinCondition condition,
      JoinLogicalSchema schema) {
    this.condition = condition;
    append(left, true, schema);
    append(right, false, schema);
    List<Field> fields = new ArrayList<>(slots.size());
    for (Slot slot : slots) {
      fields.add(slot.field);
    }
    header = new Header(condition.byKey ? Field.KEY : null, fields);
  }

  private void append(JoinInputSchema input, boolean left, JoinLogicalSchema schema) {
    String demotedKey =
        !condition.byKey && input.header.hasKey() ? input.prefix + Constants.KEY : null;
    if (demotedKey != null) {
      add(left, KEY, new Field(demotedKey, DataType.LONG));
    }
    Map<Integer, Column> merged = new HashMap<>();
    for (Column column : condition.merged) {
      merged.put(left ? column.left : column.right, column);
    }
    for (int index = 0; index < input.header.getFieldSize(); index++) {
      Field field = input.header.getField(index);
      Column column = merged.get(index);
      if (column == null) {
        add(left, index, field);
        continue;
      }
      if (left || column.left == ABSENT) {
        Field result =
            new Field(column.name, column.type, Collections.emptyMap(), field.getSortKey(), false);
        slots.add(new Slot(column.left, column.right, result));
      }
      // A qualified reference still needs the original type and the side's own NULL.
      // For USING `key`, t.key already denotes the demoted system key; don't shadow it.
      String name = field.getName();
      if (!name.equals(column.name)
          && !field.getFullName().equals(demotedKey)
          && (condition.filterPaths.contains(name)
              || schema != null && schema.needsOriginal(name))) {
        add(
            left,
            index,
            new Field(name, field.getType(), field.getTags(), field.getSortKey(), true));
      }
    }
  }

  private void add(boolean left, int index, Field field) {
    slots.add(new Slot(left ? index : ABSENT, left ? ABSENT : index, field));
  }

  Row project(Row a, Row b) throws PhysicalException {
    boolean pair = a != null && b != null;
    if (pair && !condition.matchesColumns(a, b)) {
      return null;
    }
    Object[] values = new Object[slots.size()];
    for (int i = 0; i < values.length; i++) {
      values[i] = slots.get(i).read(a, b);
    }
    Row row =
        condition.byKey
            ? new Row(header, (a == null ? b : a).getKey(), values)
            : new Row(header, values);
    if (pair && condition.filter != null && !FilterUtils.validate(condition.filter, row)) {
      return null;
    }
    return row;
  }
}
