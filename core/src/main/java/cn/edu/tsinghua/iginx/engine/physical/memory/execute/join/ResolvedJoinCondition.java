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
package cn.edu.tsinghua.iginx.engine.physical.memory.execute.join;

import cn.edu.tsinghua.iginx.engine.physical.exception.InvalidOperatorParameterException;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.RowUtils;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.function.system.utils.ValueUtils;
import cn.edu.tsinghua.iginx.engine.shared.operator.AbstractJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.InnerJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.OuterJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.NotFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.OrFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OuterJoinType;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** Binds the condition once. An index lookup is only a candidate selection, never a match. */
final class ResolvedJoinCondition {
  static final class Column {
    final String name;
    final int left;
    final int right;
    final DataType type;

    Column(String name, int left, int right, DataType type) {
      this.name = name;
      this.left = left;
      this.right = right;
      this.type = type;
    }
  }

  final boolean byKey;
  final boolean keepLeft;
  final boolean keepRight;
  final Filter filter;
  final List<Column> merged = new ArrayList<>();

  private final JoinInputSchema left;
  private final JoinInputSchema right;
  private final List<EquiKey> keys = new ArrayList<>();

  private static final class EquiKey {
    final int left;
    final int right;
    final boolean cast;

    EquiKey(int left, int right, boolean cast) {
      this.left = left;
      this.right = right;
      this.cast = cast;
    }
  }

  ResolvedJoinCondition(AbstractJoin join, JoinInputSchema left, JoinInputSchema right)
      throws PhysicalException {
    this.left = left;
    this.right = right;
    OuterJoinType outerType = null;
    List<String> using;
    boolean natural;
    if (join instanceof OuterJoin) {
      OuterJoin outer = (OuterJoin) join;
      outerType = outer.getOuterJoinType();
      byKey = outer.isJoinByKey();
      filter = outer.getFilter();
      using = outer.getJoinColumns();
      natural = outer.isNaturalJoin();
    } else if (join instanceof InnerJoin) {
      InnerJoin inner = (InnerJoin) join;
      byKey = inner.isJoinByKey();
      filter = inner.getFilter();
      using = inner.getJoinColumns();
      natural = inner.isNaturalJoin();
    } else {
      byKey = false;
      natural = false;
      using = Collections.emptyList();
      filter = null;
    }
    keepLeft = outerType == OuterJoinType.LEFT || outerType == OuterJoinType.FULL;
    keepRight = outerType == OuterJoinType.RIGHT || outerType == OuterJoinType.FULL;
    if (natural) {
      using = new ArrayList<>(left.columns.keySet());
      using.retainAll(right.columns.keySet());
      if (using.isEmpty() && !left.missing && !right.missing) {
        throw new InvalidOperatorParameterException("natural join has no matching columns");
      }
    }
    // Only two missing sources leave no schema against which to validate USING.
    if (!left.missing || !right.missing) {
      for (String name : using) {
        merge(name, left.resolve(name), right.resolve(name));
      }
    }
    // Correlated subqueries additionally join on shared, fully qualified paths.
    if (!join.getExtraJoinPrefix().isEmpty()) {
      for (String path :
          RowUtils.getSamePathWithSpecificPrefix(
              left.header, right.header, join.getExtraJoinPrefix())) {
        merge(path, left.header.indexOf(path), right.header.indexOf(path));
      }
    }
    // The optimizer may have moved a WHERE predicate into the physical join.
    // Only explicit ON dependencies are subject to strict missing-column validation.
    Iterable<String> filterPaths =
        join.getJoinLogicalSchema() == null
            ? FilterUtils.getAllPathsFromFilter(filter)
            : join.getJoinLogicalSchema().getOnPaths();
    for (String path : filterPaths) {
      if (!path.contains("*")
          && left.header.indexOf(path) < 0
          && right.header.indexOf(path) < 0
          && !left.missingPath(path)
          && !right.missingPath(path)) {
        throw new InvalidOperatorParameterException("JOIN input has no path: " + path);
      }
    }
    validateTypes(
        join.getJoinLogicalSchema() == null ? filter : join.getJoinLogicalSchema().getOriginalOn());
    // Merged columns already supply the index. Residual names refer to the output.
    if (!merged.isEmpty()) {
      return;
    }
    // Only equalities at the root or under AND can restrict the candidate set.
    for (Pair<String, String> pair : FilterUtils.getJoinColumnsFromFilter(filter)) {
      int a = left.header.indexOf(pair.k);
      int b = right.header.indexOf(pair.v);
      int reversedA = left.header.indexOf(pair.v);
      int reversedB = right.header.indexOf(pair.k);
      if (reversedA < 0 && reversedB < 0) {
        addKey(a, b);
      } else if (a < 0 && b < 0) {
        addKey(reversedA, reversedB);
      }
    }
  }

  private void merge(String name, int a, int b) throws InvalidOperatorParameterException {
    Field first = a < 0 ? null : left.header.getField(a);
    Field second = b < 0 ? null : right.header.getField(b);
    merged.add(new Column(name, a, b, commonType(first, second)));
    addKey(a, b);
  }

  private void addKey(int a, int b) {
    if (a < 0 || b < 0) {
      return;
    }
    DataType first = left.header.getField(a).getType();
    DataType second = right.header.getField(b).getType();
    // A pushed WHERE may compare unlike types. Leave those comparisons to
    // three-valued predicate evaluation instead of casting a hash key to DOUBLE.
    if (first == second || (ValueUtils.isNumericType(first) && ValueUtils.isNumericType(second))) {
      keys.add(new EquiKey(a, b, first != second));
    }
  }

  private Field field(String path) {
    Field field = left.header.getFieldByName(path);
    return field == null ? right.header.getFieldByName(path) : field;
  }

  private void validateTypes(Filter predicate) throws InvalidOperatorParameterException {
    if (predicate instanceof PathFilter) {
      PathFilter path = (PathFilter) predicate;
      Field a = field(path.getPathA());
      Field b = field(path.getPathB());
      if (a != null && b != null) {
        commonType(a, b);
      }
    } else if (predicate instanceof NotFilter) {
      validateTypes(((NotFilter) predicate).getChild());
    } else if (predicate instanceof AndFilter || predicate instanceof OrFilter) {
      for (Filter child :
          predicate instanceof AndFilter
              ? ((AndFilter) predicate).getChildren()
              : ((OrFilter) predicate).getChildren()) {
        validateTypes(child);
      }
    }
  }

  private static DataType commonType(Field a, Field b) throws InvalidOperatorParameterException {
    if (a == null) {
      return b.getType();
    }
    if (b == null || a.getType() == b.getType()) {
      return a.getType();
    }
    if (ValueUtils.isNumericType(a.getType()) && ValueUtils.isNumericType(b.getType())) {
      return DataType.DOUBLE;
    }
    throw new InvalidOperatorParameterException(
        "Incomparable JOIN columns: " + a.getFullName() + " and " + b.getFullName());
  }

  boolean hasIndex() {
    return !keys.isEmpty();
  }

  Integer hash(Row row, boolean isLeft) {
    // Hash all required equalities before constructing candidate rows. The full
    // predicate still decides matches, including in case of a hash collision.
    int hash = 0;
    for (int i = 0; i < keys.size(); i++) {
      EquiKey key = keys.get(i);
      int index = isLeft ? key.left : key.right;
      if (row.getValue(index) == null) {
        return null;
      }
      hash = 31 * hash + ValueUtils.getHash(row.getAsValue(index), key.cast);
    }
    return hash;
  }

  // Stream inputs are ascending by contract. Materialized inputs may also be descending.
  int direction(RowStream input, boolean isLeft) throws PhysicalException {
    if (!(input instanceof Table)) {
      return 1;
    }
    // Merge join only requires ordering on the first key.
    int index = isLeft ? keys.get(0).left : keys.get(0).right;
    int direction = 0;
    Row previous = null;
    for (Row row : ((Table) input).getRows()) {
      if (previous != null) {
        int cmp = Integer.signum(compare(row, index, previous, index));
        if (cmp != 0) {
          if (direction != 0 && cmp != direction) {
            throw new InvalidOperatorParameterException("Unsorted merge join input.");
          }
          direction = cmp;
        }
      }
      previous = row;
    }
    return direction;
  }

  int compare(Row a, Row b) throws PhysicalException {
    EquiKey first = keys.get(0);
    return compare(a, first.left, b, first.right);
  }

  private int compare(Row a, int i, Row b, int j) throws PhysicalException {
    if (a.getValue(i) == null || b.getValue(j) == null) {
      return Boolean.compare(a.getValue(i) == null, b.getValue(j) == null);
    }
    return ValueUtils.compare(a.getAsValue(i), b.getAsValue(j));
  }

  boolean matchesColumns(Row a, Row b) throws PhysicalException {
    for (Column column : merged) {
      if (column.left < 0
          || column.right < 0
          || a.getValue(column.left) == null
          || b.getValue(column.right) == null
          || ValueUtils.compare(a.getAsValue(column.left), b.getAsValue(column.right)) != 0) {
        return false;
      }
    }
    return true;
  }
}
