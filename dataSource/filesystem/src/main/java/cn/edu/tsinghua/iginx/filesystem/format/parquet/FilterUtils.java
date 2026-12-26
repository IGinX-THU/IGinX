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
package cn.edu.tsinghua.iginx.filesystem.format.parquet;

import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.OrFilter;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.Constants;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.Objects;
import shaded.iginx.org.apache.parquet.filter2.predicate.FilterApi;
import shaded.iginx.org.apache.parquet.filter2.predicate.FilterPredicate;
import shaded.iginx.org.apache.parquet.filter2.predicate.Operators;

class FilterUtils {
  private final Operators.LongColumn keyColumn;

  FilterUtils(String physicalKey) {
    keyColumn = physicalKey == null ? null : FilterApi.longColumn(physicalKey);
  }

  public static Pair<FilterPredicate, Boolean> toFilterPredicate(Filter filter) {
    return new FilterUtils(Constants.KEY_FIELD_NAME).convert(filter);
  }

  Pair<FilterPredicate, Boolean> convert(Filter filter) {
    switch (filter.getType()) {
      case Key:
        if (keyColumn == null) {
          throw new IllegalArgumentException("Cannot push a row-key predicate into a keyless file");
        }
        return convert((KeyFilter) filter);
      case And:
        return convert((AndFilter) filter);
      case Or:
        return convert((OrFilter) filter);
      default:
        return new Pair<>(null, true);
    }
  }

  private Pair<FilterPredicate, Boolean> convert(KeyFilter filter) {
    Pair<FilterPredicate, Boolean> result = new Pair<>(null, null);
    switch (filter.getOp()) {
      case GE:
      case GE_AND:
        result.k = FilterApi.gtEq(keyColumn, filter.getValue());
        break;
      case G:
      case G_AND:
        result.k = FilterApi.gt(keyColumn, filter.getValue());
        break;
      case LE:
      case LE_AND:
        result.k = FilterApi.ltEq(keyColumn, filter.getValue());
        break;
      case L:
      case L_AND:
        result.k = FilterApi.lt(keyColumn, filter.getValue());
        break;
      case E:
      case E_AND:
        result.k = FilterApi.eq(keyColumn, filter.getValue());
        break;
      case NE:
      case NE_AND:
        result.k = FilterApi.notEq(keyColumn, filter.getValue());
        break;
      default:
        result.v = true;
    }
    return result;
  }

  private Pair<FilterPredicate, Boolean> convert(AndFilter filter) {
    if (filter.getChildren().stream()
        .map(this::convert)
        .map(Pair::getV)
        .filter(Objects::nonNull)
        .anyMatch(v -> !v)) {
      return new Pair<>(null, false);
    }
    return filter.getChildren().stream()
        .map(this::convert)
        .map(Pair::getK)
        .filter(Objects::nonNull)
        .reduce(FilterApi::and)
        .map(filterPredicate -> new Pair<FilterPredicate, Boolean>(filterPredicate, null))
        .orElseGet(() -> new Pair<>(null, true));
  }

  private Pair<FilterPredicate, Boolean> convert(OrFilter filter) {
    if (filter.getChildren().stream()
        .map(this::convert)
        .map(Pair::getV)
        .filter(Objects::nonNull)
        .anyMatch(v -> v)) {
      return new Pair<>(null, true);
    }
    // children that are always false (v == false, no predicate) drop out of a disjunction
    return filter.getChildren().stream()
        .map(this::convert)
        .map(Pair::getK)
        .filter(Objects::nonNull)
        .reduce(FilterApi::or)
        .map(filterPredicate -> new Pair<FilterPredicate, Boolean>(filterPredicate, null))
        .orElseGet(() -> new Pair<>(null, false));
  }
}
