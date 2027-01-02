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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.OrFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import shaded.iginx.org.apache.parquet.filter2.predicate.FilterApi;
import shaded.iginx.org.apache.parquet.filter2.predicate.FilterPredicate;
import shaded.iginx.org.apache.parquet.filter2.predicate.Operators;

/** Pushing IGinX key filters down to parquet record filters. */
public class FilterUtilsTest {

  private static final Operators.LongColumn KEY = FilterApi.longColumn(Constants.KEY);

  @Test
  public void orOfKeyFiltersIsADisjunction() {
    Filter filter = new OrFilter(Arrays.asList(new KeyFilter(Op.E, 1), new KeyFilter(Op.E, 2)));
    Pair<FilterPredicate, Boolean> predicate = FilterUtils.toFilterPredicate(filter);
    assertEquals(FilterApi.or(FilterApi.eq(KEY, 1L), FilterApi.eq(KEY, 2L)), predicate.k);
  }

  @Test
  public void orOfKeyRangesIsADisjunctionOfConjunctions() {
    // what FilterRangeUtils.filterOf builds for the key set {1, 2}
    Filter filter =
        new OrFilter(
            Arrays.asList(
                new AndFilter(Arrays.asList(new KeyFilter(Op.GE, 1), new KeyFilter(Op.LE, 1))),
                new AndFilter(Arrays.asList(new KeyFilter(Op.GE, 2), new KeyFilter(Op.LE, 2)))));
    Pair<FilterPredicate, Boolean> predicate = FilterUtils.toFilterPredicate(filter);
    assertEquals(
        FilterApi.or(
            FilterApi.and(FilterApi.gtEq(KEY, 1L), FilterApi.ltEq(KEY, 1L)),
            FilterApi.and(FilterApi.gtEq(KEY, 2L), FilterApi.ltEq(KEY, 2L))),
        predicate.k);
  }

  @Test
  public void orWithAChildThatCannotBePushedReadsEverything() {
    Filter filter =
        new OrFilter(
            Arrays.asList(new KeyFilter(Op.E, 1), new ValueFilter("a", Op.E, new Value(1L))));
    Pair<FilterPredicate, Boolean> predicate = FilterUtils.toFilterPredicate(filter);
    assertNull(predicate.k);
    assertTrue(predicate.v);
  }
}
