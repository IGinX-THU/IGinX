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
package cn.edu.tsinghua.iginx.engine.logical.utils;

import static java.util.Collections.singleton;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.FilterType;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.NotFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.OrFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

/** An OR of N ranges must not turn into 2^N conditions. */
public class SplitFilterTest {

  /** (key >= 0 && key < 5) || (key >= 10 && key < 15) || ... */
  private static Filter keyRanges(int n) {
    List<Filter> ranges = new ArrayList<>();
    for (int i = 0; i < n; i++)
      ranges.add(and(new KeyFilter(Op.GE, i * 10L), new KeyFilter(Op.L, i * 10L + 5)));
    return new OrFilter(ranges);
  }

  private static Filter valueRanges(int n) {
    List<Filter> ranges = new ArrayList<>();
    for (int i = 0; i < n; i++) ranges.add(and(v("a", Op.GE, i * 10L), v("a", Op.L, i * 10L + 5)));
    return new OrFilter(ranges);
  }

  /** (key >= 0 && key < 5 && a == 0 && b == 0) || ... */
  private static Filter mixedRanges(int n) {
    List<Filter> ranges = new ArrayList<>();
    for (int i = 0; i < n; i++)
      ranges.add(
          and(
              new KeyFilter(Op.GE, i * 10L),
              new KeyFilter(Op.L, i * 10L + 5),
              v("a", Op.E, i),
              v("b", Op.E, i)));
    return new OrFilter(ranges);
  }

  private static Filter and(Filter... children) {
    return new AndFilter(new ArrayList<>(Arrays.asList(children)));
  }

  private static Filter v(String path, Op op, long value) {
    return new ValueFilter(path, op, new Value(value));
  }

  private static long conditions(Filter filter) {
    if (filter.getType() == FilterType.And)
      return ((AndFilter) filter)
          .getChildren().stream().mapToLong(SplitFilterTest::conditions).sum();
    if (filter.getType() == FilterType.Or)
      return ((OrFilter) filter)
          .getChildren().stream().mapToLong(SplitFilterTest::conditions).sum();
    return 1;
  }

  private static long splitConditions(Filter filter) {
    return LogicalFilterUtils.splitFilter(filter).stream()
        .mapToLong(SplitFilterTest::conditions)
        .sum();
  }

  @Test
  public void keyRangesStayAsTheyAre() {
    for (int n : new int[] {2, 4, 8, 12})
      assertEquals(2L * n, splitConditions(keyRanges(n)), n + " key ranges");
  }

  @Test
  public void rangesOfOneColumnStayAsTheyAre() {
    for (int n : new int[] {2, 4, 8, 12})
      assertEquals(2L * n, splitConditions(valueRanges(n)), n + " ranges of one column");
  }

  @Test
  public void mixedConditionsAreBounded() {
    for (int n : new int[] {2, 4, 6, 8}) {
      int parts = LogicalFilterUtils.splitFilter(mixedRanges(n)).size();
      assertTrue(parts <= 1000, n + " mixed ranges become " + parts + " conditions");
    }
  }

  /** Splitting lets a condition on some of the columns be pushed down alone. */
  @Test
  public void smallConditionsOnSeveralColumnsAreStillSplit() {
    Filter filter =
        new OrFilter(
            new ArrayList<>(
                Arrays.asList(
                    and(v("a", Op.E, 1), v("b", Op.E, 1)), and(v("a", Op.E, 2), v("b", Op.E, 2)))));
    List<Filter> parts = LogicalFilterUtils.splitFilter(filter);
    assertEquals(4, parts.size());
    assertTrue(
        parts.stream()
            .anyMatch(part -> LogicalFilterUtils.getPathsFromFilter(part).equals(singleton("a"))));
  }

  @Test
  public void nestedOrIsSplit() {
    Filter nested = new OrFilter(new ArrayList<>(Arrays.asList(v("a", Op.E, 1), v("b", Op.E, 2))));
    Filter filter = new OrFilter(new ArrayList<>(Arrays.asList(nested, v("c", Op.E, 3))));
    assertEquals(3, splitConditions(filter));
  }

  /**
   * The parts together accept the same rows as the filter, and the filter itself is not changed.
   */
  @Test
  public void partsAreEquivalentToTheFilter() {
    Random random = new Random(1);
    int accepted = 0;
    int split = 0;
    for (int i = 0; i < 2_000; i++) {
      Filter filter = random(random, 3);
      String before = filter.toString();
      List<Filter> parts = LogicalFilterUtils.splitFilter(filter);
      assertEquals(before, filter.toString());
      if (parts.size() > 1) split++;
      for (long row = 0; row < 27; row++) {
        long[] values = {row % 3, row / 3 % 3, row / 9};
        boolean expected = accepts(filter, values);
        if (expected) accepted++;
        assertEquals(
            expected, parts.stream().allMatch(part -> accepts(part, values)), filter.toString());
      }
    }
    assertTrue(accepted > 5_000 && accepted < 50_000, accepted + " accepted rows");
    assertTrue(split > 500, split + " split filters");
  }

  private static Filter random(Random random, int depth) {
    int kind = depth == 0 ? 0 : random.nextInt(8);
    if (kind < 2) {
      Op op = new Op[] {Op.GE, Op.L, Op.E, Op.NE}[random.nextInt(4)];
      int column = random.nextInt(3);
      long value = random.nextInt(3);
      return column == 0 ? new KeyFilter(op, value) : v(column == 1 ? "a" : "b", op, value);
    }
    if (kind == 2) return new NotFilter(random(random, depth - 1));
    List<Filter> children = new ArrayList<>();
    for (int i = random.nextInt(3); i >= 0; i--) children.add(random(random, depth - 1));
    return kind < 5 ? new AndFilter(children) : new OrFilter(children);
  }

  /** The values are those of the key, a and b. */
  private static boolean accepts(Filter filter, long[] values) {
    switch (filter.getType()) {
      case And:
        return ((AndFilter) filter).getChildren().stream().allMatch(f -> accepts(f, values));
      case Or:
        return ((OrFilter) filter).getChildren().stream().anyMatch(f -> accepts(f, values));
      case Not:
        return !accepts(((NotFilter) filter).getChild(), values);
      case Key:
        return compare(((KeyFilter) filter).getOp(), values[0], ((KeyFilter) filter).getValue());
      default:
        ValueFilter value = (ValueFilter) filter;
        return compare(
            value.getOp(),
            values[value.getPath().equals("a") ? 1 : 2],
            value.getValue().getLongV());
    }
  }

  private static boolean compare(Op op, long left, long right) {
    switch (op) {
      case GE:
        return left >= right;
      case L:
        return left < right;
      case G:
        return left > right;
      case LE:
        return left <= right;
      case E:
        return left == right;
      case NE:
        return left != right;
      default:
        throw new IllegalArgumentException(op.toString());
    }
  }
}
