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

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MAX_VAL;
import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MIN_VAL;

import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.NotFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.OrFilter;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;

/**
 * Exact DELETE predicate on the routable key domain. Both sets are sorted, disjoint half-open
 * intervals. Keys in neither set are UNKNOWN, including after negation. Unlike query pruning, no
 * residual predicate can be discarded here.
 */
public final class DeleteKeyRanges {

  private final List<KeyRange> matches;
  private final List<KeyRange> misses;

  private DeleteKeyRanges(List<KeyRange> matches, List<KeyRange> misses) {
    this.matches = matches;
    this.misses = misses;
  }

  public List<KeyRange> matches() {
    return Collections.unmodifiableList(matches);
  }

  public DeleteKeyRanges not() {
    return new DeleteKeyRanges(misses, matches);
  }

  public DeleteKeyRanges and(DeleteKeyRanges other) {
    return new DeleteKeyRanges(intersect(matches, other.matches), union(misses, other.misses));
  }

  public DeleteKeyRanges or(DeleteKeyRanges other) {
    return new DeleteKeyRanges(union(matches, other.matches), intersect(misses, other.misses));
  }

  public static DeleteKeyRanges membership(List<KeyRange> points, boolean hasNull) {
    List<KeyRange> hits = normalize(points);
    return new DeleteKeyRanges(hits, hasNull ? Collections.emptyList() : complement(hits));
  }

  public static DeleteKeyRanges compare(Op op, BigDecimal value) {
    if (value == null) {
      return new DeleteKeyRanges(Collections.emptyList(), Collections.emptyList());
    }
    // First integer >= value, and first integer > value. Extend before clipping, never MAX + 1L.
    long lower = clip(value.setScale(0, RoundingMode.CEILING));
    long upper = clip(value.setScale(0, RoundingMode.FLOOR).add(BigDecimal.ONE));
    switch (op) {
      case E:
      case E_AND:
        return interval(lower, upper);
      case NE:
      case NE_AND:
        return interval(lower, upper).not();
      case L:
      case L_AND:
        return interval(KEY_MIN_VAL, lower);
      case LE:
      case LE_AND:
        return interval(KEY_MIN_VAL, upper);
      case G:
      case G_AND:
        return interval(upper, KEY_MAX_VAL);
      case GE:
      case GE_AND:
        return interval(lower, KEY_MAX_VAL);
      default:
        throw new SQLParserException("Unsupported DELETE comparison: " + op);
    }
  }

  private static long clip(BigDecimal value) {
    return value
        .max(BigDecimal.valueOf(KEY_MIN_VAL))
        .min(BigDecimal.valueOf(KEY_MAX_VAL))
        .longValueExact();
  }

  private static DeleteKeyRanges interval(long start, long end) {
    List<KeyRange> hits =
        start < end ? Collections.singletonList(new KeyRange(start, end)) : Collections.emptyList();
    return new DeleteKeyRanges(hits, complement(hits));
  }

  /** Compatibility path for callers constructing filters directly. Never use a pruning estimate. */
  public static DeleteKeyRanges fromFilter(Filter filter) {
    if (filter instanceof KeyFilter) {
      KeyFilter key = (KeyFilter) filter;
      return compare(key.getOp(), BigDecimal.valueOf(key.getValue()));
    }
    if (filter instanceof NotFilter) {
      return fromFilter(((NotFilter) filter).getChild()).not();
    }
    if (filter instanceof AndFilter || filter instanceof OrFilter) {
      boolean and = filter instanceof AndFilter;
      List<Filter> children =
          and ? ((AndFilter) filter).getChildren() : ((OrFilter) filter).getChildren();
      if (!children.isEmpty()) {
        DeleteKeyRanges result = fromFilter(children.get(0));
        for (int i = 1; i < children.size(); i++) {
          DeleteKeyRanges next = fromFilter(children.get(i));
          result = and ? result.and(next) : result.or(next);
        }
        return result;
      }
    }
    throw new SQLParserException("delete clause can not use value or path filter.");
  }

  private static long successor(long key) {
    return key == KEY_MAX_VAL ? key : key + 1;
  }

  /** Convert arbitrary endpoint inclusivity to the routing convention before merging. */
  public static List<KeyRange> normalize(List<KeyRange> ranges) {
    return normalize(ranges, KEY_MIN_VAL);
  }

  /**
   * Only SQL DELETE predicates are restricted to nonnegative keys, not reads or explicit ranges.
   */
  public static List<KeyRange> normalizePredicate(List<KeyRange> ranges) {
    return normalize(ranges, 0);
  }

  private static List<KeyRange> normalize(List<KeyRange> ranges, long minKey) {
    if (ranges == null) {
      throw new IllegalArgumentException("Missing DELETE key ranges.");
    }
    List<KeyRange> sorted = new ArrayList<>(ranges.size());
    for (KeyRange range : ranges) {
      if (range == null || range.getBeginKey() > range.getEndKey()) {
        throw new IllegalArgumentException("Invalid DELETE range: " + range);
      }
      long start = range.getBeginKey();
      long end = range.getEndKey();
      start = Math.max(minKey, range.isIncludeBeginKey() ? start : successor(start));
      if (range.isIncludeEndKey()) {
        end = successor(end);
      }
      if (start < end) {
        sorted.add(new KeyRange(start, end));
      }
    }
    sorted.sort(Comparator.comparingLong(KeyRange::getBeginKey));
    List<KeyRange> result = new ArrayList<>();
    for (KeyRange range : sorted) {
      append(result, range);
    }
    return Collections.unmodifiableList(result);
  }

  private static void append(List<KeyRange> result, KeyRange next) {
    int last = result.size() - 1;
    if (last < 0 || result.get(last).getEndKey() < next.getBeginKey()) {
      result.add(next);
    } else if (result.get(last).getEndKey() < next.getEndKey()) {
      result.set(last, new KeyRange(result.get(last).getBeginKey(), next.getEndKey()));
    }
  }

  private static List<KeyRange> union(List<KeyRange> left, List<KeyRange> right) {
    List<KeyRange> result = new ArrayList<>();
    int i = 0, j = 0;
    while (i < left.size() || j < right.size()) {
      if (j == right.size()
          || (i < left.size() && left.get(i).getBeginKey() <= right.get(j).getBeginKey())) {
        append(result, left.get(i++));
      } else {
        append(result, right.get(j++));
      }
    }
    return result;
  }

  private static List<KeyRange> intersect(List<KeyRange> left, List<KeyRange> right) {
    List<KeyRange> result = new ArrayList<>();
    int i = 0, j = 0;
    while (i < left.size() && j < right.size()) {
      KeyRange a = left.get(i), b = right.get(j);
      long start = Math.max(a.getBeginKey(), b.getBeginKey());
      long end = Math.min(a.getEndKey(), b.getEndKey());
      if (start < end) {
        result.add(new KeyRange(start, end));
      }
      if (a.getEndKey() <= b.getEndKey()) {
        i++;
      } else {
        j++;
      }
    }
    return result;
  }

  private static List<KeyRange> complement(List<KeyRange> ranges) {
    List<KeyRange> result = new ArrayList<>();
    long start = KEY_MIN_VAL;
    for (KeyRange range : ranges) {
      if (start < range.getBeginKey()) {
        result.add(new KeyRange(start, range.getBeginKey()));
      }
      start = range.getEndKey();
    }
    if (start < KEY_MAX_VAL) {
      result.add(new KeyRange(start, KEY_MAX_VAL));
    }
    return result;
  }

  /** Intersect a normalized DELETE set with one half-open fragment. */
  public static List<KeyRange> overlap(KeyInterval interval, List<KeyRange> ranges) {
    KeyRange fragment = new KeyRange(interval.getStartKey(), interval.getEndKey());
    return intersect(ranges, Collections.singletonList(fragment));
  }
}
