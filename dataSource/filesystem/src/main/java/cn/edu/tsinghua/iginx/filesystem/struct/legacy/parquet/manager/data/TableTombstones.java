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
package cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.manager.data;

import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.util.AreaSet;
import com.google.common.collect.BoundType;
import com.google.common.collect.DiscreteDomain;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import com.google.common.collect.TreeRangeSet;
import java.util.*;
import javax.annotation.Nullable;

/**
 * Keeps the tombstone of an immutable on-disk table small: only areas that may hide data of the
 * table are recorded.
 *
 * <ul>
 *   <li>Only fields of the table's schema are recorded, and key ranges are cut to the table's key
 *       span (smallest to largest key). Ranges are merged where they are adjacent as integers.
 *   <li>When the keys of the table are at hand (tables up to a row limit), only keys the table
 *       holds are recorded, as runs from one existing key to another; runs of deleted keys that are
 *       adjacent among the table's keys are merged (gaps between existing keys hold no data). The
 *       keys are read lazily: when they are cached anyway, or when the tombstone would grow beyond
 *       a fraction of the row count and has doubled since it was last restricted to the keys. The
 *       whole tombstone is then restricted to the keys again, so a tombstone stays in the order of
 *       the row count.
 *   <li>A delete drops the table once {@link #hidesAll} finds that its tombstone hides every row:
 *       always for whole-field deletes and deletes covering the key span; for scattered deletes
 *       only when the keys are at hand or the deleted ranges join up across the span, so a small
 *       table below the key-read threshold may keep a tombstone that hides all of it.
 *   <li>Tables above the row limit only get the span restriction; their tombstones grow with the
 *       number of deleted ranges inside the span.
 * </ul>
 *
 * Since a table never changes after it is written, areas outside its data have no effect, so
 * dropping them never changes what a query sees.
 */
final class TableTombstones {

  /** Keys are worth reading once a tombstone would hold more ranges than rows / this. */
  static final int KEYS_FRACTION = 8;

  /** Keys are not read for tombstones of up to this many ranges. */
  static final int KEYS_MIN_RANGES = 64;

  private TableTombstones() {}

  /** What the tombstone of a table may refer to. */
  static final class Shape {
    final Set<String> fields;
    final Range<Long> span;
    final long rowCount;
    @Nullable final long[] keys;

    /**
     * @param fields the fields of the table
     * @param span a range enclosing every key of the table; {@link Range#all()} if unknown
     * @param rowCount the number of rows of the table
     * @param keys all keys of the table, sorted ascending without duplicates; null if not read
     */
    Shape(Set<String> fields, Range<Long> span, long rowCount, @Nullable long[] keys) {
      this.fields = Objects.requireNonNull(fields);
      if (keys != null) {
        this.span =
            keys.length == 0
                ? Range.closedOpen(0L, 0L)
                : Range.closed(keys[0], keys[keys.length - 1]);
      } else {
        this.span = Objects.requireNonNull(span);
      }
      this.rowCount = rowCount;
      this.keys = keys;
    }

    Shape withKeys(long[] keys) {
      return new Shape(fields, span, rowCount, keys);
    }

    Shape withoutKeys() {
      return keys == null ? this : new Shape(fields, span, rowCount, null);
    }
  }

  /** The number of ranges of a tombstone. */
  static long rangeCount(AreaSet<Long, String> areas) {
    long ranges = areas.getKeys().asRanges().size();
    for (RangeSet<Long> rangeSet : areas.getSegments().values()) {
      ranges += rangeSet.asRanges().size();
    }
    return ranges;
  }

  /** Whether a deletion hides keys (not only whole fields) of a table with these fields. */
  static boolean deletesKeys(AreaSet<Long, String> deleted, Set<String> fields) {
    if (fields.isEmpty() || fields.stream().allMatch(deleted.getFields()::contains)) {
      return false;
    }
    if (!deleted.getKeys().isEmpty()) {
      return true;
    }
    for (Map.Entry<String, RangeSet<Long>> entry : deleted.getSegments().entrySet()) {
      if (fields.contains(entry.getKey()) && !entry.getValue().isEmpty()) {
        return true;
      }
    }
    return false;
  }

  /** An upper bound of the number of ranges a deletion adds to the tombstone of a table. */
  static long newRanges(AreaSet<Long, String> deleted, Set<String> fields, Range<Long> span) {
    if (span.isEmpty()) {
      return 0;
    }
    long ranges = deleted.getKeys().subRangeSet(span).asRanges().size();
    for (Map.Entry<String, RangeSet<Long>> entry : deleted.getSegments().entrySet()) {
      if (fields.contains(entry.getKey())) {
        ranges += entry.getValue().subRangeSet(span).asRanges().size();
      }
    }
    return ranges;
  }

  /**
   * Whether the keys of a table should be read for a deletion.
   *
   * @param ranges the current number of ranges of the tombstone
   * @param keyNormalizedRanges its number of ranges when it was last restricted to the keys of the
   *     table, {@link TombstoneStorage#UNKNOWN} if unknown
   * @param newRanges an upper bound of the ranges the deletion adds
   */
  static boolean wantsKeys(long rowCount, long ranges, long keyNormalizedRanges, long newRanges) {
    long threshold = Math.max(KEYS_MIN_RANGES, rowCount / KEYS_FRACTION);
    if (keyNormalizedRanges >= 0) {
      threshold = Math.max(threshold, 2 * keyNormalizedRanges);
    }
    return ranges + newRanges > threshold;
  }

  /**
   * Apply a deletion to the tombstone of a table.
   *
   * @return true if the tombstone now hides every row of the table
   */
  static boolean delete(
      TombstoneStorage.Mutation mutation, AreaSet<Long, String> deleted, Shape shape) {
    if (!mutation.isNormalized()) {
      // first change since loading: drop what earlier versions recorded for other fields
      AreaSet<Long, String> pruned = normalize(mutation.areas(), shape.withoutKeys());
      if (pruned.equals(mutation.areas())) {
        mutation.markNormalized();
      } else {
        mutation.replace(pruned);
        mutation.setKeyNormalizedRanges(TombstoneStorage.UNKNOWN);
      }
    }
    if (shape.keys != null
        && (mutation.keyNormalizedRanges() == TombstoneStorage.UNKNOWN
            || rangeCount(mutation.areas()) > 2 * mutation.keyNormalizedRanges())) {
      AreaSet<Long, String> normalized = normalize(mutation.areas(), shape);
      if (!normalized.equals(mutation.areas())) {
        mutation.replace(normalized);
      }
      mutation.setKeyNormalizedRanges(rangeCount(normalized));
    }
    mutation.add(restrict(deleted, mutation.areas(), shape));
    return hidesAll(mutation.areas(), shape);
  }

  /**
   * The tombstone restricted to the fields, span and (if known) keys of the table. Without keys,
   * ranges inside the span are kept as they are, so a tombstone that needs no restriction is
   * returned equal.
   */
  static AreaSet<Long, String> normalize(AreaSet<Long, String> areas, Shape shape) {
    AreaSet<Long, String> result = new AreaSet<>();
    result.add(normalize(areas.getKeys(), shape));
    Set<String> columns = new HashSet<>(areas.getFields());
    columns.retainAll(shape.fields);
    result.add(columns);
    for (Map.Entry<String, RangeSet<Long>> entry : areas.getSegments().entrySet()) {
      String field = entry.getKey();
      if (shape.fields.contains(field) && !columns.contains(field)) {
        result.add(Collections.singleton(field), normalize(entry.getValue(), shape));
      }
    }
    return result;
  }

  private static RangeSet<Long> normalize(RangeSet<Long> ranges, Shape shape) {
    TreeRangeSet<Long> result = TreeRangeSet.create();
    if (ranges.isEmpty() || shape.span.isEmpty()) {
      return result;
    }
    if (shape.keys == null) {
      // as they are: canonical forms would differ from closed runs written with keys, and the
      // result is compared with the tombstone to tell whether it needs to be rewritten
      result.addAll(ranges.subRangeSet(shape.span));
      return result;
    }
    long[] keys = shape.keys;
    int runStart = -1;
    for (int i = 0; i < keys.length; i++) {
      if (ranges.contains(keys[i])) {
        if (runStart < 0) {
          runStart = i;
        }
      } else if (runStart >= 0) {
        result.add(Range.closed(keys[runStart], keys[i - 1]));
        runStart = -1;
      }
    }
    if (runStart >= 0) {
      result.add(Range.closed(keys[runStart], keys[keys.length - 1]));
    }
    return result;
  }

  /**
   * The part of a deletion that the tombstone of a table has to record, given its current
   * tombstone. Ranges are widened to touch existing ranges they are adjacent to among the table's
   * keys, so that adding the result merges them.
   */
  static AreaSet<Long, String> restrict(
      AreaSet<Long, String> deleted, AreaSet<Long, String> current, Shape shape) {
    AreaSet<Long, String> result = new AreaSet<>();
    result.add(restrict(deleted.getKeys(), current.getKeys(), shape));

    Set<String> columns = new HashSet<>(deleted.getFields());
    columns.retainAll(shape.fields);
    columns.removeAll(current.getFields());
    result.add(columns);

    for (Map.Entry<String, RangeSet<Long>> entry : deleted.getSegments().entrySet()) {
      String field = entry.getKey();
      if (!shape.fields.contains(field)
          || columns.contains(field)
          || current.getFields().contains(field)) {
        continue;
      }
      RangeSet<Long> ranges = restrict(entry.getValue(), current.getSegments().get(field), shape);
      result.add(Collections.singleton(field), ranges);
    }
    return result;
  }

  private static RangeSet<Long> restrict(
      RangeSet<Long> deleted, @Nullable RangeSet<Long> existing, Shape shape) {
    TreeRangeSet<Long> result = TreeRangeSet.create();
    if (deleted.isEmpty() || shape.span.isEmpty()) {
      return result;
    }
    RangeSet<Long> inSpan = deleted.subRangeSet(shape.span);
    if (shape.keys == null) {
      for (Range<Long> range : inSpan.asRanges()) {
        Range<Long> canonical = range.canonical(DiscreteDomain.longs());
        if (!canonical.isEmpty() && (existing == null || !existing.encloses(canonical))) {
          result.add(canonical);
        }
      }
      return result;
    }

    long[] keys = shape.keys;
    for (Range<Long> range : inSpan.asRanges()) {
      int from = firstIndexIn(keys, range);
      int to = lastIndexIn(keys, range);
      if (from > to) {
        continue; // no row of the table in this range
      }
      if (existing != null && existing.encloses(Range.closed(keys[from], keys[to]))) {
        continue;
      }
      if (from > 0 && (contains(existing, keys[from - 1]) || result.contains(keys[from - 1]))) {
        from--;
      }
      if (to < keys.length - 1 && contains(existing, keys[to + 1])) {
        to++;
      }
      result.add(Range.closed(keys[from], keys[to]));
    }
    return result;
  }

  /** Whether the tombstone hides every value of every field of the table. */
  static boolean hidesAll(AreaSet<Long, String> areas, Shape shape) {
    if (shape.fields.isEmpty()) {
      return false;
    }
    List<String> fields = new ArrayList<>();
    for (String field : shape.fields) {
      if (!areas.getFields().contains(field)) {
        fields.add(field);
      }
    }
    if (fields.isEmpty()) {
      return true; // every field deleted as a whole
    }
    if (shape.span.isEmpty() || !shape.span.hasLowerBound() || !shape.span.hasUpperBound()) {
      return false;
    }
    Range<Long> span = shape.span;
    long first =
        span.lowerBoundType() == BoundType.CLOSED ? span.lowerEndpoint() : span.lowerEndpoint() + 1;
    long last =
        span.upperBoundType() == BoundType.CLOSED ? span.upperEndpoint() : span.upperEndpoint() - 1;
    RangeSet<Long> rows = areas.getKeys();
    // cheap check first: the smallest and the largest key of the table are real rows
    for (String field : fields) {
      RangeSet<Long> segment = areas.getSegments().get(field);
      if (!hides(rows, segment, first) || !hides(rows, segment, last)) {
        return false;
      }
    }
    if (rows.encloses(shape.span)) {
      return true;
    }
    for (String field : fields) {
      RangeSet<Long> segment = areas.getSegments().get(field);
      if (segment == null || !segment.encloses(shape.span)) {
        if (!hidesAll(rows, segment == null ? TreeRangeSet.create() : segment, shape)) {
          return false;
        }
      }
    }
    return true;
  }

  private static boolean hidesAll(RangeSet<Long> rows, RangeSet<Long> segment, Shape shape) {
    if (shape.keys != null) {
      for (long key : shape.keys) {
        if (!hides(rows, segment, key)) {
          return false;
        }
      }
      return true;
    }
    TreeRangeSet<Long> union = TreeRangeSet.create();
    for (Range<Long> range : rows.subRangeSet(shape.span).asRanges()) {
      addCanonical(union, range);
    }
    for (Range<Long> range : segment.subRangeSet(shape.span).asRanges()) {
      addCanonical(union, range);
    }
    return union.encloses(shape.span.canonical(DiscreteDomain.longs()));
  }

  private static boolean hides(RangeSet<Long> rows, @Nullable RangeSet<Long> segment, long key) {
    return rows.contains(key) || (segment != null && segment.contains(key));
  }

  private static void addCanonical(RangeSet<Long> rangeSet, Range<Long> range) {
    Range<Long> canonical = range.canonical(DiscreteDomain.longs());
    if (!canonical.isEmpty()) {
      rangeSet.add(canonical);
    }
  }

  private static boolean contains(@Nullable RangeSet<Long> rangeSet, long key) {
    return rangeSet != null && rangeSet.contains(key);
  }

  /** Index of the first key inside the range, or keys.length if there is none. */
  private static int firstIndexIn(long[] keys, Range<Long> range) {
    if (!range.hasLowerBound()) {
      return 0;
    }
    long bound = range.lowerEndpoint();
    int index = Arrays.binarySearch(keys, bound);
    if (index >= 0) {
      return range.lowerBoundType() == BoundType.CLOSED ? index : index + 1;
    }
    return -index - 1;
  }

  /** Index of the last key inside the range, or -1 if there is none. */
  private static int lastIndexIn(long[] keys, Range<Long> range) {
    if (!range.hasUpperBound()) {
      return keys.length - 1;
    }
    long bound = range.upperEndpoint();
    int index = Arrays.binarySearch(keys, bound);
    if (index >= 0) {
      return range.upperBoundType() == BoundType.CLOSED ? index : index - 1;
    }
    return -index - 2;
  }
}
