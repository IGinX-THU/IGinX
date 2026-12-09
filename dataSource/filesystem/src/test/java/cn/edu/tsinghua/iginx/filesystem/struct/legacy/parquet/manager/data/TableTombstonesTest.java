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

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.util.AreaSet;
import com.google.common.collect.ImmutableRangeSet;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import com.google.common.collect.TreeRangeSet;
import java.util.*;
import org.junit.Test;

public class TableTombstonesTest {

  private static final long[] KEYS = {10, 20, 30, 40, 50};

  private static RangeSet<Long> points(long... keys) {
    TreeRangeSet<Long> result = TreeRangeSet.create();
    for (long key : keys) {
      result.add(Range.closed(key, key));
    }
    return result;
  }

  private static AreaSet<Long, String> segment(String field, RangeSet<Long> ranges) {
    AreaSet<Long, String> areas = new AreaSet<>();
    areas.add(Collections.singleton(field), ranges);
    return areas;
  }

  private static TableTombstones.Shape shapeWithKeys(String... fields) {
    return new TableTombstones.Shape(
        new HashSet<>(Arrays.asList(fields)), Range.all(), KEYS.length, KEYS.clone());
  }

  private static TableTombstones.Shape shapeWithoutKeys(String... fields) {
    return new TableTombstones.Shape(
        new HashSet<>(Arrays.asList(fields)), Range.closed(10L, 50L), KEYS.length, null);
  }

  @Test
  public void recordsOnlyFieldsOfTheTable() {
    AreaSet<Long, String> deleted = new AreaSet<>();
    deleted.add(new HashSet<>(Arrays.asList("x", "y")), points(20));
    deleted.add(Collections.singleton("z"));

    AreaSet<Long, String> delta =
        TableTombstones.restrict(deleted, new AreaSet<>(), shapeWithKeys("x"));

    assertEquals(segment("x", ImmutableRangeSet.of(Range.closed(20L, 20L))), delta);
  }

  @Test
  public void dropsKeysTheTableDoesNotHold() {
    AreaSet<Long, String> deleted = segment("x", points(5, 25, 35, 60));
    AreaSet<Long, String> delta =
        TableTombstones.restrict(deleted, new AreaSet<>(), shapeWithKeys("x"));
    assertTrue(delta.isEmpty());
  }

  @Test
  public void mergesRunsOfAdjacentExistingKeys() {
    AreaSet<Long, String> tombstone = new AreaSet<>();
    TableTombstones.Shape shape = shapeWithKeys("x");

    tombstone.addAll(TableTombstones.restrict(segment("x", points(20, 30)), tombstone, shape));
    assertEquals(segment("x", ImmutableRangeSet.of(Range.closed(20L, 30L))), tombstone);
    assertFalse(TableTombstones.hidesAll(tombstone, shape));

    tombstone.addAll(TableTombstones.restrict(segment("x", points(50)), tombstone, shape));
    tombstone.addAll(TableTombstones.restrict(segment("x", points(40)), tombstone, shape));
    assertEquals(segment("x", ImmutableRangeSet.of(Range.closed(20L, 50L))), tombstone);
    assertFalse(TableTombstones.hidesAll(tombstone, shape));

    // already hidden: nothing to record
    assertTrue(TableTombstones.restrict(segment("x", points(30)), tombstone, shape).isEmpty());

    tombstone.addAll(TableTombstones.restrict(segment("x", points(10)), tombstone, shape));
    assertEquals(segment("x", ImmutableRangeSet.of(Range.closed(10L, 50L))), tombstone);
    assertTrue(TableTombstones.hidesAll(tombstone, shape));
  }

  @Test
  public void hidesAllCombinesRowsAndFieldDeletions() {
    TableTombstones.Shape shape = shapeWithKeys("x", "y");
    AreaSet<Long, String> tombstone = new AreaSet<>();
    tombstone.add(points(10, 30, 50));
    tombstone.add(Collections.singleton("x"), points(20, 40));
    assertFalse(TableTombstones.hidesAll(tombstone, shape));
    tombstone.add(Collections.singleton("y"));
    assertTrue(TableTombstones.hidesAll(tombstone, shape));
  }

  @Test
  public void mergesAdjacentIntegersWithoutKeys() {
    TableTombstones.Shape shape = shapeWithoutKeys("x");
    AreaSet<Long, String> deleted = segment("x", points(9, 10, 11, 12, 60));
    AreaSet<Long, String> delta = TableTombstones.restrict(deleted, new AreaSet<>(), shape);
    assertEquals(segment("x", ImmutableRangeSet.of(Range.closedOpen(10L, 13L))), delta);

    AreaSet<Long, String> tombstone = new AreaSet<>();
    tombstone.addAll(delta);
    tombstone.addAll(
        TableTombstones.restrict(
            segment("x", ImmutableRangeSet.of(Range.closed(13L, 50L))), tombstone, shape));
    assertEquals(segment("x", ImmutableRangeSet.of(Range.closedOpen(10L, 51L))), tombstone);
    assertTrue(TableTombstones.hidesAll(tombstone, shape));
  }

  @Test
  public void hidesAllWithoutKeysUsesTheSpan() {
    TableTombstones.Shape shape = shapeWithoutKeys("x");
    AreaSet<Long, String> tombstone = new AreaSet<>();
    tombstone.add(ImmutableRangeSet.of(Range.closed(10L, 29L)));
    tombstone.add(Collections.singleton("x"), ImmutableRangeSet.of(Range.closed(30L, 50L)));
    assertTrue(TableTombstones.hidesAll(tombstone, shape));

    TableTombstones.Shape unknown =
        new TableTombstones.Shape(Collections.singleton("x"), Range.all(), 5, null);
    assertFalse(TableTombstones.hidesAll(tombstone, unknown));
  }

  @Test
  public void normalizesLegacyTombstones() {
    // what earlier versions stored: every field of the statement, every key of the statement
    AreaSet<Long, String> legacy = new AreaSet<>();
    legacy.add(new HashSet<>(Arrays.asList("x", "y")), points(1, 10, 15, 20, 40, 99));
    legacy.add(Collections.singleton("gone"));

    AreaSet<Long, String> normalized = TableTombstones.normalize(legacy, shapeWithKeys("x"));
    TreeRangeSet<Long> expected = TreeRangeSet.create();
    expected.add(Range.closed(10L, 20L));
    expected.add(Range.closed(40L, 40L));
    assertEquals(segment("x", expected), normalized);

    // normalizing again changes nothing
    assertEquals(normalized, TableTombstones.normalize(normalized, shapeWithKeys("x")));
  }

  @Test
  public void openAndUnboundedRanges() {
    TableTombstones.Shape shape = shapeWithKeys("x");
    AreaSet<Long, String> deleted =
        segment("x", ImmutableRangeSet.of(Range.open(10L, 40L))); // 20, 30
    AreaSet<Long, String> tombstone = new AreaSet<>();
    tombstone.addAll(TableTombstones.restrict(deleted, tombstone, shape));
    assertEquals(segment("x", ImmutableRangeSet.of(Range.closed(20L, 30L))), tombstone);

    tombstone.addAll(
        TableTombstones.restrict(
            segment("x", ImmutableRangeSet.of(Range.atLeast(35L))), tombstone, shape));
    assertEquals(segment("x", ImmutableRangeSet.of(Range.closed(20L, 50L))), tombstone);

    tombstone.addAll(
        TableTombstones.restrict(
            segment("x", ImmutableRangeSet.of(Range.lessThan(20L))), tombstone, shape));
    assertTrue(TableTombstones.hidesAll(tombstone, shape));
  }

  @Test
  public void hidesAllChecksWholeFieldDeletesFirst() {
    // whole-field deletes hide a table even when its key span is unknown
    TableTombstones.Shape unknown =
        new TableTombstones.Shape(new HashSet<>(Arrays.asList("x", "y")), Range.all(), 5, null);
    AreaSet<Long, String> tombstone = new AreaSet<>();
    tombstone.add(new HashSet<>(Arrays.asList("x", "y")));
    assertTrue(TableTombstones.hidesAll(tombstone, unknown));
    tombstone = new AreaSet<>();
    tombstone.add(Collections.singleton("x"));
    assertFalse(TableTombstones.hidesAll(tombstone, unknown));
  }

  @Test
  public void hidesAllWithoutKeysNeedsBothEndsOfTheSpan() {
    TableTombstones.Shape shape = shapeWithoutKeys("x");
    AreaSet<Long, String> tombstone = segment("x", ImmutableRangeSet.of(Range.closed(11L, 50L)));
    assertFalse(TableTombstones.hidesAll(tombstone, shape));
    tombstone = segment("x", ImmutableRangeSet.of(Range.closed(10L, 49L)));
    assertFalse(TableTombstones.hidesAll(tombstone, shape));
    // both ends hidden, a gap in between
    tombstone = segment("x", ImmutableRangeSet.of(Range.closed(10L, 20L)));
    tombstone.add(Collections.singleton("x"), ImmutableRangeSet.of(Range.closed(22L, 50L)));
    assertFalse(TableTombstones.hidesAll(tombstone, shape));
    tombstone.add(Collections.singleton("x"), ImmutableRangeSet.of(Range.closed(21L, 21L)));
    assertTrue(TableTombstones.hidesAll(tombstone, shape));
  }

  @Test
  public void extremeKeys() {
    long[] keys = {Long.MIN_VALUE, 0, Long.MAX_VALUE};
    TableTombstones.Shape shape =
        new TableTombstones.Shape(Collections.singleton("x"), Range.all(), 3, keys);
    TableTombstones.Shape spanOnly =
        new TableTombstones.Shape(
            Collections.singleton("x"), Range.closed(Long.MIN_VALUE, Long.MAX_VALUE), 3, null);
    for (TableTombstones.Shape s : Arrays.asList(shape, spanOnly)) {
      AreaSet<Long, String> tombstone = new AreaSet<>();
      tombstone.addAll(
          TableTombstones.restrict(
              segment("x", points(Long.MIN_VALUE, Long.MAX_VALUE)), tombstone, s));
      assertFalse(TableTombstones.hidesAll(tombstone, s));
      tombstone.addAll(
          TableTombstones.restrict(
              segment("x", ImmutableRangeSet.of(Range.closed(-5L, 5L))), tombstone, s));
      assertEquals(s == shape, TableTombstones.hidesAll(tombstone, s));
      tombstone.addAll(
          TableTombstones.restrict(
              segment("x", ImmutableRangeSet.of(Range.<Long>all())), tombstone, s));
      assertTrue(TableTombstones.hidesAll(tombstone, s));
    }
  }

  @Test
  public void keysAreWantedOnlyForLargeTombstones() {
    Set<String> fields = new HashSet<>(Arrays.asList("x", "y"));
    AreaSet<Long, String> columns = new AreaSet<>();
    columns.add(fields);
    assertFalse(TableTombstones.deletesKeys(columns, fields));
    AreaSet<Long, String> otherField = segment("z", points(1));
    assertFalse(TableTombstones.deletesKeys(otherField, fields));
    assertTrue(TableTombstones.deletesKeys(segment("x", points(1)), fields));
    AreaSet<Long, String> rows = new AreaSet<>();
    rows.add(points(1));
    assertTrue(TableTombstones.deletesKeys(rows, fields));

    AreaSet<Long, String> deleted = segment("x", points(1, 2, 3, 100));
    deleted.add(Collections.singleton("z"), points(4));
    assertEquals(3, TableTombstones.newRanges(deleted, fields, Range.closed(0L, 10L)));

    // small tombstones never need keys
    assertFalse(TableTombstones.wantsKeys(1_000_000, 10, TombstoneStorage.UNKNOWN, 10));
    // beyond 1/8 of the rows they do
    assertFalse(TableTombstones.wantsKeys(8_000, 900, TombstoneStorage.UNKNOWN, 100));
    assertTrue(TableTombstones.wantsKeys(8_000, 900, TombstoneStorage.UNKNOWN, 101));
    // after a restriction to the keys, only once the tombstone has doubled
    assertFalse(TableTombstones.wantsKeys(8_000, 1500, 1000, 400));
    assertTrue(TableTombstones.wantsKeys(8_000, 1500, 1000, 501));
  }
}
