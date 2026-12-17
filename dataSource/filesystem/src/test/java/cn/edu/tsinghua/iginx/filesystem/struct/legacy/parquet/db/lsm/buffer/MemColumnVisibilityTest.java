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
package cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.lsm.buffer;

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.lsm.buffer.chunk.Chunk;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.lsm.buffer.chunk.IndexedChunkType;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.arrow.ArrowVectors;
import com.google.common.collect.ImmutableRangeSet;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import com.google.common.collect.TreeRangeSet;
import java.util.*;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.junit.Test;

public class MemColumnVisibilityTest {

  static Chunk.Snapshot rows(BufferAllocator allocator, long... keys) {
    BigIntVector key = ArrowVectors.key(allocator);
    BigIntVector value = new BigIntVector("value", allocator);
    for (int i = 0; i < keys.length; i++) {
      key.setSafe(i, keys[i]);
      value.setSafe(i, i);
    }
    key.setValueCount(keys.length);
    value.setValueCount(keys.length);
    return new Chunk.Snapshot(key, value);
  }

  private static List<Long> keys(MemColumn.Snapshot snapshot) {
    List<Long> result = new ArrayList<>();
    snapshot.forEach(entry -> result.add(entry.getKey()));
    return result;
  }

  @Test
  public void deletingScatteredKeysReleasesEmptyChunksWithoutChangingOlderSnapshots() {
    for (IndexedChunkType type : IndexedChunkType.values()) {
      try (BufferAllocator allocator = new RootAllocator();
          MemColumn column = new MemColumn(type.factory(), allocator, 4, 4);
          Chunk.Snapshot input = rows(allocator, 30, 10, 20, 20)) {
        column.store(input);
        RangeSet<Long> removed = TreeRangeSet.create();
        for (long key = 0; key <= 40; key++) {
          if (key != 20) {
            removed.add(Range.singleton(key));
          }
        }
        try (MemColumn.Snapshot all = column.snapshot(allocator)) {
          column.delete(removed);
          try (MemColumn.Snapshot middle = column.snapshot(allocator)) {
            assertEquals(ImmutableRangeSet.of(Range.singleton(20L)), middle.getRanges());
            column.delete(ImmutableRangeSet.of(Range.singleton(20L)));
            try (MemColumn.Snapshot empty = column.snapshot(allocator)) {
              assertTrue(keys(empty).isEmpty());
              assertTrue("no remaining keys should have no key span", empty.getRanges().isEmpty());
            }
            assertEquals(Collections.singletonList(20L), keys(middle));
          }
          assertEquals(Arrays.asList(10L, 20L, 30L), keys(all));
        }
      }
    }
  }

  @Test
  public void filteredSlicesAreIndependentAndPreserveLongBoundaries() {
    try (BufferAllocator allocator = new RootAllocator();
        MemColumn column = new MemColumn(IndexedChunkType.NONE.factory(), allocator, 8, 4);
        Chunk.Snapshot input = rows(allocator, Long.MAX_VALUE, 20, 10, Long.MIN_VALUE, 0)) {
      column.store(input);
      column.delete(ImmutableRangeSet.of(Range.open(0L, 20L)));
      try (MemColumn.Snapshot original = column.snapshot(allocator);
          MemColumn.Snapshot left = original.slice(ImmutableRangeSet.of(Range.atMost(0L)));
          MemColumn.Snapshot right =
              original.slice(ImmutableRangeSet.of(Range.greaterThan(0L)), allocator);
          MemColumn.Snapshot none =
              left.slice(ImmutableRangeSet.of(Range.open(Long.MIN_VALUE, 0L)))) {
        column.delete(ImmutableRangeSet.of(Range.all()));
        assertEquals(Arrays.asList(Long.MIN_VALUE, 0L, 20L, Long.MAX_VALUE), keys(original));
        assertEquals(Arrays.asList(Long.MIN_VALUE, 0L), keys(left));
        assertEquals(Arrays.asList(20L, Long.MAX_VALUE), keys(right));
        assertTrue(keys(none).isEmpty());
        assertTrue(none.getRanges().isEmpty());
      }
    }
  }

  @Test
  public void refreshingPartiallyFilledChunkAfterDeletionKeepsPriorChunksAndReinserts() {
    for (IndexedChunkType type : IndexedChunkType.values()) {
      try (BufferAllocator allocator = new RootAllocator();
          MemColumn column = new MemColumn(type.factory(), allocator, 4, 4);
          Chunk.Snapshot first = rows(allocator, 1, 2, 3, 4);
          Chunk.Snapshot tail = rows(allocator, 9, 10);
          Chunk.Snapshot latest = rows(allocator, 9)) {
        column.store(first);
        column.store(tail);
        try (MemColumn.Snapshot before = column.snapshot(allocator)) {
          column.delete(ImmutableRangeSet.of(Range.atLeast(9L)));
          column.store(latest);
          try (MemColumn.Snapshot after = column.snapshot(allocator)) {
            assertEquals(Arrays.asList(1L, 2L, 3L, 4L, 9L), keys(after));
            assertEquals(Arrays.asList(1L, 2L, 3L, 4L, 9L, 10L), keys(before));
          }
        }
      }
    }
  }
}
