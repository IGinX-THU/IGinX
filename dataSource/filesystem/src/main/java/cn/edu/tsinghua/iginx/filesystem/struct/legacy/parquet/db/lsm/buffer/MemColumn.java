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

import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.lsm.buffer.chunk.Chunk;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.lsm.buffer.chunk.IndexedChunk;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.iterator.DedupIterator;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.iterator.StableMergeIterator;
import com.google.common.collect.*;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.annotation.WillCloseWhenClosed;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.util.Preconditions;

@ThreadSafe
public class MemColumn implements AutoCloseable {

  private final int maxChunkValueCount;
  private final int minChunkValueCount;
  private final List<ChunkSnapshotHolder> compactedChunkSnapshots = new ArrayList<>();
  private final ChunkHolder active;

  public MemColumn(
      IndexedChunk.Factory factory,
      BufferAllocator allocator,
      int maxChunkValueCount,
      int minChunkValueCount) {
    Preconditions.checkNotNull(allocator);
    Preconditions.checkNotNull(factory);
    Preconditions.checkArgument(maxChunkValueCount > 0);
    Preconditions.checkArgument(minChunkValueCount > 0);

    this.active = new ChunkHolder(factory, allocator);
    this.maxChunkValueCount = maxChunkValueCount;
    this.minChunkValueCount = minChunkValueCount;
  }

  // TODO: make use of ValueFilter
  public synchronized Snapshot snapshot(RangeSet<Long> ranges, BufferAllocator allocator) {
    active.refresh(compactedChunkSnapshots);
    return createSnapshot(ranges, compactedChunkSnapshots, allocator);
  }

  public synchronized Snapshot snapshot(BufferAllocator allocator) {
    return snapshot(ImmutableRangeSet.of(Range.all()), allocator);
  }

  private static Snapshot createSnapshot(
      RangeSet<Long> ranges,
      List<ChunkSnapshotHolder> snapshotHolders,
      @Nullable BufferAllocator allocator) {
    List<ChunkSnapshotHolder> snapshots = new ArrayList<>();
    RangeSet<Long> excluded = ranges.complement();
    for (ChunkSnapshotHolder snapshot : snapshotHolders) {
      if (!ranges.intersects(snapshot.getKeyRange())) {
        continue;
      }
      ChunkSnapshotHolder filtered = snapshot.slice(allocator);
      if (!excluded.isEmpty()) {
        filtered.delete(excluded);
      }
      if (filtered.isEmpty()) {
        filtered.close();
      } else {
        snapshots.add(filtered);
      }
    }
    return new Snapshot(snapshots);
  }

  public synchronized void store(Chunk.Snapshot snapshot) {
    int length = snapshot.getValueCount();
    if (length < minChunkValueCount) {
      copyStore(snapshot, 0, length);
    } else {
      splitStore(snapshot, 0, length);
    }
  }

  public synchronized void splitStore(Chunk.Snapshot snapshot, int offset, int length) {
    int activeValueCount = active.getValueCount();
    int padding = minChunkValueCount - active.getValueCount();
    if (activeValueCount > 0) {
      if (padding > 0) {
        if (padding >= length) {
          active.store(snapshot, offset, length);
          return;
        }
        active.store(snapshot, offset, padding);
        offset += padding;
        length -= padding;
      }
      compact();
    }

    if (length >= minChunkValueCount) {
      compactedChunkSnapshots.add(active.sorted(snapshot, offset, length));
    } else {
      active.store(snapshot, offset, length);
    }
  }

  public synchronized void copyStore(Chunk.Snapshot snapshot, int offset, int length) {
    for (int written = offset; written != length; ) {
      int free = maxChunkValueCount - active.getValueCount();
      if (free == 0) {
        compact();
      }
      int toWrite = Math.min(free, length - written);
      active.store(snapshot, written, toWrite);
      written += toWrite;
    }
  }

  public synchronized void delete(RangeSet<Long> ranges) {
    active.delete(ranges);
    compactedChunkSnapshots.removeIf(
        snapshot -> {
          snapshot.delete(ranges);
          if (!snapshot.isEmpty()) {
            return false;
          }
          active.forget(snapshot);
          snapshot.close();
          return true;
        });
  }

  @Override
  public synchronized void close() {
    compactedChunkSnapshots.forEach(ChunkSnapshotHolder::close);
    compactedChunkSnapshots.clear();
    active.close();
  }

  public synchronized void compact() {
    active.refresh(compactedChunkSnapshots);
    active.reset();
  }

  public static class Snapshot implements AutoCloseable, Iterable<Map.Entry<Long, Object>> {

    private final List<ChunkSnapshotHolder> snapshots;

    Snapshot(@WillCloseWhenClosed List<ChunkSnapshotHolder> snapshots) {
      this.snapshots = Preconditions.checkNotNull(snapshots);
    }

    public Snapshot slice(RangeSet<Long> ranges, BufferAllocator allocator) {
      return createSnapshot(ranges, snapshots, allocator);
    }

    public Snapshot slice(RangeSet<Long> ranges) {
      return createSnapshot(ranges, snapshots, null);
    }

    @Override
    public void close() {
      snapshots.forEach(ChunkSnapshotHolder::close);
      snapshots.clear();
    }

    @Override
    @Nonnull
    public Iterator<Map.Entry<Long, Object>> iterator() {
      Iterator<Map.Entry<Long, Object>> mergedIterator =
          new StableMergeIterator<>(getIterators(), Map.Entry.comparingByKey());
      return new DedupIterator<>(mergedIterator, Map.Entry::getKey);
    }

    private List<Iterator<Map.Entry<Long, Object>>> getIterators() {
      // TODO: 对 Iterator 进行 concat 减少 StableMergeIterator 内 queue 中的项数
      //       目前使用贪心算法，可能不是最优解
      List<RangeMap<Long, Integer>> rangeGroups = new ArrayList<>();
      RangeMap<Long, Integer> currentRanges = TreeRangeMap.create();
      for (int i = 0; i < snapshots.size(); i++) {
        ChunkSnapshotHolder snapshot = snapshots.get(i);
        Range<Long> keyRange = snapshot.getKeyRange();
        if (currentRanges.subRangeMap(keyRange).asMapOfRanges().isEmpty()) {
          currentRanges.put(keyRange, i);
        } else {
          rangeGroups.add(currentRanges);
          currentRanges = TreeRangeMap.create();
          currentRanges.put(keyRange, i);
        }
      }
      rangeGroups.add(currentRanges);
      List<Iterator<Map.Entry<Long, Object>>> iterators = new ArrayList<>();
      for (RangeMap<Long, Integer> rangeMap : rangeGroups) {
        List<Iterator<Map.Entry<Long, Object>>> groupIterators = new ArrayList<>();
        for (int i : rangeMap.asMapOfRanges().values()) {
          groupIterators.add(snapshots.get(i).iterator());
        }
        iterators.add(Iterators.concat(groupIterators.iterator()));
      }
      return iterators;
    }

    public RangeSet<Long> getRanges() {
      RangeSet<Long> range = TreeRangeSet.create();
      snapshots.forEach(snapshot -> range.add(snapshot.getKeyRange()));
      return range;
    }
  }

  private static class ChunkSnapshotHolder
      implements AutoCloseable, Iterable<Map.Entry<Long, Object>> {

    private final Chunk.Snapshot snapshot;
    // Null means every row is visible. Slices share this bitmap. Never mutate a published
    // bitmap: a reader can still be scanning the old snapshot while the column is updated.
    private BitSet visible;

    public ChunkSnapshotHolder(@WillCloseWhenClosed Chunk.Snapshot snapshot) {
      this(snapshot, null);
    }

    private ChunkSnapshotHolder(
        @WillCloseWhenClosed Chunk.Snapshot snapshot, @Nullable BitSet visible) {
      Preconditions.checkArgument(snapshot.getValueCount() > 0);
      this.snapshot = snapshot;
      this.visible = visible;
    }

    public boolean isEmpty() {
      return visible != null && visible.isEmpty();
    }

    public void delete(RangeSet<Long> ranges) {
      // Snapshot keys are sorted and unique. Intersect with their span so both endpoints
      // are finite, even for open-ended filters. Gaps between scattered keys cost no space.
      Range<Long> span = getKeyRange();
      if (!ranges.intersects(span)) {
        return;
      }
      BitSet updated = null;
      for (Range<Long> range : ranges.subRangeSet(span).asRanges()) {
        int from = bound(range.lowerEndpoint(), range.lowerBoundType() == BoundType.OPEN);
        int to = bound(range.upperEndpoint(), range.upperBoundType() == BoundType.CLOSED);
        if (from >= to) {
          continue;
        }
        if (updated == null) {
          if (visible == null) {
            updated = new BitSet(snapshot.getValueCount());
            updated.set(0, snapshot.getValueCount());
          } else {
            updated = (BitSet) visible.clone();
          }
        }
        updated.clear(from, to);
      }
      if (updated != null) {
        visible = updated;
      }
    }

    private int bound(long key, boolean afterEqual) {
      int low = 0;
      int high = snapshot.getValueCount();
      while (low < high) {
        int mid = (low + high) >>> 1;
        long value = snapshot.getKey(mid);
        if (value < key || (afterEqual && value == key)) {
          low = mid + 1;
        } else {
          high = mid;
        }
      }
      return low;
    }

    public Range<Long> getKeyRange() {
      int first = visible == null ? 0 : visible.nextSetBit(0);
      int last = (visible == null ? snapshot.getValueCount() : visible.length()) - 1;
      return Range.closed(snapshot.getKey(first), snapshot.getKey(last));
    }

    @Override
    public void close() {
      snapshot.close();
    }

    public ChunkSnapshotHolder slice(@Nullable BufferAllocator allocator) {
      return new ChunkSnapshotHolder(
          allocator == null ? snapshot.slice() : snapshot.slice(allocator), visible);
    }

    @Override
    @Nonnull
    public Iterator<Map.Entry<Long, Object>> iterator() {
      if (visible == null) {
        return snapshot.iterator();
      }
      BitSet rows = visible;
      return new AbstractIterator<Map.Entry<Long, Object>>() {
        private int next;

        @Override
        protected Map.Entry<Long, Object> computeNext() {
          int index = rows.nextSetBit(next);
          if (index < 0) {
            return endOfData();
          }
          next = index + 1;
          return snapshot.get(index);
        }
      };
    }
  }

  private static class ChunkHolder implements AutoCloseable {
    private final IndexedChunk.Factory factory;
    private final BufferAllocator allocator;
    private IndexedChunk activeChunk = null;
    private boolean isDirty = false;
    private ChunkSnapshotHolder cached;

    ChunkHolder(IndexedChunk.Factory factory, BufferAllocator allocator) {
      this.factory = factory;
      this.allocator = allocator;
    }

    public int getValueCount() {
      return activeChunk == null ? 0 : activeChunk.getValueCount();
    }

    public ChunkSnapshotHolder sorted(Chunk.Snapshot snapshot, int offset, int length) {
      Chunk.Snapshot sorted = factory.sorted(snapshot.slice(offset, length, allocator), allocator);
      return new ChunkSnapshotHolder(sorted);
    }

    public void store(Chunk.Snapshot data) {
      if (data.getValueCount() == 0) {
        return;
      }
      if (activeChunk == null) {
        activeChunk = factory.wrap(data, allocator);
      }
      activeChunk.store(data);
      isDirty = true;
    }

    public void store(Chunk.Snapshot snapshot, int offset, int length) {
      try (Chunk.Snapshot slice = snapshot.slice(offset, length, allocator)) {
        store(slice);
      }
    }

    public void delete(RangeSet<Long> ranges) {
      if (activeChunk != null) {
        activeChunk.delete(ranges);
      }
    }

    // The last snapshot may be the cached copy of the writable chunk. If it disappears,
    // refresh must not remove its predecessor or discard writes made since the snapshot.
    void forget(ChunkSnapshotHolder snapshot) {
      if (cached == snapshot) {
        cached = null;
        if (!isDirty) {
          reset();
        }
      }
    }

    public void refresh(List<ChunkSnapshotHolder> compactedChunkSnapshots) {
      if (!isDirty) {
        return;
      }
      isDirty = false;

      if (cached != null) {
        int offset = compactedChunkSnapshots.size() - 1;
        compactedChunkSnapshots.remove(offset).close();
      }

      Chunk.Snapshot snapshot = activeChunk.snapshot(allocator);
      if (snapshot.getValueCount() > 0) {
        cached = new ChunkSnapshotHolder(snapshot);
        compactedChunkSnapshots.add(cached);
      } else {
        snapshot.close();
        reset();
      }
    }

    public void reset() {
      if (activeChunk != null) {
        activeChunk.close();
        activeChunk = null;
      }
      isDirty = false;
      cached = null;
    }

    public void close() {
      reset();
    }
  }
}
