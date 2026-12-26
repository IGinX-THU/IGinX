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
package cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest.Manifest.*;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest.ManifestStore;
import com.github.benmanes.caffeine.cache.*;
import com.google.common.collect.*;
import java.io.*;
import java.nio.file.Files;
import java.util.*;
import java.util.function.Predicate;
import java.util.zip.CRC32;
import java.util.zip.CheckedInputStream;

/**
 * Immutable per-segment deltas. Reconstruct every referenced delta on a cache miss. A damaged
 * record cannot be interpreted as an empty deletion.
 */
public final class Tombstones {
  private final ManifestStore store;
  private final SegmentIO io;
  private final Cache<String, Map<Integer, RangeSet<Long>>> cache =
      Caffeine.newBuilder()
          .maximumWeight(16L << 20)
          .weigher(
              (String key, Map<Integer, RangeSet<Long>> value) ->
                  128 + value.values().stream().mapToInt(r -> 64 + 64 * r.asRanges().size()).sum())
          .build();
  private final Cache<String, long[]> keyCache =
      Caffeine.newBuilder()
          .maximumWeight(16L << 20)
          .weigher((String key, long[] data) -> 128 + 8 * data.length)
          .build();

  public Tombstones(ManifestStore store, SegmentIO io) {
    this.store = store;
    this.io = io;
  }

  public void clearCache() {
    cache.invalidateAll();
    keyCache.invalidateAll();
  }

  private static void add(Map<Integer, RangeSet<Long>> map, int index, long first, long last) {
    map.computeIfAbsent(index, key -> TreeRangeSet.create())
        .add(Range.closed(first, last).canonical(DiscreteDomain.longs()));
  }

  private Map<Integer, RangeSet<Long>> load(Segment segment) throws IOException {
    if (segment.tombstones.isEmpty()) return Collections.emptyMap();
    String version = segment.tombstones.get(segment.tombstones.size() - 1).name;
    Map<Integer, RangeSet<Long>> cached = cache.getIfPresent(version);
    if (cached != null) return cached;
    Map<Integer, RangeSet<Long>> result = new HashMap<>();
    for (FileRef ref : segment.tombstones) {
      CRC32 crc = new CRC32();
      try (DataInputStream in =
          new DataInputStream(
              new CheckedInputStream(
                  new BufferedInputStream(Files.newInputStream(store.path(ref))), crc))) {
        if (in.readInt() != 1 || (ref.size - 4) % 20 != 0)
          throw new IOException("Invalid tombstone " + ref.name);
        for (long n = 4; n < ref.size; n += 20) {
          int index = in.readInt();
          long first = in.readLong(), last = in.readLong();
          if (index < 0
              || index >= segment.columns.size()
              || first < segment.first
              || last > segment.last
              || first > last) throw new IOException("Invalid tombstone range in " + ref.name);
          add(result, index, first, last);
        }
        if (in.read() != -1 || crc.getValue() != ref.checksum)
          throw new IOException("Invalid tombstone checksum " + ref.name);
      }
    }
    cache.put(version, result);
    return result;
  }

  private static void write(OutputStream stream, Map<Integer, RangeSet<Long>> changes)
      throws IOException {
    try (DataOutputStream out = new DataOutputStream(new BufferedOutputStream(stream))) {
      out.writeInt(1);
      for (Map.Entry<Integer, RangeSet<Long>> entry : changes.entrySet()) {
        for (Range<Long> range : entry.getValue().asRanges()) {
          out.writeInt(entry.getKey());
          out.writeLong(range.lowerEndpoint());
          out.writeLong(range.hasUpperBound() ? range.upperEndpoint() - 1 : Long.MAX_VALUE);
        }
      }
    }
  }

  public RowStream apply(
      Segment segment,
      List<Field> fields,
      cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter keys,
      boolean fits)
      throws IOException {
    Map<Integer, RangeSet<Long>> hidden = load(segment);
    if (hidden.isEmpty()) return io.read(segment, fields, keys, fits);
    List<RangeSet<Long>> masks = new ArrayList<>();
    Map<Field, Integer> positions = new HashMap<>();
    for (int i = 0; i < segment.columns.size(); i++)
      positions.put(segment.columns.get(i).field(), i);
    for (Field f : fields) masks.add(hidden.get(positions.get(f)));
    RowStream input = io.read(segment, fields, keys, fits);
    return new RowStream() {
      @Override
      public Header getHeader() throws PhysicalException {
        return input.getHeader();
      }

      @Override
      public boolean hasNext() throws PhysicalException {
        return input.hasNext();
      }

      @Override
      public Row next() throws PhysicalException {
        Row row = input.next();
        for (int i = 0; i < masks.size(); i++)
          if (masks.get(i) != null && masks.get(i).contains(row.getKey()))
            row.getValues()[i] = null;
        return row;
      }

      @Override
      public void close() throws PhysicalException {
        input.close();
      }
    };
  }

  private static void mark(
      int id,
      long key,
      RangeSet<Long> ranges,
      Map<Integer, RangeSet<Long>> hidden,
      Map<Integer, RangeSet<Long>> delta,
      Segment result) {
    if (!ranges.contains(key) || (hidden.containsKey(id) && hidden.get(id).contains(key))) return;
    // A gap in this immutable segment cannot acquire a new cell. Store the requested
    // interval once, clipped to this segment, but count only actual, newly hidden cells.
    RangeSet<Long> changes = delta.computeIfAbsent(id, ignored -> TreeRangeSet.create());
    if (!changes.contains(key)) {
      changes.add(
          ranges
              .rangeContaining(key)
              .intersection(Range.closed(result.first, result.last))
              .canonical(DiscreteDomain.longs()));
    }
    result.columns.get(id).count--;
  }

  public Segment delete(Segment old, long version, Predicate<Field> matches, RangeSet<Long> ranges)
      throws IOException {
    if (!ranges.intersects(Range.closed(old.first, old.last))) return old;
    List<Integer> ids = new ArrayList<>();
    List<Field> fields = new ArrayList<>();
    for (int i = 0; i < old.columns.size(); i++) {
      Column c = old.columns.get(i);
      if (c.count > 0 && matches.test(c.field())) {
        ids.add(i);
        fields.add(c.field());
      }
    }
    if (ids.isEmpty()) return old;
    if (fields.size() == old.liveFields().size()
        && ranges.encloses(Range.closed(old.first, old.last))) return null;
    Map<Integer, RangeSet<Long>> delta = new HashMap<>();
    Segment result = old.forDelete();
    // Small segments retain compact per-column positions across repeated deletes.
    // Build all missing projections together with one sequential pass.
    Map<Integer, RangeSet<Long>> hidden = load(old);
    if (hidden.isEmpty()
        && ids.size() > 1
        && ranges.asRanges().size() == 1
        && ids.stream().allMatch(id -> old.columns.get(id).count == old.rows)) {
      // All affected columns have the same non-null positions. Read at most one projection.
      Range<Long> hit =
          ranges
              .span()
              .intersection(Range.closed(old.first, old.last))
              .canonical(DiscreteDomain.longs());
      long removed = denseCount(old, fields.get(0), hit);
      if (removed == 0) return old;
      for (int id : ids) {
        result.columns.get(id).count -= removed;
        delta.put(id, ImmutableRangeSet.of(hit));
      }
    } else {
      markSparse(old, ranges, ids, fields, hidden, delta, result);
    }
    if (delta.isEmpty()) return old;
    if (result.liveFields().isEmpty()) return null;
    return append(old, result, version, hidden, delta);
  }

  private long denseCount(Segment old, Field field, Range<Long> hit) throws IOException {
    if (hit.isEmpty()) return 0;
    if (old.last - old.first == old.rows - 1) {
      long end = hit.hasUpperBound() ? hit.upperEndpoint() - 1 : Long.MAX_VALUE;
      return end - hit.lowerEndpoint() + 1;
    }
    long removed = 0;
    try (RowStream rows = io.read(old, Collections.singletonList(field), null, false)) {
      while (rows.hasNext()) {
        if (Thread.currentThread().isInterrupted())
          throw new InterruptedIOException("Delete interrupted");
        if (hit.contains(rows.next().getKey())) removed++;
      }
    } catch (PhysicalException e) {
      throw new IOException(e);
    }
    return removed;
  }

  private void markSparse(
      Segment old,
      RangeSet<Long> ranges,
      List<Integer> ids,
      List<Field> fields,
      Map<Integer, RangeSet<Long>> hidden,
      Map<Integer, RangeSet<Long>> delta,
      Segment result)
      throws IOException {
    boolean cacheKeys =
        old.rows <= Math.max(4096, (16L << 20) / 8 / Long.BYTES)
            && old.rows * ids.size() <= (16L << 20) / Long.BYTES;
    Map<Integer, long[]> positions = new HashMap<>();
    List<Field> missing = new ArrayList<>();
    List<Integer> missingIds = new ArrayList<>();
    for (int j = 0; j < ids.size(); j++) {
      int id = ids.get(j);
      long[] keys = cacheKeys ? keyCache.getIfPresent(old.data.name + ":" + id) : null;
      if (keys == null) {
        missing.add(fields.get(j));
        missingIds.add(id);
        if (cacheKeys) positions.put(id, new long[(int) old.rows]);
      } else {
        // Cached positions are sorted. A narrow delete must not walk the whole column.
        for (Range<Long> r : ranges.subRangeSet(Range.closed(old.first, old.last)).asRanges()) {
          int start = Arrays.binarySearch(keys, r.lowerEndpoint());
          if (start < 0) start = -start - 1;
          else if (r.lowerBoundType() == com.google.common.collect.BoundType.OPEN) start++;
          for (int at = start; at < keys.length && r.contains(keys[at]); at++)
            mark(id, keys[at], ranges, hidden, delta, result);
        }
      }
    }
    if (!missing.isEmpty()) {
      int[] counts = new int[missing.size()];
      try (RowStream rows = io.read(old, missing, null, false)) {
        while (rows.hasNext()) {
          if (Thread.currentThread().isInterrupted())
            throw new InterruptedIOException("Delete interrupted");
          Row row = rows.next();
          for (int j = 0; j < missing.size(); j++)
            if (row.getValues()[j] != null) {
              int id = missingIds.get(j);
              if (cacheKeys) positions.get(id)[counts[j]++] = row.getKey();
              mark(id, row.getKey(), ranges, hidden, delta, result);
            }
        }
      } catch (PhysicalException e) {
        throw new IOException(e);
      }
      if (cacheKeys)
        for (int j = 0; j < missingIds.size(); j++) {
          int id = missingIds.get(j);
          keyCache.put(old.data.name + ":" + id, Arrays.copyOf(positions.get(id), counts[j]));
        }
    }
  }

  private Segment append(
      Segment old,
      Segment result,
      long version,
      Map<Integer, RangeSet<Long>> hidden,
      Map<Integer, RangeSet<Long>> delta)
      throws IOException {
    long appended = old.tombstones.stream().skip(1).mapToLong(f -> f.size).sum();
    long bytes = 4 + 20L * delta.values().stream().mapToInt(v -> v.asRanges().size()).sum();
    Map<Integer, RangeSet<Long>> combined = new HashMap<>(hidden);
    delta.forEach(
        (id, changes) -> {
          RangeSet<Long> prior = hidden.get(id);
          RangeSet<Long> merged =
              prior == null ? TreeRangeSet.create() : TreeRangeSet.create(prior);
          merged.addAll(changes);
          combined.put(id, merged);
        });
    boolean snapshot = !old.tombstones.isEmpty() && appended + bytes > old.tombstones.get(0).size;
    if (snapshot) result.tombstones.clear();
    FileRef ref =
        store.stage(version, "tombstone", stream -> write(stream, snapshot ? combined : delta));
    result.tombstones.add(ref);
    cache.put(ref.name, combined);
    return result;
  }
}
