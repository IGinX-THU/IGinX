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
package cn.edu.tsinghua.iginx.filesystem.struct.lsm.db;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.storage.utils.TagKVUtils;
import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.filesystem.common.*;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.FileLsmConfig;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.buffer.MemTable;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.*;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest.*;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest.Manifest.Segment;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataBoundary;
import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import java.io.*;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Predicate;
import org.slf4j.LoggerFactory;

/**
 * Writers serialize per unit. Readers hold an immutable (manifest, memtable) pair and pin the files
 * independently of the writer during disk I/O.
 */
public final class OneTierDB implements Closeable {
  private static final int COMPACT_AT = 16;
  private static final int BACKLOG = 64;
  private static final int FAN_IN = 8;
  private static final long MERGE_BYTES = 128L << 20;
  private static final long SMALL_SEGMENT_BYTES = 16L << 10;
  // At most one outstanding merge per writer and two running merges across all units.
  private static final ExecutorService MERGES =
      Executors.newFixedThreadPool(
          2,
          r -> {
            Thread thread = new Thread(r, "FileLsm compaction");
            thread.setDaemon(true);
            return thread;
          });
  private boolean compacting, closing;
  private final FileLsmConfig config;
  private final ManifestStore store;
  private final SegmentIO io;
  private final Tombstones tombstones;
  private final ScheduledExecutorService timer;
  private final Object snapshots = new Object();
  private Manifest committed;
  private MemTable memory = new MemTable();
  private long version;
  private volatile boolean closed;
  private IOException failure;

  public OneTierDB(Path path, FileLsmConfig config, ManifestStore.Faults faults)
      throws IOException {
    this.config = config;
    store = new ManifestStore(path, faults);
    if (config == null) committed = store.open(null);
    else {
      store.lockWriter();
      try {
        committed = store.open(config.format);
      } catch (IOException | RuntimeException e) {
        store.closeWriter();
        throw e;
      }
    }
    io = new SegmentIO(store, committed.format);
    tombstones = new Tombstones(store, io);
    version = committed.sequence;
    if (config != null && config.timeoutMillis > 0) {
      timer =
          Executors.newSingleThreadScheduledExecutor(
              r -> {
                Thread thread = new Thread(r, "FileLsm checkpoint " + path.getFileName());
                thread.setDaemon(true);
                return thread;
              });
      timer.scheduleWithFixedDelay(
          () -> {
            try {
              flush();
            } catch (IOException e) {
              LoggerFactory.getLogger(OneTierDB.class).error("Checkpoint failed for {}", path, e);
            }
          },
          config.timeoutMillis,
          config.timeoutMillis,
          TimeUnit.MILLISECONDS);
    } else timer = null;
  }

  private static Map<String, Field> schema(Manifest manifest, MemTable mem) {
    Map<String, Field> result = new TreeMap<>();
    for (Segment segment : manifest.segments)
      for (Field f : segment.liveFields()) result.put(f.getFullName(), f);
    for (Field f : mem.fields()) result.put(f.getFullName(), f);
    return result;
  }

  private static boolean matches(Field field, DataTarget target) {
    return Patterns.match(target.getPatterns(), field.getName())
        && (target.getTagFilter() == null
            || TagKVUtils.match(field.getTags(), target.getTagFilter()));
  }

  private void writable() throws IOException {
    if (closed || closing || config == null)
      throw new IOException("FileLsm unit is closed or read-only");
    if (failure != null) flush();
  }

  public synchronized void insert(DataView data) throws IOException {
    writable();
    // Backpressure only at a sustained backlog. wait() releases the writer monitor.
    while (compacting && committed.segments.size() >= BACKLOG) {
      awaitMerge();
      writable();
    }
    MemTable.Batch batch = MemTable.prepare(data, schema(committed, memory));
    synchronized (snapshots) {
      memory = memory.insert(batch);
      if (memory.empty()) return;
      version++;
    }
    if (config.timeoutMillis == 0 || memory.bytes() >= config.capacity) flush();
  }

  private interface Transaction {
    Manifest prepare() throws IOException;
  }

  private void commit(Transaction transaction, MemTable retained) throws IOException {
    IOException problem = null;
    for (int attempt = 0; attempt < 3; attempt++) {
      try {
        if (Thread.currentThread().isInterrupted())
          throw new InterruptedIOException("FileLsm commit interrupted");
        Manifest next = transaction.prepare();
        store.publish(committed, next);
        synchronized (snapshots) {
          committed = next;
          memory = retained;
        }
        return;
      } catch (IOException | RuntimeException e) {
        store.abort();
        problem =
            new IOException("Cannot commit FileLsm " + committed.unit + " sequence " + version, e);
        if (Thread.currentThread().isInterrupted()) break;
      }
    }
    throw problem;
  }

  public synchronized void flush() throws IOException {
    if (closed || config == null || version == committed.sequence) return;
    final MemTable frozen = memory;
    final long sequence = version;
    try {
      commit(
          () -> {
            Manifest next = new Manifest(committed.unit, committed.format, sequence);
            next.segments.addAll(committed.segments);
            if (!frozen.empty())
              next.segments.add(io.write(sequence, frozen.scan(new ArrayList<>(frozen.fields()))));
            return next;
          },
          new MemTable());
      failure = null;
      scheduleMerge(false);
    } catch (IOException e) {
      failure = e; // Keep the frozen data until an explicit retry succeeds.
      throw e;
    }
  }

  private void awaitMerge() throws InterruptedIOException {
    try {
      wait();
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new InterruptedIOException("Interrupted waiting for FileLsm compaction");
    }
  }

  // Only consecutive generations can be replaced without changing last-write-wins
  // for overlapping keys. Prefer similarly sized inputs and never rewrite a large
  // base just because a small batch was appended.
  private Manifest selectInputs() {
    List<Segment> segments = committed.segments;
    int best = -1, count = 1;
    long bestCost = Long.MAX_VALUE;
    for (int i = 0; i < segments.size() - 1; i++) {
      long bytes = 0, smallest = Long.MAX_VALUE, largest = 0;
      for (int j = i; j < Math.min(segments.size(), i + FAN_IN); j++) {
        Segment s = segments.get(j);
        long size = s.data.size;
        for (Manifest.FileRef delta : s.tombstones) size += delta.size;
        if (size > MERGE_BYTES - bytes) break;
        bytes += size;
        smallest = Math.min(smallest, size);
        largest = Math.max(largest, size);
        if (largest > smallest * 8) break;
        int length = j - i + 1;
        if (length >= 2 && (length > count || (length == count && bytes < bestCost))) {
          best = i;
          count = length;
          bestCost = bytes;
        }
      }
    }
    if (best < 0) return null;
    Manifest batch = new Manifest(committed.unit, committed.format, committed.sequence);
    batch.segments.addAll(segments.subList(best, best + count));
    return batch;
  }

  private void scheduleMerge(boolean draining) {
    if (compacting || closed || config == null) return;
    int size = committed.segments.size();
    // After crossing the normal threshold, drain one more small run instead of leaving
    // a dozen tiny files. Do not turn every new micro-batch into a whole-unit rewrite.
    if (size < COMPACT_AT && (!draining || size <= FAN_IN)) return;
    Manifest batch = selectInputs();
    if (batch == null) return;
    if (size < COMPACT_AT
        && (batch.segments.size() < FAN_IN
            || batch.segments.stream()
                .anyMatch(s -> s.data.size > SMALL_SEGMENT_BYTES || !s.tombstones.isEmpty())))
      return;
    compacting = true;
    store.pin();
    MERGES.execute(() -> compact(batch));
  }

  private void compact(Manifest batch) {
    // A foreground abort must never collect the background writer's unpublished output.
    ManifestStore staging = store.compactionStage();
    boolean retry = false;
    try {
      List<Field> fields = new ArrayList<>(schema(batch, new MemTable()).values());
      ScanExecutor rows = new ScanExecutor(fields, fields, null, true, () -> {});
      for (Segment s : batch.segments)
        rows.add(s.first, () -> tombstones.apply(s, s.liveFields(), null, false));
      Segment merged = new SegmentIO(staging, batch.format).write(batch.sequence, rows);
      synchronized (this) {
        // Deletes replace affected segment objects. A different object (including
        // different tombstones) invalidates this merge. Concurrent appends survive.
        int start = Collections.indexOfSubList(committed.segments, batch.segments);
        if (start >= 0) {
          Manifest next = new Manifest(committed.unit, committed.format, committed.sequence);
          next.segments.addAll(committed.segments);
          next.segments.subList(start, start + batch.segments.size()).clear();
          next.segments.add(start, merged);
          try {
            store.publishCompaction(staging, committed, next);
          } catch (IOException | RuntimeException error) {
            store.abort();
            throw error;
          }
          synchronized (snapshots) {
            committed = next;
          }
        }
        retry = true;
      }
    } catch (IOException | RuntimeException ex) {
      // The old manifest remains readable. Retry only after a subsequent foreground commit.
      LoggerFactory.getLogger(OneTierDB.class)
          .warn("FileLsm compaction failed for {}", batch.unit, ex);
    } finally {
      try {
        staging.abort();
        store.release();
      } finally {
        synchronized (this) {
          compacting = false;
          if (retry) scheduleMerge(true);
          notifyAll();
        }
      }
    }
  }

  public synchronized void delete(DataTarget target) throws IOException {
    writable();
    RangeSet<Long> ranges = Filters.toRangeSet(target.getFilter());
    Predicate<Field> matches = field -> matches(field, target);
    MemTable retained = memory.delete(matches, ranges);
    long sequence = ++version;
    try {
      commit(
          () -> {
            Manifest next = new Manifest(committed.unit, committed.format, sequence);
            for (Segment segment : committed.segments) {
              Segment updated = tombstones.delete(segment, sequence, matches, ranges);
              if (updated != null) next.segments.add(updated);
            }
            return next;
          },
          retained);
    } catch (IOException e) {
      version--;
      throw e;
    }
    // A delete commits disk masks but never acknowledges unrelated buffered inserts.
    if (!retained.empty()) version++;
  }

  public boolean isCurrent() throws IOException {
    return !closed && store.isCurrent();
  }

  public void clearCache() {
    tombstones.clearCache();
    io.clearCache();
  }

  private RowStream scan(DataTarget target) throws IOException {
    Manifest manifest;
    MemTable mem;
    synchronized (snapshots) {
      if (closed) throw new IOException("FileLsm is closed");
      manifest = committed;
      mem = memory;
      mem.pin();
      store.pin();
    }
    Runnable release =
        () -> {
          mem.release();
          store.release();
        };
    boolean handedOff = false;
    try {
      List<Field> output = new ArrayList<>(), selected = new ArrayList<>();
      Filter filter = target.getFilter();
      Set<String> conditions =
          Filters.isTrue(filter) || Filters.isFalse(filter)
              ? Collections.emptySet()
              : Filters.getPaths(filter);
      for (Field field : schema(manifest, mem).values()) {
        boolean visible = matches(field, target);
        if (visible) output.add(field);
        if (visible || Patterns.match(conditions, field.getName())) selected.add(field);
      }
      if (output.isEmpty() || Filters.isFalse(filter))
        return RowStreams.empty(new Header(Field.KEY, output));
      Filter keyFilter = Filters.superSet(filter, Filters.nonKeyFilter());
      RangeSet<Long> ranges = Filters.toRangeSet(keyFilter);
      ScanExecutor scan = new ScanExecutor(selected, output, filter, true, release);
      boolean fits = io.fitsCache(manifest.segments, selected.size());
      for (Segment segment : manifest.segments) {
        if (!ranges.intersects(Range.closed(segment.first, segment.last))) continue;
        List<Field> fields = segment.liveFields();
        fields.retainAll(selected);
        if (!fields.isEmpty())
          scan.add(segment.first, () -> tombstones.apply(segment, fields, keyFilter, fits));
      }
      if (!mem.empty() && ranges.intersects(Range.closed(mem.first(), mem.last()))) {
        List<Field> buffered = new ArrayList<>(selected);
        buffered.retainAll(mem.fields());
        if (!buffered.isEmpty()) scan.add(mem.first(), () -> mem.scan(buffered));
      }
      handedOff = true;
      return scan;
    } finally {
      if (!handedOff) release.run();
    }
  }

  // Only sum whole, disjoint runs. A shared endpoint is an overwrite candidate. Filtered,
  // buffered or deleted data still goes through the normal snapshot and merge checks.
  private RowStream countFromManifest(DataTarget target) throws IOException {
    if (!Filters.isTrue(target.getFilter())) return null;
    Manifest manifest;
    synchronized (snapshots) {
      if (closed) throw new IOException("FileLsm is closed");
      if (!memory.empty()) return null;
      manifest = committed;
    }
    List<Segment> sorted = new ArrayList<>(manifest.segments);
    sorted.sort(Comparator.comparingLong(s -> s.first));
    Map<String, Field> fields = new TreeMap<>();
    Map<Field, Long> counts = new HashMap<>();
    Segment previous = null;
    for (Segment segment : sorted) {
      if (!segment.tombstones.isEmpty() || (previous != null && previous.last >= segment.first))
        return null;
      previous = segment;
      for (Manifest.Column column : segment.columns) {
        if (column.count == 0) continue;
        Field field = column.field();
        if (matches(field, target)) {
          fields.put(field.getFullName(), field);
          counts.merge(field, column.count, Math::addExact);
        }
      }
    }
    List<Field> output = new ArrayList<>(fields.values());
    return ScanExecutor.counts(output, output.stream().mapToLong(counts::get).toArray());
  }

  public RowStream query(DataTarget target, AggregateType aggregate) throws IOException {
    if (aggregate == null) return scan(target);
    if (aggregate != AggregateType.COUNT)
      throw new IOException("Unsupported aggregate " + aggregate);
    RowStream counts = countFromManifest(target);
    return counts != null ? counts : ScanExecutor.count(scan(target));
  }

  public DataBoundary boundary(String prefix) throws IOException {
    List<String> patterns =
        prefix == null || prefix.isEmpty() ? null : Arrays.asList(prefix, prefix + ".*");
    try (RowStream rows = scan(new DataTarget(null, patterns, null))) {
      if (!rows.hasNext()) return new DataBoundary();
      long first = rows.next().getKey(), last = first;
      while (rows.hasNext()) last = rows.next().getKey();
      TreeSet<String> paths = new TreeSet<>();
      for (Field field : rows.getHeader().getFields()) paths.add(field.getName());
      DataBoundary result = new DataBoundary(first, last == Long.MAX_VALUE ? last : last + 1);
      result.setStartColumn(paths.first());
      result.setEndColumn(StringUtils.nextString(paths.last()));
      return result;
    } catch (PhysicalException e) {
      throw new IOException(e);
    }
  }

  @Override
  public synchronized void close() throws IOException {
    while (closing) awaitMerge();
    if (closed) return;
    closing = true;
    try {
      flush();
      while (compacting) awaitMerge();
      if (timer != null) timer.shutdown();
      synchronized (snapshots) {
        closed = true;
      }
      store.closeWriter();
    } finally {
      closing = false;
      notifyAll();
    }
  }
}
