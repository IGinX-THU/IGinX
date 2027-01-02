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
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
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
  // A run may hold one segment up to SKEW times as large as the rest of it together.
  private static final int SKEW = 2;
  // At most one outstanding merge per writer and two running merges across all units.
  private static final ExecutorService MERGES =
      Executors.newFixedThreadPool(
          2,
          r -> {
            Thread thread = new Thread(r, "FileLsm compaction");
            thread.setDaemon(true);
            return thread;
          });
  private boolean compacting, closing, dirty, stuck;
  private long closeBytes;
  private int closeRounds;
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

  // Synchronous inserts waiting for a commit, oldest first. Never held during disk I/O.
  private final Deque<Insert> arrivals = new ArrayDeque<>();
  private boolean committing;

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
    if (config != null) SegmentIO.warmUp(committed.format);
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
    if (mem.fields().isEmpty()) return manifest.schema();
    Map<String, Field> result = new TreeMap<>(manifest.schema());
    for (Field f : mem.fields()) result.put(f.getFullName(), f);
    return result;
  }

  private static Predicate<Field> matcher(DataTarget target) {
    Predicate<String> names = Patterns.matcher(target.getPatterns());
    TagFilter tags = target.getTagFilter();
    return field ->
        names.test(field.getName()) && (tags == null || TagKVUtils.match(field.getTags(), tags));
  }

  private void writable() throws IOException {
    if (closed || closing || config == null)
      throw new IOException("FileLsm unit is closed or read-only");
    if (failure != null) flush();
  }

  public void insert(DataView data) throws IOException {
    insert(data, null);
  }

  /**
   * Inserts, and lets the caller take the insert back while it waits in line for a commit.
   *
   * @param withdrawal receives, before the insert enters the line, the action that withdraws it;
   *     null if the caller never withdraws. The action does nothing once a commit has taken the
   *     insert: from then on its rows are written, and the insert returns as usual. A withdrawn
   *     insert has written nothing and fails with an {@link InterruptedIOException}.
   */
  public void insert(DataView data, java.util.function.Consumer<Runnable> withdrawal)
      throws IOException {
    if (config == null || config.timeoutMillis > 0) {
      insertBuffered(data);
      return;
    }
    Insert insert = new Insert(data);
    if (withdrawal != null) withdrawal.accept(insert::withdraw);
    insert.commit();
  }

  private synchronized void insertBuffered(DataView data) throws IOException {
    writable();
    awaitBacklog();
    apply(data);
    if (memory.bytes() >= config.capacity) flush();
  }

  // Backpressure only at a sustained backlog. wait() releases the writer monitor.
  private void awaitBacklog() throws IOException {
    while (compacting && committed.segments.size() >= BACKLOG) {
      awaitMerge();
      writable();
    }
  }

  private void apply(DataView data) throws IOException {
    MemTable.Batch batch = MemTable.prepare(data, schema(committed, memory));
    synchronized (snapshots) {
      MemTable next = memory.insert(batch);
      if (next == memory) return;
      memory = next;
      version++;
    }
  }

  /**
   * One synchronous insert. Inserts that arrive while a commit is running share the next one: the
   * first of them to wake up applies all of them and commits once. Nobody waits for company, so a
   * single client commits exactly as before.
   *
   * <p>A caller only fails for its own reasons or because the shared commit failed. A rejected
   * batch, or a cancelled committing thread, never fails the others.
   */
  private final class Insert {
    private final DataView data;
    // Written by the committing thread, then published under the arrivals lock.
    private boolean applied, done;
    // Under the arrivals lock: whether it entered the line, and whether its caller took it back.
    private boolean queued, withdrawn;
    private long sequence;
    private Throwable error;

    private Insert(DataView data) {
      this.data = data;
    }

    /** Takes the insert out of the line, unless a commit has it already. */
    private void withdraw() {
      synchronized (arrivals) {
        if (!queued) {
          withdrawn = true; // it has not entered the line yet, and will not
        } else if (!applied && arrivals.remove(this)) {
          withdrawn = true;
          arrivals.notifyAll();
        }
      }
    }

    private void commit() throws IOException {
      boolean interrupted = false;
      List<Insert> group;
      synchronized (arrivals) {
        if (withdrawn) throw new InterruptedIOException("FileLsm insert withdrawn before it began");
        queued = true;
        arrivals.addLast(this);
      }
      try {
        while (true) {
          synchronized (arrivals) {
            while (!done && !withdrawn && committing) {
              try {
                arrivals.wait();
              } catch (InterruptedException e) {
                interrupted = true;
                // Not picked up yet, so it can still be withdrawn. Otherwise report the outcome.
                if (arrivals.remove(this))
                  throw new InterruptedIOException("Interrupted waiting for a FileLsm commit");
              }
            }
            if (withdrawn)
              throw new InterruptedIOException(
                  "FileLsm insert withdrawn while it waited for a commit");
            if (done) break;
            committing = true;
            group = new ArrayList<>(arrivals);
            arrivals.clear();
          }
          commitGroup(group, this);
        }
      } finally {
        if (interrupted) Thread.currentThread().interrupt();
      }
      if (error instanceof IOException) throw (IOException) error;
      if (error instanceof RuntimeException) throw (RuntimeException) error;
      if (error instanceof Error) throw (Error) error;
    }
  }

  private void commitGroup(List<Insert> group, Insert self) {
    Throwable problem = null;
    try {
      synchronized (this) {
        try {
          writable();
          awaitBacklog();
          for (Insert insert : group) {
            if (insert.applied) continue;
            // The rest waits for the next commit instead of growing this one without bound.
            if (memory.bytes() >= config.capacity) break;
            try {
              apply(insert.data);
              insert.applied = true;
              insert.sequence = version;
            } catch (IOException | RuntimeException rejected) {
              insert.error = rejected;
              insert.done = true;
            }
          }
          flush();
        } finally {
          for (Insert insert : group)
            if (insert.applied && failure == null && committed.sequence >= insert.sequence)
              insert.done = true;
        }
      }
    } catch (Throwable e) {
      problem = e;
    }
    // Cancelling the committing thread aborts its commit. Its rows and those of the others
    // stay in memory, and the next caller in line commits them.
    boolean cancelled = problem != null && Thread.currentThread().isInterrupted();
    synchronized (arrivals) {
      for (int i = group.size() - 1; i >= 0; i--) {
        Insert insert = group.get(i);
        if (insert.done) continue;
        if (insert == self && problem != null) insert.error = problem;
        else if (problem != null && !cancelled)
          insert.error = new IOException("Shared FileLsm commit failed", problem);
        else {
          arrivals.addFirst(insert);
          continue;
        }
        insert.done = true;
      }
      committing = false;
      arrivals.notifyAll();
    }
  }

  private interface Transaction {
    /** The manifest to publish, or null when the transaction changes nothing. */
    Manifest prepare() throws IOException;
  }

  /** Returns false, having written nothing, if the transaction had nothing to change. */
  private boolean commit(Transaction transaction, MemTable retained) throws IOException {
    IOException problem = null;
    for (int attempt = 0; attempt < 3; attempt++) {
      try {
        if (Thread.currentThread().isInterrupted())
          throw new InterruptedIOException("FileLsm commit interrupted");
        Manifest next = transaction.prepare();
        if (next == null) return false;
        store.publish(committed, next);
        dirty = true;
        synchronized (snapshots) {
          committed = next;
          memory = retained;
        }
        return true;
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
              next.segments.add(
                  io.write(
                      store,
                      sequence,
                      frozen.scan(new ArrayList<>(frozen.fields())),
                      frozen.physicalRows()));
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

  // Reordering is safe only when *every* live key range is disjoint. Otherwise
  // consecutive generations preserve the winner of each independently updated column.
  private Manifest selectInputs() {
    List<Segment> segments = committed.segments;
    List<Segment> ordered = new ArrayList<>(segments);
    ordered.sort(Comparator.comparingLong(s -> s.first));
    Segment prior = null;
    for (Segment s : ordered) {
      if (!s.tombstones.isEmpty() || prior != null && prior.last >= s.first)
        return pick(segments, false);
      prior = s;
    }
    Manifest adjacent = pick(ordered, true);
    if (adjacent != null) return adjacent;
    // Sparse workloads may never produce adjacent keys. Bound the wait for a suitable run.
    if (segments.size() >= BACKLOG / 2 || ordered.equals(segments)) return pick(segments, false);
    Collections.reverse(ordered);
    return ordered.equals(segments) ? pick(segments, false) : null;
  }

  private Manifest pick(List<Segment> segments, boolean adjacent) {
    int best = -1, count = 1;
    long bestCost = Long.MAX_VALUE;
    for (int i = 0; i < segments.size() - 1; i++) {
      long bytes = 0, largest = 0;
      for (int j = i; j < Math.min(segments.size(), i + FAN_IN); j++) {
        Segment s = segments.get(j);
        if (adjacent && j > i) {
          long last = segments.get(j - 1).last;
          if (last == Long.MAX_VALUE || last + 1 != s.first) break;
        }
        long size = s.data.size;
        for (Manifest.FileRef delta : s.tombstones) size += delta.size;
        if (size > MERGE_BYTES - bytes) break;
        bytes += size;
        largest = Math.max(largest, size);
        // Judge the run by its total, not by its smallest member: wide and narrow batches
        // written in turn differ by far more than any fixed ratio, and no two neighbours ever
        // qualified. A large segment waits until the small ones beside it add up, so each
        // merge still grows it by at least 1/SKEW. Keep widening instead of giving up.
        if (largest > (bytes - largest) * SKEW) continue;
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
    List<Segment> selected = segments.subList(best, best + count);
    for (Segment s : committed.segments) if (selected.contains(s)) batch.segments.add(s);
    return batch;
  }

  private void scheduleMerge(boolean draining) {
    if (compacting || closed || config == null) return;
    int size = committed.segments.size();
    // After crossing the normal threshold, drain one more small run instead of leaving
    // a dozen tiny files. Do not turn every new micro-batch into a whole-unit rewrite.
    if (size < COMPACT_AT && (!draining || size <= FAN_IN)) return;
    Manifest batch = selectInputs();
    if (batch == null) {
      // Nothing forces a merge here: say so once, instead of letting the manifest grow unseen.
      if (size >= BACKLOG && !stuck) {
        stuck = true;
        LoggerFactory.getLogger(OneTierDB.class)
            .warn(
                "FileLsm {} holds {} segments and no run of them can be merged",
                committed.unit,
                size);
      }
      return;
    }
    stuck = false;
    if (size < COMPACT_AT
        && (batch.segments.size() < FAN_IN
            || batch.segments.stream()
                .anyMatch(s -> s.data.size > SMALL_SEGMENT_BYTES || !s.tombstones.isEmpty())))
      return;
    if (closing) {
      long cost = 0;
      for (Segment s : batch.segments) {
        cost += s.data.size;
        for (Manifest.FileRef file : s.tombstones) cost += file.size;
      }
      if (cost > closeBytes || closeRounds == 0) return;
      closeRounds--;
      closeBytes -= cost;
    }
    startMerge(batch);
  }

  // One last bounded pass for fragmented narrow micro-batches. Keep the previous
  // manifest and all of its inputs. Never compact a whole wide table just to close.
  private void finishSmallRun() {
    int n = committed.segments.size();
    if (config == null || n < 6 || n > FAN_IN || closeRounds == 0) return;
    Field field = committed.segments.get(0).columns.get(0).field();
    long bytes = 0, rows = 0;
    for (Segment s : committed.segments) {
      if (s.columns.size() != 1
          || !field.equals(s.columns.get(0).field())
          || !s.tombstones.isEmpty()
          || s.data.size > SMALL_SEGMENT_BYTES) return;
      bytes += s.data.size;
      rows += s.rows;
      if (rows > 4096 || bytes > 65536 || bytes > closeBytes) return;
    }
    Manifest batch = new Manifest(committed.unit, committed.format, committed.sequence);
    batch.segments.addAll(committed.segments);
    startMerge(batch);
  }

  private void startMerge(Manifest batch) {
    compacting = true;
    store.pin();
    MERGES.execute(() -> compact(batch));
  }

  // The writer may have appended new generations or replaced an input with a
  // deletion snapshot. Match in publication order by identity, never by filename.
  private Manifest replaceInputs(Manifest batch, Segment merged) {
    int found = 0;
    Manifest next = new Manifest(committed.unit, committed.format, committed.sequence);
    for (Segment candidate : committed.segments) {
      if (found < batch.segments.size() && candidate == batch.segments.get(found)) {
        if (found++ == 0) next.segments.add(merged);
      } else {
        if (found > 0
            && found < batch.segments.size()
            && candidate.first <= merged.last
            && candidate.last >= merged.first) return null;
        next.segments.add(candidate);
      }
    }
    return found == batch.segments.size() ? next : null;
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
      long rowBound = batch.segments.stream().mapToLong(s -> s.rows).sum();
      Segment merged = io.write(staging, batch.sequence, rows, rowBound);
      synchronized (this) {
        // Deletes replace affected segment objects. A different object (including
        // different tombstones) invalidates this merge. Concurrent appends survive.
        Manifest next = replaceInputs(batch, merged);
        if (next != null) {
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
    Predicate<Field> matches = matcher(target);
    MemTable buffered = memory, retained = buffered.delete(matches, ranges);
    long sequence = ++version;
    boolean changed;
    try {
      changed =
          commit(
              () -> {
                // Both report "untouched" by handing back the object they were given.
                boolean touched = retained != buffered;
                Manifest next = new Manifest(committed.unit, committed.format, sequence);
                for (Segment segment : committed.segments) {
                  Segment updated = tombstones.delete(segment, sequence, matches, ranges);
                  touched |= updated != segment;
                  if (updated != null) next.segments.add(updated);
                }
                return touched ? next : null;
              },
              retained);
    } catch (IOException e) {
      version--;
      throw e;
    }
    if (!changed) {
      // Nothing was hidden, so there is nothing to make durable: no manifest, no fsync.
      version--;
      return;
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
      store.pin();
    }
    Runnable release = store::release;
    boolean handedOff = false;
    try {
      List<Field> output = new ArrayList<>(), selected = new ArrayList<>();
      Filter filter = target.getFilter();
      Set<String> conditions =
          Filters.isTrue(filter) || Filters.isFalse(filter)
              ? Collections.emptySet()
              : Filters.getPaths(filter);
      Predicate<Field> matches = matcher(target);
      Predicate<String> needed = Patterns.matcher(conditions);
      for (Field field : schema(manifest, mem).values()) {
        boolean visible = matches.test(field);
        if (visible) output.add(field);
        if (visible || needed.test(field.getName())) selected.add(field);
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
    Predicate<Field> matches = matcher(target);
    Segment previous = null;
    for (Segment segment : sorted) {
      if (!segment.tombstones.isEmpty() || (previous != null && previous.last >= segment.first))
        return null;
      previous = segment;
      for (Manifest.Column column : segment.columns) {
        if (column.count == 0) continue;
        Field field = column.field();
        if (matches.test(field)) {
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
    closeBytes = 4L << 20;
    // Budget one pass per full run of pending inputs, plus the final tiny run.
    // A fast producer can fill the backlog while the very first merge is still writing.
    // The byte cap also applies to these passes. Never cancel a merge already started.
    closeRounds = 1 + Math.min(BACKLOG, committed.segments.size() + 1) / (FAN_IN - 1);
    try {
      flush();
      while (compacting) awaitMerge();
      if (dirty) {
        finishSmallRun();
        while (compacting) awaitMerge();
      }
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
