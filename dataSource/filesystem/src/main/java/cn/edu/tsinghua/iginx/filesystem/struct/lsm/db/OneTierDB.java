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
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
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
  private static final int MAX_SOURCES = 16;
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
    if (closed || config == null) throw new IOException("FileLsm unit is closed or read-only");
    if (failure != null) flush();
  }

  public synchronized void insert(DataView data) throws IOException {
    writable();
    MemTable updated = memory.insert(data, schema(committed, memory));
    if (updated.empty()) return;
    synchronized (snapshots) {
      memory = updated;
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
            if (committed.segments.size() >= MAX_SOURCES && !frozen.empty()) {
              // Compact through the same streaming merge as a normal read.
              next.segments.add(io.write(sequence, scan(new DataTarget(null, null, null))));
            } else {
              next.segments.addAll(committed.segments);
              if (!frozen.empty())
                next.segments.add(
                    io.write(sequence, frozen.scan(new ArrayList<>(frozen.fields()))));
            }
            return next;
          },
          new MemTable());
      failure = null;
    } catch (IOException e) {
      failure = e; // Keep the frozen data until an explicit retry succeeds.
      throw e;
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

  public void clearCache() {
    tombstones.clearCache();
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
      ScanExecutor scan = new ScanExecutor(selected, output, filter, true, store::release);
      for (Segment segment : manifest.segments) {
        if (!ranges.intersects(Range.closed(segment.first, segment.last))) continue;
        List<Field> fields = segment.liveFields();
        fields.retainAll(selected);
        if (!fields.isEmpty())
          scan.add(segment.first, () -> tombstones.apply(segment, fields, keyFilter));
      }
      if (!mem.empty() && ranges.intersects(Range.closed(mem.first(), mem.last())))
        scan.add(mem.first(), () -> mem.scan(selected));
      handedOff = true;
      return scan;
    } finally {
      if (!handedOff) store.release();
    }
  }

  public RowStream query(DataTarget target, AggregateType aggregate) throws IOException {
    if (aggregate == null) return scan(target);
    if (aggregate != AggregateType.COUNT)
      throw new IOException("Unsupported aggregate " + aggregate);
    try (RowStream rows = scan(target)) {
      List<Field> fields = new ArrayList<>();
      for (Field field : rows.getHeader().getFields())
        fields.add(new Field("count(" + field.getName() + ")", DataType.LONG, field.getTags()));
      Object[] counts = new Object[fields.size()];
      Arrays.fill(counts, 0L);
      while (rows.hasNext()) {
        Object[] values = rows.next().getValues();
        for (int i = 0; i < values.length; i++)
          if (values[i] != null) counts[i] = (Long) counts[i] + 1;
      }
      Header header = new Header(fields);
      return new Table(header, Collections.singletonList(new Row(header, counts)));
    } catch (PhysicalException e) {
      throw new IOException(e);
    }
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
    if (closed) return;
    if (timer != null) timer.shutdown();
    flush();
    synchronized (snapshots) {
      closed = true;
    }
    store.closeWriter();
  }
}
