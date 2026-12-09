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
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.CachePool;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.Constants;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.Shared;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.exception.StorageRuntimeException;
import com.google.common.annotations.VisibleForTesting;
import java.io.*;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import javax.annotation.Nullable;
import javax.json.JsonException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tombstones (deleted areas) of the on-disk tables of one storage unit, one file per table.
 *
 * <p>A file has one of two forms:
 *
 * <ul>
 *   <li><b>Snapshot</b>: one JSON object (see {@link SerializeUtils}), exactly the format earlier
 *       versions wrote and read.
 *   <li><b>Log</b>: the line {@value #LOG_HEADER}, then a snapshot line, then one delta line per
 *       {@link #update} in the same JSON form. Loading replays the deltas on top of the snapshot.
 *       Earlier versions cannot read this form; the header line, a JSON array, makes them fail with
 *       an error instead of silently reading only the snapshot and losing the deltas.
 * </ul>
 *
 * The first update of a table writes a snapshot; the second turns it into a log (temp file and
 * rename), and later ones append. Once the appended deltas outgrow the snapshot, the log is
 * rewritten with a new snapshot and no deltas. This bounds the file size and makes the amortized
 * cost of a delete proportional to what it adds, not to the whole tombstone. Snapshot files of
 * earlier versions are read as they are; on their next update they are restricted to the table (see
 * {@link TableTombstones}), rewritten if that changed them, and turned into logs.
 *
 * <p>Downgrading: earlier versions read snapshot files, but refuse log files with a JSON error.
 * They read the tombstone of every table when they open a storage unit, so the whole unit then
 * fails to open, instead of silently bringing deleted rows back. A log converts to a snapshot file
 * of an earlier version by replaying it: the union of the JSON objects on its second and later
 * lines, written as one object; this version does not do that by itself.
 *
 * <p>Files are written in ASCII (non-ASCII characters of field names are escaped as {@code \}{@code
 * uXXXX}), so they are written under any default charset and read back by any reader using an
 * ASCII-compatible charset. Files are not fsynced, like before: after an OS crash the last appended
 * line may be incomplete, which is detected and the line ignored (its delete never returned); an
 * unreadable line in the middle of a log cannot be repaired without losing deletes and makes
 * loading the tombstone fail.
 *
 * <p>The cached {@link AreaSet} of a table is updated in place under the cache entry's compute
 * lock. Readers of a table's tombstone must therefore not iterate it concurrently with an update of
 * the same table; {@code OneTierDB} guarantees this by running deletes under its write lock and
 * scans under its read lock, and by updating new tables before they are published to queries.
 */
public class TombstoneStorage implements Closeable {
  private static final Logger LOGGER = LoggerFactory.getLogger(TombstoneStorage.class);

  /** Appended deltas are folded into a new snapshot once they exceed this and the snapshot. */
  @VisibleForTesting static final long COMPACT_MIN_LOG_CHARS = 256 * 1024;

  /** First line of the log form; a JSON array, which earlier versions refuse to read. */
  @VisibleForTesting static final String LOG_HEADER = "[\"iginx-tombstone-log\",1]";

  private static final String RECORD_SEPARATOR = "\n";

  /** Unknown number of ranges at the last normalization against the keys of the table. */
  static final long UNKNOWN = -1;

  private final Shared shared;
  private final Path dir;
  private final ReadWriteLock lock = new ReentrantReadWriteLock(true);

  /**
   * Versions of tombstones, to tell whether a {@link State} still stands for its tombstone: a
   * table's version changes with every update; the epoch whenever tombstones are dropped.
   */
  private final ConcurrentHashMap<String, Long> versions = new ConcurrentHashMap<>();

  private final AtomicLong versionCounter = new AtomicLong();
  private final AtomicLong epoch = new AtomicLong();

  public TombstoneStorage(Shared shared, Path dir) {
    this.shared = shared;
    this.dir = dir;
    cleanTempFiles();
  }

  private void cleanTempFiles() {
    try (DirectoryStream<Path> stream =
        Files.newDirectoryStream(dir, "*" + Constants.SUFFIX_FILE_TEMP)) {
      for (Path path : stream) {
        LOGGER.info("remove temp file {}", path);
        Files.deleteIfExists(path);
      }
    } catch (NoSuchFileException ignored) {
      LOGGER.debug("no dir named {}", dir);
    } catch (IOException e) {
      LOGGER.error("failed to clean temp files", e);
    }
  }

  /**
   * Get the tombstone of a table. The returned set is shared with the cache and must not be
   * modified.
   */
  public AreaSet<Long, String> get(String tableName) {
    return getCached(tableName).getTombstone();
  }

  /** What deciding how to apply a deletion needs to know about the tombstone of a table. */
  public State getState(String tableName) {
    String fileName = getFileName(tableName);
    // under the read lock, so that dropping tombstones (write lock) cannot interleave
    lock.readLock().lock();
    try {
      // version before the tombstone: a concurrent update then makes the state outdated
      long epoch = this.epoch.get();
      Long version = versions.get(fileName);
      return new State(getCached(tableName), epoch, version);
    } finally {
      lock.readLock().unlock();
    }
  }

  private CachedTombstone getCached(String tableName) {
    String fileName = getFileName(tableName);
    lock.readLock().lock();
    try {
      return cast(shared.getCachePool().asMap().computeIfAbsent(fileName, this::loadCache));
    } finally {
      lock.readLock().unlock();
    }
  }

  public void removeTable(String name) {
    lock.writeLock().lock();
    try {
      String fileName = getFileName(name);
      invalidate(fileName);
      Files.deleteIfExists(Paths.get(fileName));
    } catch (IOException e) {
      throw new StorageRuntimeException(e);
    } finally {
      lock.writeLock().unlock();
    }
  }

  /**
   * Delete tombstone files whose table does not exist, e.g. left behind when a crash interrupted
   * the deletion of a table. Such a tombstone would otherwise apply to a later table of the same
   * name. A file that cannot be deleted is logged and left; see {@link #tableNames}.
   */
  public void removeOrphans(Set<String> tableNames) throws IOException {
    lock.writeLock().lock();
    try {
      for (String tableName : tableNames()) {
        if (tableNames.contains(tableName)) {
          continue;
        }
        String fileName = getFileName(tableName);
        LOGGER.warn("remove tombstone {} of missing table {}", fileName, tableName);
        invalidate(fileName);
        try {
          Files.deleteIfExists(Paths.get(fileName));
        } catch (IOException e) {
          LOGGER.error("failed to remove tombstone {} of missing table", fileName, e);
        }
      }
    } finally {
      lock.writeLock().unlock();
    }
  }

  /** The names of the tables that have a tombstone file. */
  public List<String> tableNames() throws IOException {
    List<String> names = new ArrayList<>();
    try (DirectoryStream<Path> stream =
        Files.newDirectoryStream(dir, "*" + Constants.SUFFIX_FILE_TOMBSTONE)) {
      for (Path path : stream) {
        String fileName = path.getFileName().toString();
        names.add(
            fileName.substring(0, fileName.length() - Constants.SUFFIX_FILE_TOMBSTONE.length()));
      }
    } catch (NoSuchFileException ignored) {
      LOGGER.debug("dir {} not existed.", dir);
    }
    return names;
  }

  /**
   * Update the tombstone of a table and persist the change before returning. The function receives
   * the current tombstone through a {@link Mutation}; only changes made through the mutation are
   * persisted. If the function or the persistence fails, the cached tombstone is dropped so that it
   * is reloaded from disk.
   *
   * @return the value returned by the function
   */
  public <R> R update(String tableName, Function<Mutation, R> function) {
    return update(tableName, null, function);
  }

  /**
   * Like {@link #update(String, Function)}, but if the tombstone left the cache since the state was
   * taken and has not changed since, continue from the state instead of loading it again.
   */
  public <R> R update(String tableName, @Nullable State state, Function<Mutation, R> function) {
    String fileName = getFileName(tableName);
    List<R> result = new ArrayList<>(1);
    List<RuntimeException> failure = new ArrayList<>(1);
    lock.readLock().lock();
    try {
      shared
          .getCachePool()
          .asMap()
          .compute(
              fileName,
              (name, cached) -> {
                try {
                  CachedTombstone current;
                  if (cached != null) {
                    current = cast(cached);
                  } else if (state != null
                      && state.epoch == epoch.get()
                      && Objects.equals(state.version, versions.get(name))) {
                    current = state.cached;
                  } else {
                    current = loadCache(name);
                  }
                  Mutation mutation = new Mutation(current);
                  try {
                    result.add(function.apply(mutation));
                    return persist(name, current, mutation);
                  } finally {
                    // states taken before no longer stand for the tombstone
                    versions.put(name, versionCounter.incrementAndGet());
                  }
                } catch (RuntimeException e) {
                  failure.add(e);
                  return null;
                }
              });
    } finally {
      lock.readLock().unlock();
    }
    if (!failure.isEmpty()) {
      throw failure.get(0);
    }
    return result.get(0);
  }

  public void reload() throws IOException {
    lock.writeLock().lock();
    try (DirectoryStream<Path> stream =
        Files.newDirectoryStream(dir, "*" + Constants.SUFFIX_FILE_TOMBSTONE)) {
      for (Path path : stream) {
        String fileName = path.toString();
        invalidate(fileName);
      }
    } catch (NoSuchFileException ignored) {
      LOGGER.debug("dir {} not existed.", dir);
    } finally {
      lock.writeLock().unlock();
    }
  }

  public void clear() {
    lock.writeLock().lock();
    try {
      try (DirectoryStream<Path> stream =
          Files.newDirectoryStream(dir, "*" + Constants.SUFFIX_FILE_TOMBSTONE)) {
        for (Path path : stream) {
          Files.deleteIfExists(path);
          String fileName = path.toString();
          invalidate(fileName);
        }
      }
      Files.deleteIfExists(dir);
    } catch (NoSuchFileException e) {
      LOGGER.trace("Not a directory to clear: {}", dir);
    } catch (DirectoryNotEmptyException e) {
      LOGGER.warn("directory not empty to clear: {}", dir);
    } catch (IOException e) {
      throw new StorageRuntimeException(e);
    } finally {
      lock.writeLock().unlock();
    }
  }

  /** Drop a tombstone from the cache because it is gone or may have changed on disk. */
  private void invalidate(String fileName) {
    epoch.incrementAndGet();
    versions.remove(fileName);
    shared.getCachePool().asMap().remove(fileName);
  }

  private String getFileName(String tableName) {
    return dir.resolve(tableName + Constants.SUFFIX_FILE_TOMBSTONE).toString();
  }

  private static CachedTombstone cast(CachePool.Cacheable cacheable) {
    if (!(cacheable instanceof CachedTombstone)) {
      throw new StorageRuntimeException("unexpected cacheable type: " + cacheable.getClass());
    }
    return (CachedTombstone) cacheable;
  }

  @VisibleForTesting
  static String serialize(AreaSet<Long, String> areas) {
    return toAscii(SerializeUtils.serialize(areas, new LongFormat(), new StringFormat()));
  }

  /**
   * Escape every non-ASCII character as a JSON unicode escape. Non-ASCII characters of a JSON text
   * only occur inside strings, where the escape means the same character.
   */
  @VisibleForTesting
  static String toAscii(String json) {
    int i = 0;
    while (i < json.length() && json.charAt(i) < 0x80) {
      i++;
    }
    if (i == json.length()) {
      return json;
    }
    StringBuilder builder = new StringBuilder(json.length() + 64);
    builder.append(json, 0, i);
    for (; i < json.length(); i++) {
      char c = json.charAt(i);
      if (c < 0x80) {
        builder.append(c);
      } else {
        builder.append(String.format("\\u%04x", (int) c));
      }
    }
    return builder.toString();
  }

  private static AreaSet<Long, String> deserialize(String json) {
    return SerializeUtils.deserializeRangeTombstone(json, new LongFormat(), new StringFormat());
  }

  private void write(Path path, String content, OpenOption... options) throws IOException {
    try (Writer writer = Files.newBufferedWriter(path, StandardCharsets.US_ASCII, options)) {
      writer.write(content);
    }
  }

  private void replaceFile(Path path, String content) throws IOException {
    Path tempPath = Paths.get(path + Constants.SUFFIX_FILE_TEMP);
    LOGGER.debug("write tombstone to temp file: {}", tempPath);
    write(tempPath, content);
    LOGGER.debug("rename temp file to file: {}", path);
    Files.move(tempPath, path, StandardCopyOption.REPLACE_EXISTING);
  }

  private CachedTombstone persist(String fileName, CachedTombstone current, Mutation mutation) {
    AreaSet<Long, String> areas = mutation.areas;
    if (!mutation.rewrite && mutation.deltas.isEmpty()) {
      return current.with(areas, mutation.normalized, mutation.keyNormalizedRanges);
    }

    Path path = Paths.get(fileName);
    try {
      if (areas.isEmpty()) {
        LOGGER.debug("remove empty tombstone file: {}", path);
        Files.deleteIfExists(path);
        return new CachedTombstone(
            areas, mutation.normalized, mutation.keyNormalizedRanges, false, false, 0, 0, false);
      }

      boolean rewrite = mutation.rewrite || current.needsRewrite || !current.persisted;
      StringBuilder log = new StringBuilder();
      if (!rewrite) {
        for (AreaSet<Long, String> delta : mutation.deltas) {
          log.append(RECORD_SEPARATOR).append(serialize(delta));
        }
        long logChars = current.logChars + log.length();
        rewrite = logChars > Math.max(current.snapshotChars, COMPACT_MIN_LOG_CHARS);
      }

      Files.createDirectories(dir);
      if (rewrite) {
        // a log stays a log, so that a version that cannot read deltas never reads it
        String json = serialize(areas);
        replaceFile(path, current.isLog ? LOG_HEADER + RECORD_SEPARATOR + json : json);
        return new CachedTombstone(
            areas,
            mutation.normalized,
            mutation.keyNormalizedRanges,
            true,
            current.isLog,
            json.length(),
            0,
            false);
      }

      if (!current.isLog) {
        // A snapshot becomes a log. The header in front makes earlier versions refuse the file
        // instead of reading only its snapshot. The deltas are folded into the new snapshot.
        LOGGER.debug("turn tombstone snapshot {} into a log", path);
        String json = serialize(areas);
        replaceFile(path, LOG_HEADER + RECORD_SEPARATOR + json);
        return new CachedTombstone(
            areas,
            mutation.normalized,
            mutation.keyNormalizedRanges,
            true,
            true,
            json.length(),
            0,
            false);
      }
      LOGGER.debug("append {} tombstone delta(s) to {}", mutation.deltas.size(), path);
      write(path, log.toString(), StandardOpenOption.WRITE, StandardOpenOption.APPEND);
      return new CachedTombstone(
          areas,
          mutation.normalized,
          mutation.keyNormalizedRanges,
          true,
          true,
          current.snapshotChars,
          current.logChars + log.length(),
          false);
    } catch (IOException e) {
      throw new StorageRuntimeException(e);
    }
  }

  @VisibleForTesting
  CachedTombstone loadCache(String fileName) {
    String content;
    try {
      // ASCII since this version; earlier versions wrote in the default charset
      content = new String(Files.readAllBytes(Paths.get(fileName)), Charset.defaultCharset());
    } catch (NoSuchFileException | FileNotFoundException e) {
      return new CachedTombstone(new AreaSet<>(), true, 0, false, false, 0, 0, false);
    } catch (IOException e) {
      throw new StorageRuntimeException(e);
    }

    List<String> records = new ArrayList<>();
    for (String line : content.split(RECORD_SEPARATOR)) {
      if (!line.trim().isEmpty()) {
        records.add(line.trim());
      }
    }
    if (records.isEmpty()) {
      return new CachedTombstone(new AreaSet<>(), false, UNKNOWN, true, false, 0, 0, true);
    }

    boolean isLog = records.get(0).startsWith("[");
    if (isLog) {
      if (!LOG_HEADER.equals(records.get(0))) {
        throw new StorageRuntimeException(
            "unsupported tombstone format in " + fileName + ": " + records.get(0));
      }
      records.remove(0);
      if (records.isEmpty()) {
        throw new StorageRuntimeException("tombstone log without snapshot: " + fileName);
      }
    }

    AreaSet<Long, String> areas;
    try {
      areas = deserialize(records.get(0));
    } catch (JsonException e) {
      if (isLog) {
        throw new StorageRuntimeException("corrupted tombstone snapshot in " + fileName, e);
      }
      // written by an earlier version: a single JSON object that may span several lines
      LOGGER.debug("parse {} as a single JSON object", fileName, e);
      areas = deserialize(String.join("", records));
      return new CachedTombstone(areas, false, UNKNOWN, true, false, content.length(), 0, true);
    }

    // Deltas without a header were written by a development build of this change; read them.
    boolean needsRewrite = !isLog && records.size() > 1;
    for (int i = 1; i < records.size(); i++) {
      try {
        areas.addAll(deserialize(records.get(i)));
      } catch (RuntimeException e) {
        if (i != records.size() - 1) {
          throw new StorageRuntimeException(
              "corrupted tombstone record " + i + " in " + fileName, e);
        }
        // the last append was interrupted, the delete it belongs to never returned
        LOGGER.warn("ignore incomplete last tombstone record in {}", fileName, e);
        needsRewrite = true;
      }
    }
    long snapshotChars = records.get(0).length();
    // A log was written by this version, which records only what may hide data of the table, so
    // it needs no normalization after loading; e.g. after it was evicted from the cache. Assume it
    // was restricted to the keys of the table at its current size, which is only a hint for when
    // to restrict it again.
    return new CachedTombstone(
        areas,
        isLog,
        isLog ? TableTombstones.rangeCount(areas) : UNKNOWN,
        true,
        isLog,
        snapshotChars,
        Math.max(0, content.length() - snapshotChars),
        needsRewrite);
  }

  public void close() {
    // do nothing
  }

  /** The size of a tombstone and how far it is normalized, taken by {@link #getState}. */
  public static final class State {
    private final CachedTombstone cached;
    private final long epoch;
    @Nullable private final Long version;
    final long ranges;
    final long keyNormalizedRanges;
    final long weight;

    private State(CachedTombstone cached, long epoch, @Nullable Long version) {
      this.cached = cached;
      this.epoch = epoch;
      this.version = version;
      this.ranges = TableTombstones.rangeCount(cached.areas);
      this.keyNormalizedRanges = cached.keyNormalizedRanges;
      this.weight = cached.getWeight();
    }
  }

  /** The tombstone of one table as seen by {@link #update}. */
  public static final class Mutation {
    private AreaSet<Long, String> areas;
    private boolean normalized;
    private long keyNormalizedRanges;
    private boolean rewrite = false;
    private final List<AreaSet<Long, String>> deltas = new ArrayList<>();

    private Mutation(CachedTombstone current) {
      this.areas = current.areas;
      this.normalized = current.normalized;
      this.keyNormalizedRanges = current.keyNormalizedRanges;
    }

    /** The current tombstone; read only, change it through this mutation. */
    public AreaSet<Long, String> areas() {
      return areas;
    }

    /**
     * Whether the tombstone has been restricted to the fields and key span of its table since it
     * was loaded (see {@link #markNormalized} and {@link #replace}).
     */
    public boolean isNormalized() {
      return normalized;
    }

    public void markNormalized() {
      normalized = true;
    }

    /**
     * The number of ranges right after the tombstone was last restricted to the keys of its table,
     * or {@link #UNKNOWN}.
     */
    public long keyNormalizedRanges() {
      return keyNormalizedRanges;
    }

    public void setKeyNormalizedRanges(long ranges) {
      keyNormalizedRanges = ranges;
    }

    /** Replace the whole tombstone by an equivalent normalized one and rewrite the file. */
    public void replace(AreaSet<Long, String> normalizedAreas) {
      areas = normalizedAreas;
      normalized = true;
      rewrite = true;
      deltas.clear();
    }

    /** Add deleted areas to the tombstone; persisted as one appended delta. */
    public void add(AreaSet<Long, String> delta) {
      if (delta.isEmpty()) {
        return;
      }
      areas.addAll(delta);
      if (!rewrite) {
        deltas.add(delta);
      }
    }
  }

  @VisibleForTesting
  static final class CachedTombstone implements CachePool.Cacheable {
    /**
     * Retained size of one range of a TreeRangeSet of Long (tree entry, range, two cuts, two boxed
     * longs): 143 bytes measured on a 64-bit JVM with compressed oops, rounded up.
     */
    @VisibleForTesting static final int RANGE_WEIGHT = 144;

    private static final int FIELD_WEIGHT = 128;

    private final AreaSet<Long, String> areas;
    private final boolean normalized;
    private final long keyNormalizedRanges;
    private final boolean persisted;
    private final boolean isLog;
    private final long snapshotChars;
    private final long logChars;
    private final boolean needsRewrite;
    private final int weight;

    CachedTombstone(
        AreaSet<Long, String> areas,
        boolean normalized,
        long keyNormalizedRanges,
        boolean persisted,
        boolean isLog,
        long snapshotChars,
        long logChars,
        boolean needsRewrite) {
      this.areas = areas;
      this.normalized = normalized;
      this.keyNormalizedRanges = keyNormalizedRanges;
      this.persisted = persisted;
      this.isLog = isLog;
      this.snapshotChars = snapshotChars;
      this.logChars = logChars;
      this.needsRewrite = needsRewrite;
      this.weight = estimateWeight(areas);
    }

    CachedTombstone with(
        AreaSet<Long, String> areas, boolean normalized, long keyNormalizedRanges) {
      return new CachedTombstone(
          areas,
          normalized,
          keyNormalizedRanges,
          persisted,
          isLog,
          snapshotChars,
          logChars,
          needsRewrite);
    }

    AreaSet<Long, String> getTombstone() {
      return areas;
    }

    /**
     * An estimate instead of the default deep size: walking a large tombstone with reflection on
     * every cache update costs about as much as serializing it.
     */
    private static int estimateWeight(AreaSet<Long, String> areas) {
      long ranges = TableTombstones.rangeCount(areas);
      long fields = areas.getFields().size() + areas.getSegments().size();
      long weight = 256 + ranges * RANGE_WEIGHT + fields * FIELD_WEIGHT;
      return (int) Math.min(Integer.MAX_VALUE, weight);
    }

    @Override
    public int getWeight() {
      return weight;
    }
  }
}
