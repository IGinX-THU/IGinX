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

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.BoolFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.Constants;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.Shared;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.StorageProperties;
import cn.edu.tsinghua.iginx.filesystem.test.DataViewGenerator;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.*;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;

/**
 * Drives one legacy parquet storage unit ({@link DataManager}) the way the IGinX executor does,
 * with deterministic control over when buffered rows become on-disk tables.
 */
final class LegacyParquetHarness implements AutoCloseable {

  final Path dir;
  private final long cacheCapacity;
  private final Duration writeBufferTimeout;
  private Shared shared;
  private DataManager manager;

  LegacyParquetHarness(Path dir, long cacheCapacity) throws IOException {
    // no background checkpoint: tables are created only by seal()
    this(dir, cacheCapacity, Duration.ofHours(1));
  }

  /**
   * @param writeBufferTimeout interval of the background checkpoint that flushes the write buffer
   */
  LegacyParquetHarness(Path dir, long cacheCapacity, Duration writeBufferTimeout)
      throws IOException {
    this.dir = dir;
    this.cacheCapacity = cacheCapacity;
    this.writeBufferTimeout = writeBufferTimeout;
    open();
  }

  static Path newDir(String name) {
    return Paths.get("target", "test", name + "-" + UUID.randomUUID()).toAbsolutePath();
  }

  private void open() throws IOException {
    StorageProperties props =
        StorageProperties.builder()
            .setWriteBufferTimeout(writeBufferTimeout)
            .setCacheCapacity(cacheCapacity)
            .build();
    shared = Shared.of(props);
    manager = new DataManager(shared, dir);
  }

  /** Close and reopen the unit with a fresh cache, as an IGinX restart does. */
  void reopen() throws Exception {
    closeManager();
    open();
  }

  DataManager manager() {
    return manager;
  }

  /** Close the unit, run the action on its files, and open it again. */
  void restart(IORunnable whileClosed) throws Exception {
    closeManager();
    whileClosed.run();
    open();
  }

  interface IORunnable {
    void run() throws IOException;
  }

  void insert(List<String> paths, List<Long> keys, BiFunction<String, Long, Object> value)
      throws PhysicalException {
    insert(paths, null, keys, value);
  }

  void insert(
      List<String> paths,
      List<Map<String, String>> tags,
      List<Long> keys,
      BiFunction<String, Long, Object> value)
      throws PhysicalException {
    List<Long> sorted = new ArrayList<>(new TreeSet<>(keys));
    List<DataType> types = new ArrayList<>();
    for (int i = 0; i < paths.size(); i++) {
      types.add(DataType.LONG);
    }
    List<Object[]> rows = new ArrayList<>();
    for (Long key : sorted) {
      Object[] row = new Object[paths.size()];
      for (int i = 0; i < paths.size(); i++) {
        row[i] = value.apply(paths.get(i), key);
      }
      rows.add(row);
    }
    DataView view = DataViewGenerator.genRowDataView(paths, tags, types, sorted, rows);
    manager.insert(view);
  }

  /** Archive the write buffer and wait until it is flushed into one on-disk table per field. */
  void seal() throws Exception {
    try (RowStream ignored = manager.aggregation(Collections.singletonList("*"), null, null)) {
      // DataManager.aggregation -> OneTierDB.count compacts and flushes the memtable queue
    }
  }

  void deleteKeys(List<String> patterns, Collection<Long> keys) throws PhysicalException {
    List<KeyRange> ranges = new ArrayList<>();
    for (Long key : new TreeSet<>(keys)) {
      ranges.add(new KeyRange(key, true, key, true));
    }
    manager.delete(patterns, ranges, null);
  }

  /** Delete the closed key ranges [from, to] given as pairs, of fields matching the tag filter. */
  void deleteRanges(List<String> patterns, @Nullable TagFilter tagFilter, long... bounds)
      throws PhysicalException {
    List<KeyRange> ranges = new ArrayList<>();
    for (int i = 0; i < bounds.length; i += 2) {
      ranges.add(new KeyRange(bounds[i], true, bounds[i + 1], true));
    }
    manager.delete(patterns, ranges, tagFilter);
  }

  void deleteAll(List<String> patterns) throws PhysicalException {
    manager.delete(patterns, null, null);
  }

  /** key -> (path -> value) of everything visible under the patterns. */
  SortedMap<Long, Map<String, Object>> query(List<String> patterns) throws Exception {
    return query(patterns, new BoolFilter(true));
  }

  /** key -> (path -> value) of what the unit returns under the patterns for the filter. */
  SortedMap<Long, Map<String, Object>> query(List<String> patterns, Filter filter)
      throws Exception {
    SortedMap<Long, Map<String, Object>> result = new TreeMap<>();
    try (RowStream stream = manager.project(patterns, null, filter)) {
      while (stream.hasNext()) {
        Row row = stream.next();
        Map<String, Object> values = new TreeMap<>();
        for (int i = 0; i < row.getValues().length; i++) {
          if (row.getValue(i) != null) {
            values.put(row.getName(i), row.getValue(i));
          }
        }
        if (!values.isEmpty()) {
          result.put(row.getKey(), values);
        }
      }
    }
    return result;
  }

  Path tableDir() {
    return dir.resolve(Constants.DIR_NAME_TABLE);
  }

  Path tombstoneDir() {
    return tableDir().resolve(Constants.DIR_NAME_TOMBSTONE);
  }

  List<Path> tableFiles() throws IOException {
    return list(tableDir(), Constants.SUFFIX_FILE_PARQUET);
  }

  List<Path> tombstoneFiles() throws IOException {
    return list(tombstoneDir(), Constants.SUFFIX_FILE_TOMBSTONE);
  }

  long tombstoneBytes() throws IOException {
    long total = 0;
    for (Path path : tombstoneFiles()) {
      total += Files.size(path);
    }
    return total;
  }

  private static List<Path> list(Path dir, String suffix) throws IOException {
    if (!Files.isDirectory(dir)) {
      return Collections.emptyList();
    }
    try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir, "*" + suffix)) {
      List<Path> result = new ArrayList<>();
      stream.forEach(result::add);
      result.sort(Comparator.naturalOrder());
      return result;
    }
  }

  private void closeManager() throws Exception {
    if (manager != null) {
      manager.close();
      manager = null;
    }
    if (shared != null) {
      shared.close();
      shared = null;
    }
  }

  @Override
  public void close() throws Exception {
    closeManager();
    deleteRecursively(dir);
  }

  static void deleteRecursively(Path dir) throws IOException {
    if (!Files.exists(dir)) {
      return;
    }
    try (Stream<Path> walk = Files.walk(dir)) {
      for (Path path : walk.sorted(Comparator.reverseOrder()).collect(Collectors.toList())) {
        Files.deleteIfExists(path);
      }
    }
  }
}
