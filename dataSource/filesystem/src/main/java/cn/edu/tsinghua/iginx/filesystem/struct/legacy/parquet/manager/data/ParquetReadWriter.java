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

import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.filesystem.format.parquet.IParquetReader;
import cn.edu.tsinghua.iginx.filesystem.format.parquet.IParquetWriter;
import cn.edu.tsinghua.iginx.filesystem.format.parquet.IRecord;
import cn.edu.tsinghua.iginx.filesystem.format.parquet.ProjectUtils;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.lsm.api.ReadWriter;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.lsm.api.TableMeta;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.lsm.table.DeletedTableMeta;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.util.AreaSet;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.util.iterator.AreaFilterScanner;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.util.iterator.IteratorScanner;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.util.iterator.Scanner;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.CachePool;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.Constants;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.Shared;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.exception.StorageException;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.exception.StorageRuntimeException;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import java.io.IOException;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ColumnPath;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ParquetMetadata;
import shaded.iginx.org.apache.parquet.schema.MessageType;
import shaded.iginx.org.apache.parquet.schema.Type;

public class ParquetReadWriter implements ReadWriter {

  private static final Logger LOGGER = LoggerFactory.getLogger(ParquetReadWriter.class);

  private static final String KEYS_CACHE_SUFFIX = "#keys";

  /**
   * Keys of tables up to this many rows may be read for deletions, whatever the cache capacity;
   * larger tables only if their keys take at most 1/8 of the cache.
   */
  private static final long MIN_INDEXED_ROWS = 4 * 1024;

  private final Shared shared;

  private final Path dir;

  private final TombstoneStorage tombstoneStorage;

  public ParquetReadWriter(Shared shared, Path dir) {
    this.shared = shared;
    this.dir = dir;
    this.tombstoneStorage = new TombstoneStorage(shared, dir.resolve(Constants.DIR_NAME_TOMBSTONE));
    cleanTempFiles();
  }

  private void cleanTempFiles() {
    try (DirectoryStream<Path> stream =
        Files.newDirectoryStream(dir, path -> path.endsWith(Constants.SUFFIX_FILE_TEMP))) {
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

  @Override
  public String getName() {
    return dir.toString();
  }

  @Override
  public void flush(
      String tableName, TableMeta meta, Scanner<Long, Scanner<String, Object>> scanner)
      throws IOException {
    Path path = getPath(tableName);
    Path tempPath = dir.resolve(tableName + Constants.SUFFIX_FILE_TEMP);
    Files.createDirectories(path.getParent());

    LOGGER.debug("flushing into {}", tempPath);

    MessageType parquetSchema = getMessageType(meta.getSchema());
    int maxBufferSize = shared.getStorageProperties().getParquetOutputBufferMaxSize();
    IParquetWriter.Builder builder = IParquetWriter.builder(tempPath, parquetSchema, maxBufferSize);
    builder.withRowGroupSize(shared.getStorageProperties().getParquetRowGroupSize());
    builder.withPageSize((int) shared.getStorageProperties().getParquetPageSize());
    builder.withCompressionCodec(shared.getStorageProperties().getParquetCompression());

    try (IParquetWriter writer = builder.build()) {
      while (scanner.iterate()) {
        IRecord record = new IRecord();
        record.add(parquetSchema.getFieldIndex(Constants.KEY_FIELD_NAME), scanner.key());
        Scanner<String, Object> values = scanner.value();
        while (values.iterate()) {
          record.add(parquetSchema.getFieldIndex(values.key()), values.value());
        }
        record.sort();
        writer.write(record);
      }
      ParquetMetadata parquetMeta = writer.flush();
      ParquetTableMeta tableMeta = ParquetTableMeta.of(parquetMeta);
      setParquetTableMeta(path.toString(), tableMeta);
    } catch (Exception e) {
      throw new IOException("failed to write " + path, e);
    }

    LOGGER.debug("rename temp file to {}", path);
    if (Files.exists(path)) {
      LOGGER.warn("file {} already exists, will be replaced", path);
    }
    Files.move(tempPath, path, StandardCopyOption.REPLACE_EXISTING);
    shared.getCachePool().asMap().remove(getKeysCacheName(path));
  }

  private static MessageType getMessageType(Map<String, DataType> schema) {
    List<Type> fields = new ArrayList<>();
    fields.add(
        ProjectUtils.getParquetType(
            Constants.KEY_FIELD_NAME, DataType.LONG, Type.Repetition.REQUIRED));
    for (Map.Entry<String, DataType> entry : schema.entrySet()) {
      String name = entry.getKey();
      DataType type = entry.getValue();
      fields.add(ProjectUtils.getParquetType(name, type, Type.Repetition.OPTIONAL));
    }
    MessageType parquetSchema = new MessageType(Constants.RECORD_FIELD_NAME, fields);
    return parquetSchema;
  }

  @Override
  public TableMeta readMeta(String tableName) {
    Path path = getPath(tableName);
    ParquetTableMeta tableMeta = getParquetTableMeta(path.toString());
    AreaSet<Long, String> tombstone = tombstoneStorage.get(tableName);
    if (tombstone == null || tombstone.isEmpty()) {
      return tableMeta;
    }
    return new DeletedTableMeta(tableMeta, tombstone);
  }

  private void setParquetTableMeta(String fileName, ParquetTableMeta tableMeta) {
    shared.getCachePool().asMap().put(fileName, tableMeta);
  }

  private ParquetTableMeta getParquetTableMeta(String fileName) {
    CachePool.Cacheable cacheable =
        shared.getCachePool().asMap().computeIfAbsent(fileName, this::doReadMeta);
    if (!(cacheable instanceof TableMeta)) {
      throw new StorageRuntimeException("invalid cacheable type: " + cacheable.getClass());
    }
    return (ParquetTableMeta) cacheable;
  }

  private ParquetTableMeta doReadMeta(String fileName) {
    Path path = Paths.get(fileName);

    try (IParquetReader reader = IParquetReader.builder(path).build()) {
      ParquetMetadata meta = reader.getMeta();
      return ParquetTableMeta.of(meta);
    } catch (Exception e) {
      throw new StorageRuntimeException(e);
    }
  }

  @Override
  public Scanner<Long, Scanner<String, Object>> scanData(
      String name, Set<String> fields, RangeSet<Long> ranges, Filter predicate) throws IOException {
    Path path = getPath(name);

    Filter rangeFilter = FilterRangeUtils.filterOf(ranges);

    Filter unionFilter;
    if (predicate == null) {
      unionFilter = rangeFilter;
    } else {
      unionFilter = new AndFilter(Arrays.asList(rangeFilter, predicate));
    }

    IParquetReader.Builder builder = IParquetReader.builder(path);
    builder.project(fields);
    builder.filter(unionFilter);

    ParquetTableMeta parquetTableMeta = getParquetTableMeta(path.toString());
    IParquetReader reader = builder.build(parquetTableMeta.getMeta());

    Scanner<Long, Scanner<String, Object>> scanner = new ParquetScanner(reader);

    AreaSet<Long, String> tombstone = tombstoneStorage.get(name);
    if (tombstone == null || tombstone.isEmpty()) {
      return scanner;
    }
    return new AreaFilterScanner<>(scanner, tombstone);
  }

  /**
   * Record deleted areas in the tombstone of a table. Only the part that hides data of the table is
   * recorded (see {@link TableTombstones}); the change is appended to the tombstone file. Nothing
   * is recorded for a table without data file, so no tombstone is left without its table.
   *
   * @return true if no data of the table is visible any more
   */
  @Override
  public boolean delete(String name, AreaSet<Long, String> areas, @Nullable Object prepared)
      throws IOException {
    Path path = getPath(name);
    List<Object> identity = fileIdentity(path);
    if (identity == null) {
      LOGGER.warn("table {} not found in {}, nothing to delete", name, dir);
      return false;
    }
    PreparedDelete preparedDelete =
        prepared instanceof PreparedDelete ? (PreparedDelete) prepared : null;
    if (preparedDelete == null || !preparedDelete.fileIdentity.equals(identity)) {
      // not prepared, or the file was replaced since (e.g. the unit was cleared and refilled)
      preparedDelete = prepare(name, areas, true);
      if (preparedDelete == null) {
        return false;
      }
    }
    TableTombstones.Shape shape = preparedDelete.shape;
    if (shape.keys == null && preparedDelete.keysWorthUsing) {
      long[] keys = getCachedKeys(path);
      if (keys == null && preparedDelete.keysDeferred) {
        keys = getKeys(path, preparedDelete.meta);
      }
      if (keys != null) {
        shape = shape.withKeys(keys);
      }
    }
    TableTombstones.Shape finalShape = shape;
    return tombstoneStorage.update(
        name,
        preparedDelete.pinned ? preparedDelete.state : null,
        mutation -> TableTombstones.delete(mutation, areas, finalShape));
  }

  /**
   * Read what deleting the areas from the tables needs: their metadata, tombstones, and keys where
   * the tombstones would grow large without them. The keys are kept in the result, so that they are
   * not read again if they leave the cache before the deletion. At most the cache capacity of keys
   * is kept; keys beyond that are read during the deletion.
   */
  @Override
  public Map<String, Object> prepareDelete(Collection<String> names, AreaSet<Long, String> areas) {
    Map<String, Object> result = new HashMap<>();
    long budget = shared.getStorageProperties().getCacheCapacity();
    for (String name : names) {
      try {
        PreparedDelete prepared = prepare(name, areas, budget > 0);
        if (prepared != null) {
          result.put(name, prepared);
          if (prepared.shape.keys != null) {
            budget -= (long) prepared.shape.keys.length * Long.BYTES;
          }
          if (budget > 0) {
            prepared.pinned = true;
            budget -= prepared.state.weight;
          }
        }
      } catch (RuntimeException e) {
        LOGGER.debug("failed to prepare deletion of table {}", name, e);
      }
    }
    return result;
  }

  @Nullable
  private PreparedDelete prepare(String name, AreaSet<Long, String> areas, boolean mayReadKeys) {
    Path path = getPath(name);
    // before anything is read from the file, so that a replaced file never matches what was read
    List<Object> identity = fileIdentity(path);
    if (identity == null) {
      return null;
    }
    ParquetTableMeta meta = getParquetTableMeta(path.toString());
    TombstoneStorage.State state = tombstoneStorage.getState(name);
    Set<String> fields = meta.getSchema().keySet();
    Range<Long> span = meta.getKeyRange();
    if (span.isEmpty() && meta.getRowCount() > 0) {
      span = Range.all(); // no key statistics
    }
    long rowCount = meta.getRowCount();
    boolean keysWorthUsing =
        rowCount <= maxIndexedRows() && TableTombstones.deletesKeys(areas, fields);
    long[] keys = null;
    boolean keysDeferred = false;
    if (keysWorthUsing) {
      keys = getCachedKeys(path);
      if (keys == null
          && TableTombstones.wantsKeys(
              rowCount,
              state.ranges,
              state.keyNormalizedRanges,
              TableTombstones.newRanges(areas, fields, span))) {
        if (mayReadKeys) {
          keys = getKeys(path, meta);
        } else {
          keysDeferred = true;
        }
      }
    }
    return new PreparedDelete(
        identity,
        meta,
        state,
        new TableTombstones.Shape(fields, span, rowCount, keys),
        keysWorthUsing,
        keysDeferred);
  }

  /** What {@link #prepareDelete} found out about a table. */
  private static final class PreparedDelete {
    /** Identifies the file the rest was read from, see {@link #fileIdentity}. */
    final List<Object> fileIdentity;

    final ParquetTableMeta meta;
    final TombstoneStorage.State state;

    /** Whether the deletion may continue from the state if the tombstone left the cache. */
    boolean pinned = false;

    final TableTombstones.Shape shape;
    /** Whether the deletion may use the keys of the table if they are cached. */
    final boolean keysWorthUsing;

    /** Whether the deletion needs the keys, but they were not read to bound memory. */
    final boolean keysDeferred;

    PreparedDelete(
        List<Object> fileIdentity,
        ParquetTableMeta meta,
        TombstoneStorage.State state,
        TableTombstones.Shape shape,
        boolean keysWorthUsing,
        boolean keysDeferred) {
      this.fileIdentity = fileIdentity;
      this.meta = meta;
      this.state = state;
      this.shape = shape;
      this.keysWorthUsing = keysWorthUsing;
      this.keysDeferred = keysDeferred;
    }
  }

  /**
   * What tells a table file from a later file of the same name: file key (inode, if the platform
   * has one), creation and modification time, and size; null if there is no such file.
   */
  @Nullable
  private static List<Object> fileIdentity(Path path) {
    try {
      BasicFileAttributes attributes = Files.readAttributes(path, BasicFileAttributes.class);
      return Arrays.asList(
          attributes.fileKey(),
          attributes.creationTime(),
          attributes.lastModifiedTime(),
          attributes.size());
    } catch (NoSuchFileException e) {
      return null;
    } catch (IOException e) {
      throw new StorageRuntimeException("failed to read attributes of " + path, e);
    }
  }

  @VisibleForTesting
  long maxIndexedRows() {
    if (maxIndexedRowsForTest >= 0) {
      return maxIndexedRowsForTest;
    }
    long capacity = shared.getStorageProperties().getCacheCapacity();
    return Math.max(MIN_INDEXED_ROWS, capacity / 8 / Long.BYTES);
  }

  /**
   * Test only: tables above this many rows never get their keys read, in all instances; negative
   * for the limit derived from the cache capacity.
   */
  @VisibleForTesting static volatile long maxIndexedRowsForTest = -1;

  @Nullable
  private long[] getCachedKeys(Path path) {
    CachePool.Cacheable cacheable = shared.getCachePool().asMap().get(getKeysCacheName(path));
    return cacheable instanceof CachedKeys ? ((CachedKeys) cacheable).keys : null;
  }

  /** The sorted keys of a table, from the cache or read from the file. */
  private long[] getKeys(Path path, ParquetTableMeta meta) {
    CachePool.Cacheable cacheable =
        shared
            .getCachePool()
            .asMap()
            .computeIfAbsent(getKeysCacheName(path), name -> new CachedKeys(readKeys(path, meta)));
    if (!(cacheable instanceof CachedKeys)) {
      throw new StorageRuntimeException("invalid cacheable type: " + cacheable.getClass());
    }
    return ((CachedKeys) cacheable).keys;
  }

  /** Test only: how many times keys were read from a table file, by all instances. */
  @VisibleForTesting static final AtomicLong keysReads = new AtomicLong();

  private static long[] readKeys(Path path, ParquetTableMeta meta) {
    keysReads.incrementAndGet();
    long[] keys = new long[Math.toIntExact(meta.getRowCount())];
    int size = 0;
    try (IParquetReader reader =
        IParquetReader.builder(path).project(Collections.emptySet()).build(meta.getMeta())) {
      int keyIndex = reader.getSchema().getFieldIndex(Constants.KEY_FIELD_NAME);
      IRecord record;
      while ((record = reader.read()) != null) {
        for (Map.Entry<Integer, Object> entry : record) {
          if (entry.getKey() == keyIndex) {
            if (size == keys.length) {
              keys = Arrays.copyOf(keys, Math.max(16, size * 2));
            }
            keys[size++] = (Long) entry.getValue();
          }
        }
      }
    } catch (Exception e) {
      throw new StorageRuntimeException("failed to read keys of " + path, e);
    }
    keys = Arrays.copyOf(keys, size);
    Arrays.sort(keys);
    int distinct = 0;
    for (int i = 0; i < keys.length; i++) {
      if (i == 0 || keys[i] != keys[i - 1]) {
        keys[distinct++] = keys[i];
      }
    }
    return distinct == keys.length ? keys : Arrays.copyOf(keys, distinct);
  }

  private static String getKeysCacheName(Path path) {
    return path + KEYS_CACHE_SUFFIX;
  }

  /**
   * Delete a table: its data file, then its tombstone. If the tombstone cannot be deleted (e.g. a
   * crash in between), {@link #reload} deletes it later, and its name is not given to a new table
   * before (see {@link #reservedNames}). The other order could bring deleted rows back if the data
   * file survived its tombstone.
   */
  @Override
  public void delete(String name) {
    Path path = getPath(name);
    try {
      Files.deleteIfExists(path);
      shared.getCachePool().asMap().remove(path.toString());
      shared.getCachePool().asMap().remove(getKeysCacheName(path));
      tombstoneStorage.removeTable(name);
    } catch (IOException e) {
      throw new StorageRuntimeException(e);
    }
  }

  @Override
  public Iterable<String> reload() throws IOException {
    Set<String> names = new TreeSet<>();
    try (DirectoryStream<Path> stream =
        Files.newDirectoryStream(dir, "*" + Constants.SUFFIX_FILE_PARQUET)) {
      for (Path path : stream) {
        shared.getCachePool().asMap().remove(path.toString());
        shared.getCachePool().asMap().remove(getKeysCacheName(path));
        String fileName = path.getFileName().toString();
        String tableName = getTableName(fileName);
        names.add(tableName);
      }
    } catch (NoSuchFileException ignored) {
      LOGGER.debug("dir {} not existed.", dir);
    }
    tombstoneStorage.reload();
    tombstoneStorage.removeOrphans(names);
    return names;
  }

  /** Tables names of tombstones left on disk, see {@link TombstoneStorage#tableNames}. */
  @Override
  public Iterable<String> reservedNames() throws IOException {
    return tombstoneStorage.tableNames();
  }

  private Path getPath(String name) {
    Path path = dir.resolve(name + Constants.SUFFIX_FILE_PARQUET);
    return path;
  }

  private static String getTableName(String fileName) {
    return fileName.substring(0, fileName.length() - Constants.SUFFIX_FILE_PARQUET.length());
  }

  @Override
  public void clear() throws IOException {
    LOGGER.info("clearing data of {}", dir);
    try {
      try (DirectoryStream<Path> stream =
          Files.newDirectoryStream(dir, "*" + Constants.SUFFIX_FILE_PARQUET)) {
        for (Path path : stream) {
          Files.deleteIfExists(path);
          String fileName = path.toString();
          shared.getCachePool().asMap().remove(fileName);
          shared.getCachePool().asMap().remove(getKeysCacheName(path));
        }
      }
      try (DirectoryStream<Path> stream =
          Files.newDirectoryStream(dir, "*" + Constants.SUFFIX_FILE_TEMP)) {
        for (Path path : stream) {
          Files.deleteIfExists(path);
        }
      }
      tombstoneStorage.clear();
      Files.deleteIfExists(dir);
    } catch (NoSuchFileException e) {
      LOGGER.trace("Not a directory to clear: {}", dir);
    } catch (DirectoryNotEmptyException e) {
      LOGGER.warn("directory not empty to clear: {}", dir);
    }
  }

  private static class CachedKeys implements CachePool.Cacheable {
    private final long[] keys;

    CachedKeys(long[] keys) {
      this.keys = keys;
    }

    @Override
    public int getWeight() {
      return (int) Math.min(Integer.MAX_VALUE, 64L + (long) keys.length * Long.BYTES);
    }
  }

  private static class ParquetScanner implements Scanner<Long, Scanner<String, Object>> {
    private final IParquetReader reader;
    private Long key;
    private Scanner<String, Object> rowScanner;

    public ParquetScanner(IParquetReader reader) {
      this.reader = reader;
    }

    @Override
    public Long key() throws NoSuchElementException {
      if (key == null) {
        throw new NoSuchElementException();
      }
      return key;
    }

    @Override
    public Scanner<String, Object> value() throws NoSuchElementException {
      if (rowScanner == null) {
        throw new NoSuchElementException();
      }
      return rowScanner;
    }

    @Override
    public boolean iterate() throws StorageException {
      try {
        IRecord record = reader.read();
        if (record == null) {
          key = null;
          rowScanner = null;
          return false;
        }
        Map<String, Object> map = new HashMap<>();
        MessageType parquetSchema = reader.getSchema();
        int keyIndex = parquetSchema.getFieldIndex(Constants.KEY_FIELD_NAME);
        for (Map.Entry<Integer, Object> entry : record) {
          int index = entry.getKey();
          Object value = entry.getValue();
          if (index == keyIndex) {
            key = (Long) value;
          } else {
            map.put(parquetSchema.getType(index).getName(), value);
          }
        }
        rowScanner = new IteratorScanner<>(map.entrySet().iterator());
        return true;
      } catch (Exception e) {
        throw new StorageException("failed to read", e);
      }
    }

    @Override
    public void close() throws StorageException {
      try {
        reader.close();
      } catch (Exception e) {
        throw new StorageException("failed to close", e);
      }
    }
  }

  private static class ParquetTableMeta implements TableMeta, CachePool.Cacheable {
    private final Map<String, DataType> schemaDst;
    private final Map<String, Range<Long>> rangeMap;
    private final Map<String, Long> countMap;
    private final ParquetMetadata meta;
    private final Range<Long> keyRange;
    private final long rowCount;

    public static ParquetTableMeta of(ParquetMetadata meta) {
      Map<String, DataType> schemaDst = new HashMap<>();
      Map<String, Range<Long>> rangeMap = new HashMap<>();
      Map<String, Long> countMap = new HashMap<>();
      MessageType parquetSchema = meta.getFileMetaData().getSchema();

      Range<Long> ranges = IParquetReader.getRangeOf(meta);

      for (int i = 0; i < parquetSchema.getFieldCount(); i++) {
        Type type = parquetSchema.getType(i);
        if (type.getName().equals(Constants.KEY_FIELD_NAME)) {
          continue;
        }
        DataType iginxType = IParquetReader.toIginxType(type.asPrimitiveType());
        schemaDst.put(type.getName(), iginxType);
        rangeMap.put(type.getName(), ranges);
      }

      Map<ColumnPath, Long> columnPathMap = IParquetReader.getCountsOf(meta);
      columnPathMap.forEach(
          (columnPath, count) -> {
            String[] columnPathArray = columnPath.toArray();
            if (columnPathArray.length != 1) {
              throw new IllegalStateException("invalid column path: " + columnPath);
            }
            String name = columnPath.toArray()[0];
            countMap.put(name, count);
          });

      return new ParquetTableMeta(schemaDst, rangeMap, countMap, meta);
    }

    ParquetTableMeta(
        Map<String, DataType> schemaDst,
        Map<String, Range<Long>> rangeMap,
        Map<String, Long> countMap,
        ParquetMetadata meta) {
      this.schemaDst = schemaDst;
      this.rangeMap = rangeMap;
      this.countMap = countMap;
      this.meta = meta;
      this.keyRange = IParquetReader.getRangeOf(meta);
      this.rowCount = IParquetReader.getRowCountOf(meta);
    }

    /** The closed range from the smallest to the largest key, empty if unknown. */
    public Range<Long> getKeyRange() {
      return keyRange;
    }

    public long getRowCount() {
      return rowCount;
    }

    @Override
    public Map<String, DataType> getSchema() {
      return schemaDst;
    }

    @Override
    public Range<Long> getRange(String field) {
      if (!schemaDst.containsKey(field)) {
        throw new NoSuchElementException();
      }
      return rangeMap.get(field);
    }

    @Nullable
    @Override
    public Long getValueCount(String field) {
      if (!schemaDst.containsKey(field)) {
        throw new NoSuchElementException();
      }
      return countMap.get(field);
    }

    public ParquetMetadata getMeta() {
      return meta;
    }
  }
}
