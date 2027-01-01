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
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.filesystem.common.*;
import cn.edu.tsinghua.iginx.filesystem.format.arrow.ArrowFormatRowStream;
import cn.edu.tsinghua.iginx.filesystem.format.parquet.*;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.FileLsmConfig.Format;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.buffer.ArrowFields;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest.Manifest.*;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest.ManifestStore;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.collect.BoundType;
import com.google.common.collect.Range;
import java.io.*;
import java.nio.channels.Channels;
import java.nio.file.Path;
import java.util.*;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.ipc.ArrowFileWriter;
import org.apache.arrow.vector.types.pojo.Schema;
import shaded.iginx.org.apache.parquet.column.ParquetProperties.WriterVersion;
import shaded.iginx.org.apache.parquet.hadoop.metadata.BlockMetaData;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ParquetMetadata;
import shaded.iginx.org.apache.parquet.schema.MessageType;

public final class SegmentIO {
  private static final int PROJECTION_ROWS = 16 * 1024;
  private static final long PROJECTION_BYTES = 8L << 20;
  private static final int CELL_WEIGHT = 40; // key, reference and a boxed primitive
  private final ManifestStore store;
  private final Format format;
  private final boolean cached; // Arrow batches need no decoding, so do not cache them.
  // Segment names are immutable. Bound the cache by the number of column chunks, not just files.
  private final Cache<Path, ParquetMetadata> footers =
      Caffeine.newBuilder()
          .maximumWeight(4096)
          .weigher(
              (Path path, ParquetMetadata footer) ->
                  16
                      + footer.getBlocks().stream()
                          .mapToInt(block -> block.getColumns().size())
                          .sum())
          .build();
  private final Cache<Path, TsFileSegment.Index> indexes =
      Caffeine.newBuilder()
          .maximumWeight(4096)
          .weigher((Path path, TsFileSegment.Index index) -> 16 + index.chunks())
          .build();
  // Immutable small fixed-width projections, before applying version-specific deletions.
  private final Cache<String, Projection> points =
      Caffeine.newBuilder()
          .maximumWeight(PROJECTION_BYTES)
          .weigher((String path, Projection data) -> 384 + CELL_WEIGHT * data.keys.length)
          .build();

  private static final class Projection {
    final long[] keys;
    final Object[] values;

    Projection(long[] keys) {
      this.keys = keys;
      values = new Object[keys.length];
    }

    Projection(int rows, RowStream source) throws IOException {
      this(new long[rows]);
      try (RowStream input = source) {
        for (int i = 0; i < rows; i++) {
          if (Thread.currentThread().isInterrupted())
            throw new InterruptedIOException("Read interrupted");
          if (!input.hasNext()) throw new IOException("Truncated segment projection");
          Row row = input.next();
          keys[i] = row.getKey();
          if (i > 0 && keys[i] <= keys[i - 1]) throw new IOException("Invalid segment key order");
          values[i] = row.getValues()[0];
        }
        if (input.hasNext()) throw new IOException("Unexpected rows after segment projection");
      } catch (PhysicalException e) {
        throw new IOException(e);
      }
    }

    private int bound(long key, boolean after) {
      int index = Arrays.binarySearch(keys, key);
      return index < 0 ? -index - 1 : index + (after ? 1 : 0);
    }

    RowStream rows(Header header, Filter filter) {
      if (filter instanceof KeyFilter && ((KeyFilter) filter).getOp() == Op.E) {
        int index = Arrays.binarySearch(keys, ((KeyFilter) filter).getValue());
        if (index < 0) return RowStreams.empty(header);
        // The tombstone layer may null a returned cell. Never expose the cached array.
        Row row = new Row(header, keys[index], new Object[] {values[index]});
        return new Table(header, Collections.singletonList(row));
      }
      // The final filter still runs after merging. Skip keys outside its enclosing span.
      Range<Long> span = Filters.toRangeSet(filter).span();
      int begin =
          span.hasLowerBound()
              ? bound(span.lowerEndpoint(), span.lowerBoundType() == BoundType.OPEN)
              : 0;
      int end =
          span.hasUpperBound()
              ? bound(span.upperEndpoint(), span.upperBoundType() == BoundType.CLOSED)
              : keys.length;
      return new FileSystemRowStream() {
        private int i = begin;

        @Override
        public Header getHeader() {
          return header;
        }

        @Override
        public boolean hasNext() {
          return i < end;
        }

        @Override
        public Row next() {
          if (!hasNext()) throw new NoSuchElementException();
          return new Row(header, keys[i], new Object[] {values[i++]});
        }

        @Override
        public void close() {}
      };
    }
  }

  public void clearCache() {
    points.invalidateAll();
    footers.invalidateAll();
    indexes.invalidateAll();
  }

  public SegmentIO(ManifestStore store, Format format) {
    this.store = store;
    this.format = format;
    cached = format != Format.ARROW;
  }

  public Segment write(ManifestStore destination, long sequence, RowStream rows, long rowBound)
      throws IOException {
    Segment segment = new Segment();
    try (RowStream input = rows) {
      List<Field> physical = new ArrayList<>();
      for (Field field : input.getHeader().getFields()) {
        segment.columns.add(new Column(field));
        physical.add(new Field("c" + physical.size(), field.getType()));
      }
      // Single fixed-width runs are common merge inputs. Populate the existing
      // bounded projection cache from the validated stream, avoiding a second
      // decode. A partial, failed or overlapping run is never installed.
      Projection projection =
          cached
                  && physical.size() == 1
                  && physical.get(0).getType() != DataType.BINARY
                  && rowBound > 0
                  && rowBound <= PROJECTION_ROWS
              ? new Projection(new long[(int) rowBound])
              : null;
      segment.data =
          destination.stage(
              sequence,
              format.extension,
              file -> {
                try {
                  if (format == Format.ARROW) writeArrow(file, physical, input, segment);
                  else if (format == Format.TSFILE)
                    writeTsFile(file, physical, input, segment, projection);
                  else writeParquet(file, physical, input, segment, projection);
                } catch (PhysicalException e) {
                  throw new IOException(e);
                }
              });
      if (projection != null && projection.keys.length == segment.rows)
        points.put(segment.data.name + ":c0", projection);
      return segment;
    } catch (PhysicalException e) {
      throw new IOException(e);
    }
  }

  private static Row record(RowStream input, Segment segment)
      throws PhysicalException, IOException {
    Row row = input.next();
    if (segment.rows > 0 && row.getKey() <= segment.last)
      throw new IOException("Unordered FileLsm segment");
    segment.rows++;
    segment.first = Math.min(segment.first, row.getKey());
    segment.last = row.getKey();
    for (int i = 0; i < row.getValues().length; i++)
      if (row.getValues()[i] != null) segment.columns.get(i).count++;
    return row;
  }

  private static Row record(RowStream input, Segment segment, Projection projection)
      throws PhysicalException, IOException {
    Row row = record(input, segment);
    if (projection != null && segment.rows <= projection.keys.length) {
      int index = (int) segment.rows - 1;
      projection.keys[index] = row.getKey();
      projection.values[index] = row.getValues()[0];
    }
    return row;
  }

  private static void writeTsFile(
      OutputStream output,
      List<Field> fields,
      RowStream input,
      Segment segment,
      Projection projection)
      throws IOException, PhysicalException {
    TsFileSegment.Writer writer = new TsFileSegment.Writer(output, fields);
    while (input.hasNext()) writer.write(record(input, segment, projection));
    writer.finish();
  }

  private static void writeParquet(
      OutputStream output,
      List<Field> fields,
      RowStream input,
      Segment segment,
      Projection projection)
      throws IOException, PhysicalException {
    MessageType schema = ProjectUtils.toMessageType(new Header(Field.KEY, fields));
    try (IParquetWriter writer =
        new IParquetWriter.Builder(new SegmentOutput(output), schema)
            .withCompressionCodec("UNCOMPRESSED")
            // V2 delta-packs sorted integer keys without changing the compression codec.
            .withWriterVersion(WriterVersion.PARQUET_2_0)
            .withRowGroupSize(512 * 1024)
            .withMaxPaddingSize(0)
            .build()) {
      while (input.hasNext())
        writer.write(ProjectUtils.toRecord(record(input, segment, projection)));
    }
  }

  private static void writeArrow(
      OutputStream output, List<Field> fields, RowStream input, Segment segment)
      throws IOException, PhysicalException {
    List<org.apache.arrow.vector.types.pojo.Field> schema = new ArrayList<>();
    schema.add(ArrowFields.KEY);
    schema.addAll(ArrowFields.of(fields));
    try (RootAllocator allocator = new RootAllocator(256L << 20);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(schema), allocator);
        ArrowFileWriter writer = new ArrowFileWriter(root, null, Channels.newChannel(output))) {
      writer.start();
      while (input.hasNext()) {
        root.allocateNew();
        int n = 0;
        long first = 0, bytes = 0;
        while (n < 4096 && bytes < (8L << 20) && input.hasNext()) {
          Row row = record(input, segment);
          if (n == 0) first = row.getKey();
          ((BigIntVector) root.getVector(0)).setSafe(n, row.getKey());
          for (int i = 0; i < fields.size(); i++) {
            Object value = row.getValues()[i];
            FieldVector vector = root.getVector(i + 1);
            if (value == null) continue;
            bytes += value instanceof byte[] ? ((byte[]) value).length : 8;
            switch (fields.get(i).getType()) {
              case BOOLEAN:
                ((BitVector) vector).setSafe(n, (Boolean) value ? 1 : 0);
                break;
              case LONG:
                ((BigIntVector) vector).setSafe(n, (Long) value);
                break;
              case INTEGER:
                ((IntVector) vector).setSafe(n, (Integer) value);
                break;
              case FLOAT:
                ((Float4Vector) vector).setSafe(n, (Float) value);
                break;
              case DOUBLE:
                ((Float8Vector) vector).setSafe(n, (Double) value);
                break;
              case BINARY:
                ((VarBinaryVector) vector).setSafe(n, (byte[]) value);
                break;
              default:
                throw new IOException("Unsupported Arrow value " + fields.get(i));
            }
          }
          n++;
        }
        root.setRowCount(n);
        writer.writeBatch();
        segment.batches.add(new long[] {first, segment.last});
        root.clear();
      }
      writer.end();
    }
  }

  // Populate numeric projections while streaming a full, small run. Never retain
  // BINARY buffers or expose a partial projection after cancellation, pruning or failure.
  private final class Capture {
    private final long[] keys;
    private final Map<Integer, Projection> columns = new LinkedHashMap<>();
    private final List<String> names;
    private final String prefix;
    private int size;

    Capture(Segment segment, List<Field> fields, List<String> names) {
      keys = new long[(int) segment.rows];
      prefix = segment.data.name + ":";
      this.names = names;
      for (int i = 0; i < fields.size(); i++) {
        if (fields.get(i).getType() != DataType.BINARY
            && points.getIfPresent(prefix + names.get(i)) == null)
          columns.put(i, new Projection(keys));
      }
    }

    void append(long key, Object[] values) throws FileSystemException {
      if (size >= keys.length || (size > 0 && keys[size - 1] >= key))
        throw new FileSystemException("Invalid segment key order");
      keys[size] = key;
      columns.forEach((i, column) -> column.values[size] = values[i]);
      size++;
    }

    void finish() {
      if (size != keys.length) return;
      columns.forEach((i, column) -> points.asMap().putIfAbsent(prefix + names.get(i), column));
      columns.clear();
    }

    RowStream wrap(RowStream rows) {
      return new RowStream() {
        @Override
        public Header getHeader() throws PhysicalException {
          return rows.getHeader();
        }

        @Override
        public boolean hasNext() throws PhysicalException {
          if (rows.hasNext()) return true;
          finish();
          return false;
        }

        @Override
        public Row next() throws PhysicalException {
          Row row = rows.next();
          append(row.getKey(), row.getValues());
          return row;
        }

        @Override
        public void close() throws PhysicalException {
          rows.close();
        }
      };
    }
  }

  /** Avoid filling the cache with a succession of large runs that evict each other. */
  public boolean fitsCache(List<Segment> runs, int width) {
    if (!cached || width == 0) return false;
    long budget = PROJECTION_BYTES / width;
    for (Segment run : runs) {
      if (run.rows > budget / CELL_WEIGHT) return false;
      budget -= 384 + run.rows * CELL_WEIGHT;
    }
    return budget >= 0;
  }

  RowStream read(Segment s, List<Field> fields, Filter keyFilter, boolean fits) throws IOException {
    Header header = new Header(Field.KEY, fields);
    boolean small = s.rows <= PROJECTION_ROWS && s.data.size <= (4L << 20);
    if (cached
        && fields.size() == 1
        && fields.get(0).getType() != DataType.BINARY
        && (small || (fits && !Filters.isTrue(keyFilter)))) {
      int index = 0;
      while (index < s.columns.size() && !fields.get(0).equals(s.columns.get(index).field()))
        index++;
      if (index == s.columns.size()) throw new IOException("Unknown projection for " + s.data.name);
      String name = "c" + index;
      String key = s.data.name + ":" + name;
      // Read-only mounts must still check path containment and READ permission on a hit.
      Path file = store.cachedPath(s.data);
      try {
        Projection projected =
            points.get(
                key,
                ignored -> {
                  try {
                    Path source = file == null ? store.path(s.data) : file;
                    return new Projection(
                        (int) s.rows,
                        readRows(
                            source, header, Collections.singletonList(name), null, false, null));
                  } catch (IOException e) {
                    throw new UncheckedIOException(e);
                  }
                });
        return projected.rows(header, keyFilter);
      } catch (UncheckedIOException e) {
        throw e.getCause();
      }
    }
    Path file = store.path(s.data);
    List<String> names = new ArrayList<>();
    Map<Field, String> ids = new HashMap<>();
    for (int i = 0; i < s.columns.size(); i++) ids.put(s.columns.get(i).field(), "c" + i);
    for (Field field : fields) names.add(ids.get(field));
    if (format == Format.ARROW)
      return new ArrowFormatRowStream(
          file, header, names, Constants.KEY, Filters.toRangeSet(keyFilter), s.batches);
    Capture capture = fits && Filters.isTrue(keyFilter) ? new Capture(s, fields, names) : null;
    return readRows(
        file,
        header,
        names,
        keyFilter,
        true,
        capture == null || capture.columns.isEmpty() ? null : capture);
  }

  private RowStream readRows(
      Path file,
      Header header,
      List<String> names,
      Filter keyFilter,
      boolean pruneEmpty,
      Capture capture)
      throws IOException {
    if (format == Format.PARQUET)
      return readParquet(file, header, names, keyFilter, pruneEmpty, capture);
    TsFileSegment.Index index = indexes.getIfPresent(file);
    if (index == null) {
      index = new TsFileSegment.Index(file);
      indexes.put(file, index);
    }
    RowStream rows =
        TsFileSegment.read(file, index, header, names, Filters.toRangeSet(keyFilter), pruneEmpty);
    return capture == null ? rows : capture.wrap(rows);
  }

  // Null cells cannot override an older version. Keep groups with incomplete statistics.
  private static boolean allNull(BlockMetaData group, Set<String> names) {
    int matched = 0;
    for (ColumnChunkMetaData column : group.getColumns()) {
      if (!names.contains(column.getPath().toDotString())) continue;
      if (column.getStatistics() == null
          || !column.getStatistics().isNumNullsSet()
          || column.getStatistics().getNumNulls() != group.getRowCount()) return false;
      matched++;
    }
    return matched == names.size();
  }

  private RowStream readParquet(
      Path file,
      Header header,
      List<String> names,
      Filter keyFilter,
      boolean pruneEmpty,
      Capture capture)
      throws IOException {
    Set<String> columns = new HashSet<>(names);
    IParquetReader.Builder builder = IParquetReader.builder(file).project(columns);
    ParquetMetadata footer = footers.getIfPresent(file);
    if (footer == null) {
      footer = builder.footer();
      footers.put(file, footer);
    }
    // Point caches validate every physical key, including rows with null values.
    if (pruneEmpty && footer.getBlocks().size() > 1) {
      List<BlockMetaData> groups = new ArrayList<>();
      for (BlockMetaData group : footer.getBlocks())
        if (!allNull(group, columns)) groups.add(group);
      if (groups.isEmpty()) return RowStreams.empty(header);
      if (groups.size() != footer.getBlocks().size()) {
        footer = new ParquetMetadata(footer.getFileMetaData(), groups);
      }
    }
    if (!Filters.isTrue(keyFilter)) builder.filter(keyFilter);
    IParquetReader reader = builder.build(footer);
    MessageType schema = reader.getSchema();
    int[] mapping = new int[schema.getFieldCount()];
    for (int i = 0; i < mapping.length; i++) mapping[i] = names.indexOf(schema.getFieldName(i));
    return new FileSystemRowStream() {
      IRecord pending;

      @Override
      public Header getHeader() {
        return header;
      }

      @Override
      public boolean hasNext() throws FileSystemException {
        try {
          if (pending == null) pending = reader.read();
          if (pending == null && capture != null) capture.finish();
          return pending != null;
        } catch (IOException e) {
          throw new FileSystemException(e);
        }
      }

      @Override
      public Row next() throws FileSystemException {
        if (!hasNext()) throw new NoSuchElementException();
        Object[] cells = new Object[names.size()];
        Long key = null;
        for (Map.Entry<Integer, Object> e : pending) {
          int output = mapping[e.getKey()];
          if (output < 0) key = (Long) e.getValue();
          else cells[output] = e.getValue();
        }
        pending = null;
        if (key == null) throw new FileSystemException("Missing Key in " + file);
        if (capture != null) capture.append(key, cells);
        return new Row(header, key, cells);
      }

      @Override
      public void close() throws FileSystemException {
        try {
          reader.close();
        } catch (IOException e) {
          throw new FileSystemException(e);
        }
      }
    };
  }
}
