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
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.buffer.MemTable;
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
import java.util.concurrent.ConcurrentHashMap;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.ipc.ArrowFileWriter;
import org.apache.arrow.vector.types.pojo.Schema;
import shaded.iginx.org.apache.parquet.hadoop.metadata.BlockMetaData;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ParquetMetadata;
import shaded.iginx.org.apache.parquet.schema.MessageType;

public final class SegmentIO {
  private static final int PROJECTION_ROWS = 16 * 1024;
  private static final long PROJECTION_BYTES = 8L << 20;
  private static final int CELL_WEIGHT = 40; // key, reference and a boxed primitive
  private static final int ARROW_BATCH_ROWS = 4096;
  private static final long ARROW_BATCH_BYTES = 8L << 20;
  private final ManifestStore store;
  private final Format format;
  private final boolean cached; // Arrow batches need no decoding, so do not cache them.
  private final FooterCache footers = new FooterCache();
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
    footers.clear();
  }

  /** Streams that are still open can be read to their end. */
  public void close() {
    footers.close();
  }

  /** Where each column is in a segment. Deletes change neither the columns nor the data file. */
  Map<Field, Integer> positions(Segment s) throws IOException {
    return footers.get(
        "columns of " + s.data.name,
        () -> {
          Map<Field, Integer> positions = new HashMap<>();
          for (int i = 0; i < s.columns.size(); i++) positions.put(s.columns.get(i).field(), i);
          return positions;
        },
        positions -> {
          long bytes = 128;
          for (Field field : positions.keySet())
            bytes += field.getTags().isEmpty() ? 96 : 144 + 2L * field.getFullName().length();
          return bytes;
        });
  }

  /** The wanted columns that have a value in the segment, in the order of the segment. */
  public List<Field> liveFields(Segment s, Collection<Field> wanted) throws IOException {
    Map<Field, Integer> positions = positions(s);
    Map<Integer, Field> live = new TreeMap<>();
    for (Field field : wanted) {
      Integer position = positions.get(field);
      if (position != null && s.columns.get(position).count > 0) live.put(position, field);
    }
    return new ArrayList<>(live.values());
  }

  public SegmentIO(ManifestStore store, Format format) {
    this.store = store;
    this.format = format;
    cached = format != Format.ARROW;
  }

  private static final Set<Format> WARMED = ConcurrentHashMap.newKeySet();

  /**
   * The first segments a process writes pay for loading and interpreting the writer of their
   * format, and inserts wait for them. Writes a few segments to nowhere in the background instead,
   * once per format. Set the system property {@code iginx.filelsm.warmup} to false to do without.
   */
  public static void warmUp(Format format) {
    if (Runtime.getRuntime().availableProcessors() < 2
        || "false".equalsIgnoreCase(System.getProperty("iginx.filelsm.warmup"))
        || !WARMED.add(format)) return;
    Thread thread = new Thread(() -> writeSamples(format), "FileLsm warm-up");
    thread.setDaemon(true);
    thread.start();
  }

  private static void writeSamples(Format format) {
    try {
      List<Field> fields =
          Arrays.asList(
              new Field("c0", DataType.DOUBLE),
              new Field("c1", DataType.LONG),
              new Field("c2", DataType.INTEGER),
              new Field("c3", DataType.FLOAT),
              new Field("c4", DataType.BOOLEAN),
              new Field("c5", DataType.BINARY));
      Header header = new Header(Field.KEY, fields);
      byte[][] names = {{'a'}, {'b', 'c'}, {'d', 'e', 'f'}, {'g'}};
      OutputStream nowhere =
          new OutputStream() {
            @Override
            public void write(int b) {}

            @Override
            public void write(byte[] bytes, int offset, int length) {}
          };
      final int rows = 20000;
      for (int round = 0; round < 6; round++) {
        final int shift = round;
        long[] keys = new long[rows];
        double[] c0 = new double[rows];
        long[] c1 = new long[rows];
        int[] c2 = new int[rows];
        float[] c3 = new float[rows];
        boolean[] c4 = new boolean[rows], has = new boolean[rows];
        byte[][] c5 = new byte[rows][];
        for (int n = 0; n < rows; n++) {
          keys[n] = n;
          c0[n] = (n + shift) % 97 / 10.0;
          c1[n] = n * 7L + shift;
          c2[n] = n % 5;
          c3[n] = n % 13;
          c4[n] = n % 3 == 0;
          if (has[n] = n % 11 != 0) c5[n] = names[n / 300 % names.length];
        }
        MemTable.Columns columns =
            new MemTable.Columns(
                rows,
                keys,
                fields,
                new Object[] {c0, c1, c2, c3, c4, c5},
                new boolean[][] {null, null, null, null, null, has});
        Segment segment = new Segment();
        for (Field field : fields) segment.columns.add(new Column(field));
        if (round % 2 == 1 && format != Format.TSFILE) {
          // The way a flush writes.
          if (format == Format.ARROW) writeArrow(nowhere, fields, columns, segment);
          else writeParquet(nowhere, fields, columns);
          continue;
        }
        // The way a merge writes, and the only way TsFile is written.
        RowStream stream =
            new FileSystemRowStream() {
              private int i;

              @Override
              public Header getHeader() {
                return header;
              }

              @Override
              public boolean hasNext() {
                return i < rows;
              }

              @Override
              public Row next() {
                int n = i++;
                return new Row(
                    header,
                    keys[n],
                    new Object[] {c0[n], c1[n], c2[n], c3[n], c4[n], has[n] ? c5[n] : null});
              }

              @Override
              public void close() {}
            };
        if (format == Format.ARROW) writeArrow(nowhere, fields, stream, segment);
        else if (format == Format.TSFILE) writeTsFile(nowhere, fields, stream, segment, null);
        else writeParquet(nowhere, fields, stream, segment, null);
      }
    } catch (Throwable ignored) {
      // Only a head start. The write of a real segment reports any problem.
    }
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
                  // A buffer that keeps columns hands them over as they are. TsFile takes rows.
                  MemTable.Columns columns =
                      format != Format.TSFILE
                              && projection == null
                              && input instanceof MemTable.ColumnRows
                          ? ((MemTable.ColumnRows) input).columns()
                          : null;
                  if (columns != null && columns.rows > 0) {
                    record(columns, segment);
                    if (format == Format.ARROW) writeArrow(file, physical, columns, segment);
                    else writeParquet(file, physical, columns);
                  } else if (format == Format.ARROW) writeArrow(file, physical, input, segment);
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

  /** What {@link #record(RowStream, Segment)} notes row by row, for rows held as columns. */
  private static void record(MemTable.Columns columns, Segment segment) throws IOException {
    int rows = columns.rows;
    long[] keys = columns.keys;
    for (int r = 1; r < rows; r++)
      if (keys[r] <= keys[r - 1]) throw new IOException("Unordered FileLsm segment");
    segment.rows = rows;
    segment.first = keys[0];
    segment.last = keys[rows - 1];
    for (int i = 0; i < segment.columns.size(); i++) {
      boolean[] has = columns.present[i];
      long count = rows;
      if (has != null) {
        count = 0;
        for (int r = 0; r < rows; r++) if (has[r]) count++;
      }
      segment.columns.get(i).count = count;
    }
  }

  private static PagedParquetWriter parquetWriter(OutputStream output, List<Field> fields)
      throws IOException {
    MessageType schema = ProjectUtils.toMessageType(new Header(Field.KEY, fields));
    return new IParquetWriter.Builder(new SegmentOutput(output), schema)
        .withMaxPaddingSize(0)
        .buildForPages(fields);
  }

  private static void writeParquet(
      OutputStream output,
      List<Field> fields,
      RowStream input,
      Segment segment,
      Projection projection)
      throws IOException, PhysicalException {
    try (PagedParquetWriter writer = parquetWriter(output, fields)) {
      while (input.hasNext()) writer.write(record(input, segment, projection));
    }
  }

  private static void writeParquet(
      OutputStream output, List<Field> fields, MemTable.Columns columns) throws IOException {
    try (PagedParquetWriter writer = parquetWriter(output, fields)) {
      writer.writeColumns(columns.keys, columns.rows, columns.data, columns.present);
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
        while (n < ARROW_BATCH_ROWS && bytes < ARROW_BATCH_BYTES && input.hasNext()) {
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

  /** Rows held as columns: every vector of a batch is filled in one pass over its array. */
  private static void writeArrow(
      OutputStream output, List<Field> fields, MemTable.Columns columns, Segment segment)
      throws IOException {
    List<org.apache.arrow.vector.types.pojo.Field> schema = new ArrayList<>();
    schema.add(ArrowFields.KEY);
    schema.addAll(ArrowFields.of(fields));
    int width = 8; // bytes a row is counted with, besides its BINARY values
    List<byte[][]> binaries = new ArrayList<>();
    List<boolean[]> binaryPresent = new ArrayList<>();
    for (int i = 0; i < fields.size(); i++) {
      if (fields.get(i).getType() == DataType.BINARY) {
        binaries.add((byte[][]) columns.data[i]);
        binaryPresent.add(columns.present[i]);
      } else {
        width += 8;
      }
    }
    try (RootAllocator allocator = new RootAllocator(256L << 20);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(schema), allocator);
        ArrowFileWriter writer = new ArrowFileWriter(root, null, Channels.newChannel(output))) {
      writer.start();
      long[] keys = columns.keys;
      for (int from = 0, to; from < columns.rows; from = to) {
        long bytes = 0;
        for (to = from; to < columns.rows && to - from < ARROW_BATCH_ROWS; ) {
          bytes += width;
          for (int b = 0; b < binaries.size(); b++) {
            boolean[] has = binaryPresent.get(b);
            if (has == null || has[to]) bytes += binaries.get(b)[to].length;
          }
          to++;
          if (bytes >= ARROW_BATCH_BYTES) break;
        }
        int n = to - from;
        BigIntVector keyVector = (BigIntVector) root.getVector(0);
        keyVector.allocateNew(n);
        for (int r = 0; r < n; r++) keyVector.set(r, keys[from + r]);
        for (int i = 0; i < fields.size(); i++) {
          FieldVector vector = root.getVector(i + 1);
          boolean[] has = columns.present[i];
          switch (fields.get(i).getType()) {
            case BOOLEAN:
              {
                BitVector v = (BitVector) vector;
                boolean[] a = (boolean[]) columns.data[i];
                v.allocateNew(n);
                for (int r = 0; r < n; r++)
                  if (has == null || has[from + r]) v.set(r, a[from + r] ? 1 : 0);
                break;
              }
            case LONG:
              {
                BigIntVector v = (BigIntVector) vector;
                long[] a = (long[]) columns.data[i];
                v.allocateNew(n);
                for (int r = 0; r < n; r++) if (has == null || has[from + r]) v.set(r, a[from + r]);
                break;
              }
            case INTEGER:
              {
                IntVector v = (IntVector) vector;
                int[] a = (int[]) columns.data[i];
                v.allocateNew(n);
                for (int r = 0; r < n; r++) if (has == null || has[from + r]) v.set(r, a[from + r]);
                break;
              }
            case FLOAT:
              {
                Float4Vector v = (Float4Vector) vector;
                float[] a = (float[]) columns.data[i];
                v.allocateNew(n);
                for (int r = 0; r < n; r++) if (has == null || has[from + r]) v.set(r, a[from + r]);
                break;
              }
            case DOUBLE:
              {
                Float8Vector v = (Float8Vector) vector;
                double[] a = (double[]) columns.data[i];
                v.allocateNew(n);
                for (int r = 0; r < n; r++) if (has == null || has[from + r]) v.set(r, a[from + r]);
                break;
              }
            case BINARY:
              {
                VarBinaryVector v = (VarBinaryVector) vector;
                byte[][] a = (byte[][]) columns.data[i];
                v.allocateNew(n);
                for (int r = 0; r < n; r++)
                  if (has == null || has[from + r]) v.setSafe(r, a[from + r]);
                break;
              }
            default:
              throw new IOException("Unsupported Arrow value " + fields.get(i));
          }
        }
        root.setRowCount(n);
        writer.writeBatch();
        segment.batches.add(new long[] {keys[from], keys[to - 1]});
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
      Integer index = positions(s).get(fields.get(0));
      if (index == null) throw new IOException("Unknown projection for " + s.data.name);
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
    Map<Field, Integer> positions = positions(s);
    for (Field field : fields) {
      Integer position = positions.get(field);
      if (position == null) throw new IOException("Unknown projection for " + s.data.name);
      names.add("c" + position);
    }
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
    TsFileSegment.Index index =
        footers.get(
            file.toString(), () -> new TsFileSegment.Index(file), TsFileSegment.Index::bytes);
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
    Set<String> columns = new LinkedHashSet<>(names);
    ParquetMetadata footer =
        footers
            .get(file.toString(), () -> ParquetFooter.read(file), ParquetFooter::bytes)
            .project(columns);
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
    RowStream rows =
        new ParquetColumnarRows(file, footer, header, names, Filters.toRangeSet(keyFilter));
    return capture == null ? rows : capture.wrap(rows);
  }
}
