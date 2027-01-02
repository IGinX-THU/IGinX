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

import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.filesystem.common.FileSystemException;
import cn.edu.tsinghua.iginx.filesystem.common.FileSystemRowStream;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.WritableByteChannel;
import java.nio.file.Path;
import java.util.*;
import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.*;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.reader.IPageReader;
import org.apache.tsfile.read.reader.LocalTsFileInput;
import org.apache.tsfile.read.reader.chunk.TableChunkReader;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.write.chunk.AlignedChunkWriterImpl;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.writer.TsFileIOWriter;
import org.apache.tsfile.write.writer.TsFileOutput;

/**
 * One segment is one aligned device. Keys are the timestamps and every column keeps its positional
 * name. Pages are encoded but not compressed, like the segments of the other formats.
 */
final class TsFileSegment {
  // An array, because parsing a dotted path needs a newer ANTLR runtime than the SQL parser.
  private static final IDeviceID DEVICE = new StringArrayDeviceID(new String[] {"root", "segment"});
  // Never pick up an encryption key from an iotdb-system.properties on the server.
  private static final EncryptParameter PLAIN =
      new EncryptParameter("org.apache.tsfile.encrypt.UNENCRYPTED", null);
  // A page is the unit of decoding and a chunk is the unit of reading.
  private static final int PAGE_ROWS = 4096;
  private static final int CHUNK_ROWS = 64 * 1024;
  private static final long CHUNK_BYTES = 1L << 20;

  private TsFileSegment() {}

  private static TSDataType typeOf(DataType type) throws IOException {
    switch (type) {
      case BOOLEAN:
        return TSDataType.BOOLEAN;
      case INTEGER:
        return TSDataType.INT32;
      case LONG:
        return TSDataType.INT64;
      case FLOAT:
        return TSDataType.FLOAT;
      case DOUBLE:
        return TSDataType.DOUBLE;
      case BINARY:
        return TSDataType.BLOB; // TEXT and STRING statistics would retain copies of the values.
      default:
        throw new IOException("Unsupported TsFile value " + type);
    }
  }

  // The defaults of TsFile, fixed here so that a server-wide configuration cannot select one of
  // its lossy floating-point encodings.
  private static TSEncoding encodingOf(TSDataType type) {
    switch (type) {
      case BOOLEAN:
        return TSEncoding.RLE;
      case INT32:
      case INT64:
        return TSEncoding.TS_2DIFF;
      case FLOAT:
      case DOUBLE:
        return TSEncoding.GORILLA;
      default:
        return TSEncoding.PLAIN;
    }
  }

  static final class Writer {
    private final TsFileIOWriter file;
    private final AlignedChunkWriterImpl chunk;
    private final TSDataType[] types;
    private int rows;
    private long bytes;

    Writer(OutputStream output, List<Field> fields) throws IOException {
      types = new TSDataType[fields.size()];
      List<IMeasurementSchema> columns = new ArrayList<>();
      for (int i = 0; i < types.length; i++) {
        types[i] = typeOf(fields.get(i).getType());
        columns.add(schema(fields.get(i).getName(), types[i]));
      }
      file = new TsFileIOWriter(new Output(output), PLAIN);
      chunk = new AlignedChunkWriterImpl(schema("", TSDataType.INT64), columns, PLAIN);
    }

    private static MeasurementSchema schema(String name, TSDataType type) {
      return new MeasurementSchema(name, type, encodingOf(type), CompressionType.UNCOMPRESSED);
    }

    void write(Row row) throws IOException {
      long key = row.getKey();
      bytes += Long.BYTES;
      for (int i = 0; i < types.length; i++) {
        Object value = row.getValue(i);
        boolean empty = value == null;
        if (!empty) bytes += value instanceof byte[] ? ((byte[]) value).length : Long.BYTES;
        switch (types[i]) {
          case BOOLEAN:
            chunk.write(key, !empty && (Boolean) value, empty, i);
            break;
          case INT32:
            chunk.write(key, empty ? 0 : (Integer) value, empty, i);
            break;
          case INT64:
            chunk.write(key, empty ? 0L : (Long) value, empty, i);
            break;
          case FLOAT:
            chunk.write(key, empty ? 0F : (Float) value, empty, i);
            break;
          case DOUBLE:
            chunk.write(key, empty ? 0D : (Double) value, empty, i);
            break;
          default:
            chunk.write(key, empty ? null : new Binary((byte[]) value), empty, i);
        }
      }
      chunk.write(key);
      // TsFile first checks the size of a page after 1500 rows. Large values must not wait for it.
      if (++rows == CHUNK_ROWS || bytes >= CHUNK_BYTES) flush();
      else if (rows % PAGE_ROWS == 0) chunk.sealCurrentPage();
    }

    private void flush() throws IOException {
      if (rows == 0) return;
      file.startChunkGroup(DEVICE);
      chunk.writeToFileWriter(file);
      file.endChunkGroup();
      rows = 0;
      bytes = 0;
    }

    void finish() throws IOException {
      flush();
      file.endFile();
    }
  }

  /** The store buffers, checksums and syncs. Only the position has to be tracked here. */
  private static final class Output extends OutputStream implements TsFileOutput {
    private final OutputStream output;
    private final WritableByteChannel channel;
    private long position;

    Output(OutputStream output) {
      this.output = output;
      channel = Channels.newChannel(output);
    }

    @Override
    public void write(int b) throws IOException {
      output.write(b);
      position++;
    }

    @Override
    public void write(byte b) throws IOException {
      write((int) b);
    }

    @Override
    public void write(byte[] bytes) throws IOException {
      write(bytes, 0, bytes.length);
    }

    @Override
    public void write(byte[] bytes, int offset, int length) throws IOException {
      output.write(bytes, offset, length);
      position += length;
    }

    @Override
    public void write(ByteBuffer buffer) throws IOException {
      while (buffer.hasRemaining()) position += channel.write(buffer);
    }

    @Override
    public long getPosition() {
      return position;
    }

    @Override
    public OutputStream wrapAsStream() {
      return this;
    }

    @Override
    public void flush() throws IOException {
      output.flush();
    }

    @Override
    public void force() {}

    @Override
    public void truncate(long size) {
      throw new UnsupportedOperationException("Segments are written once");
    }

    @Override
    public void close() throws IOException {
      output.flush();
    }
  }

  /** Immutable chunk positions and key bounds of one segment, shared by its readers. */
  static final class Index {
    private final List<ChunkMetadata> keys = new ArrayList<>();
    private final List<Map<String, ChunkMetadata>> values = new ArrayList<>();

    Index(Path file) throws IOException {
      try (TsFileSequenceReader reader = open(file, true)) {
        if (reader.readVersionNumber() != TSFileConfig.VERSION_NUMBER)
          throw new IOException("Unsupported TsFile version in " + file);
        for (AbstractAlignedChunkMetadata group : reader.getAlignedChunkMetadata(DEVICE, false)) {
          Map<String, ChunkMetadata> columns = new HashMap<>();
          // Columns without a value in this chunk are left out.
          for (IChunkMetadata column : group.getValueChunkMetadataList())
            if (column != null) columns.put(column.getMeasurementUid(), (ChunkMetadata) column);
          keys.add((ChunkMetadata) group.getTimeChunkMetadata());
          values.add(columns);
        }
      } catch (RuntimeException e) {
        throw new IOException("Cannot read TsFile segment " + file, e);
      }
    }

    int chunks() {
      return keys.size() + values.stream().mapToInt(Map::size).sum();
    }

    /** The heap this index takes, roughly. */
    long bytes() {
      return 2048 + 576L * chunks();
    }
  }

  private static TsFileSequenceReader open(Path file, boolean footer) throws IOException {
    return new TsFileSequenceReader(new LocalTsFileInput(file), footer, PLAIN);
  }

  /** Skips chunks and pages outside the ranges. Null-only chunks are kept unless pruned. */
  static RowStream read(
      Path file,
      Index index,
      Header header,
      List<String> names,
      RangeSet<Long> ranges,
      boolean pruneEmpty)
      throws IOException {
    return new Rows(file, index, header, names, ranges, pruneEmpty);
  }

  private static final class Rows extends FileSystemRowStream {
    private final Path file;
    private final Index index;
    private final Header header;
    private final List<String> names;
    private final List<TSDataType> types = new ArrayList<>();
    private final RangeSet<Long> ranges;
    private final boolean pruneEmpty;
    private final TsFileSequenceReader reader;
    private Iterator<IPageReader> pages = Collections.emptyIterator();
    private int chunk, row, size;
    private Column keys;
    private Column[] columns;
    private boolean filtered, closed;
    private Row next;

    Rows(
        Path file,
        Index index,
        Header header,
        List<String> names,
        RangeSet<Long> ranges,
        boolean pruneEmpty)
        throws IOException {
      this.file = file;
      this.index = index;
      this.header = header;
      this.names = names;
      this.ranges = ranges;
      this.pruneEmpty = pruneEmpty;
      for (Field field : header.getFields()) types.add(typeOf(field.getType()));
      reader = open(file, false);
    }

    private boolean nextChunk() throws IOException {
      while (chunk < index.keys.size()) {
        ChunkMetadata time = index.keys.get(chunk);
        Map<String, ChunkMetadata> present = index.values.get(chunk++);
        if (!ranges.intersects(Range.closed(time.getStartTime(), time.getEndTime()))) continue;
        // Null cells cannot override an older version.
        if (pruneEmpty && Collections.disjoint(present.keySet(), names)) continue;
        List<Chunk> values = new ArrayList<>();
        for (String name : names) {
          ChunkMetadata column = present.get(name);
          values.add(column == null ? null : reader.readMemChunk(column));
        }
        pages =
            new TableChunkReader(reader.readMemChunk(time), values, null)
                .loadPageReaderList()
                .iterator();
        return true;
      }
      return false;
    }

    private boolean nextPage() throws IOException {
      do {
        while (pages.hasNext()) {
          if (Thread.currentThread().isInterrupted())
            throw new InterruptedIOException("TsFile read interrupted");
          IPageReader page = pages.next();
          Range<Long> span =
              Range.closed(
                  page.getTimeStatistics().getStartTime(), page.getTimeStatistics().getEndTime());
          if (!ranges.intersects(span)) continue;
          filtered = !ranges.encloses(span);
          page.initTsBlockBuilder(types);
          TsBlock block = page.getAllSatisfiedData();
          keys = block.getTimeColumn();
          columns = block.getValueColumns();
          size = block.getPositionCount();
          row = 0;
          return true;
        }
      } while (nextChunk());
      return false;
    }

    private Object value(int column) {
      Column cells = columns[column];
      if (cells.isNull(row)) return null;
      switch (types.get(column)) {
        case BOOLEAN:
          return cells.getBoolean(row);
        case INT32:
          return cells.getInt(row);
        case INT64:
          return cells.getLong(row);
        case FLOAT:
          return cells.getFloat(row);
        case DOUBLE:
          return cells.getDouble(row);
        default:
          return cells.getBinary(row).getValues();
      }
    }

    private Row fetch() throws IOException {
      while (row < size || nextPage()) {
        for (; row < size; row++) {
          long key = keys.getLong(row);
          if (filtered && !ranges.contains(key)) continue;
          Object[] cells = new Object[columns.length];
          for (int i = 0; i < cells.length; i++) cells[i] = value(i);
          row++;
          return new Row(header, key, cells);
        }
      }
      return null;
    }

    @Override
    public Header getHeader() {
      return header;
    }

    @Override
    public boolean hasNext() throws FileSystemException {
      if (next != null) return true;
      if (closed) return false;
      try {
        next = fetch();
        if (next == null) close();
        return next != null;
      } catch (IOException | RuntimeException e) {
        try {
          close();
        } catch (FileSystemException failure) {
          e.addSuppressed(failure);
        }
        throw new FileSystemException("Cannot read TsFile segment " + file, e);
      }
    }

    @Override
    public Row next() throws FileSystemException {
      if (!hasNext()) throw new NoSuchElementException();
      Row result = next;
      next = null;
      return result;
    }

    @Override
    public void close() throws FileSystemException {
      if (closed) return;
      closed = true;
      next = null;
      pages = Collections.emptyIterator();
      keys = null;
      columns = null;
      row = size = 0;
      try {
        reader.close();
      } catch (IOException e) {
        throw new FileSystemException(e);
      }
    }
  }
}
