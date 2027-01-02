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

import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.filesystem.format.parquet.IParquetReader;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import shaded.iginx.org.apache.parquet.column.statistics.BinaryStatistics;
import shaded.iginx.org.apache.parquet.hadoop.metadata.BlockMetaData;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import shaded.iginx.org.apache.parquet.hadoop.metadata.FileMetaData;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ParquetMetadata;
import shaded.iginx.org.apache.parquet.schema.MessageType;
import shaded.iginx.org.apache.parquet.schema.Type;

/**
 * The parsed footer of a Parquet segment. Opening a file walks over every column of the footer it
 * is given, so a read gets a footer that only knows the columns it asks for.
 */
final class ParquetFooter {
  private static final int FILE_BYTES = 2048;
  private static final int CHUNK_BYTES = 576; // measured, with the share of the schema

  private final ParquetMetadata all;

  private ParquetFooter(ParquetMetadata all) {
    this.all = all;
  }

  static ParquetFooter read(Path file) throws IOException {
    return new ParquetFooter(IParquetReader.builder(file).footer());
  }

  /** The heap this footer takes, roughly. */
  long bytes() {
    long bytes = FILE_BYTES;
    for (BlockMetaData block : all.getBlocks()) {
      for (ColumnChunkMetaData chunk : block.getColumns()) {
        bytes += CHUNK_BYTES;
        if (chunk.getStatistics() instanceof BinaryStatistics
            && chunk.getStatistics().hasNonNullValue()) {
          BinaryStatistics statistics = (BinaryStatistics) chunk.getStatistics();
          bytes += statistics.genericGetMin().length() + statistics.genericGetMax().length();
        }
      }
    }
    return bytes;
  }

  /**
   * The key and the given columns. Keep the names in the order of the file, so that neighbouring
   * columns are read at once.
   */
  ParquetMetadata project(Collection<String> names) {
    FileMetaData file = all.getFileMetaData();
    MessageType schema = file.getSchema();
    if (names.size() + 1 >= schema.getFieldCount()) return all;
    List<String> wanted = new ArrayList<>(names.size() + 1);
    List<Type> types = new ArrayList<>(names.size() + 1);
    wanted.add(Constants.KEY);
    wanted.addAll(names);
    wanted.removeIf(name -> !schema.containsField(name));
    for (String name : wanted) types.add(schema.getType(name));
    List<BlockMetaData> blocks = new ArrayList<>(all.getBlocks().size());
    for (BlockMetaData from : all.getBlocks()) {
      BlockMetaData to = new BlockMetaData();
      to.setPath(from.getPath());
      to.setRowCount(from.getRowCount());
      to.setTotalByteSize(from.getTotalByteSize());
      to.setRowIndexOffset(from.getRowIndexOffset());
      to.setOrdinal(from.getOrdinal());
      for (String name : wanted) {
        ColumnChunkMetaData chunk = chunk(from, schema.getFieldIndex(name), name);
        if (chunk != null) to.addColumn(chunk);
      }
      blocks.add(to);
    }
    return new ParquetMetadata(
        new FileMetaData(
            new MessageType(schema.getName(), types),
            file.getKeyValueMetaData(),
            file.getCreatedBy()),
        blocks);
  }

  // Writers put the chunks in the order of the schema. Do not rely on it.
  private static ColumnChunkMetaData chunk(BlockMetaData block, int index, String name) {
    List<ColumnChunkMetaData> chunks = block.getColumns();
    if (index < chunks.size() && is(chunks.get(index), name)) return chunks.get(index);
    for (ColumnChunkMetaData chunk : chunks) if (is(chunk, name)) return chunk;
    return null;
  }

  private static boolean is(ColumnChunkMetaData chunk, String name) {
    String[] path = chunk.getPath().toArray();
    return path.length == 1 && path[0].equals(name);
  }
}
