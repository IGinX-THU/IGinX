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

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.filesystem.format.parquet.IParquetReader;
import cn.edu.tsinghua.iginx.filesystem.format.parquet.IParquetWriter;
import cn.edu.tsinghua.iginx.filesystem.format.parquet.IRecord;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import shaded.iginx.org.apache.parquet.hadoop.metadata.BlockMetaData;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ParquetMetadata;
import shaded.iginx.org.apache.parquet.schema.MessageType;
import shaded.iginx.org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import shaded.iginx.org.apache.parquet.schema.Type;
import shaded.iginx.org.apache.parquet.schema.Types;

public class ParquetFooterTest {
  private static final int COLUMNS = 40;

  @TempDir Path dir;
  private Path file;
  private ParquetMetadata all;

  @BeforeEach
  public void write() throws Exception {
    List<Type> types = new ArrayList<>();
    types.add(Types.required(PrimitiveTypeName.INT64).named(Constants.KEY));
    for (int i = 0; i < COLUMNS; i++)
      types.add(
          Types.optional(i % 2 == 0 ? PrimitiveTypeName.INT64 : PrimitiveTypeName.BINARY)
              .named("c" + i));
    file = dir.resolve("segment.parquet");
    try (IParquetWriter writer =
        IParquetWriter.builder(file, new MessageType("segment", types))
            .withRowGroupSize(64 * 1024)
            .build()) {
      for (long key = 0; key < 2_000; key++) {
        IRecord record = new IRecord().add(0, key);
        for (int i = 0; i < COLUMNS; i++)
          record.add(i + 1, i % 2 == 0 ? (Object) (key * i) : ("v" + key * i).getBytes());
        writer.write(record);
      }
    }
    all = IParquetReader.builder(file).footer();
    assertTrue(all.getBlocks().size() > 1, "several row groups");
  }

  @Test
  public void projectionKeepsTheKeyAndTheWantedColumnsInTheGivenOrder() throws Exception {
    ParquetMetadata some = ParquetFooter.read(file).project(Arrays.asList("c3", "c20", "c39"));
    List<String> expected = Arrays.asList(Constants.KEY, "c3", "c20", "c39");

    MessageType schema = some.getFileMetaData().getSchema();
    assertEquals(
        expected, schema.getFields().stream().map(Type::getName).collect(Collectors.toList()));
    for (String name : expected)
      assertEquals(all.getFileMetaData().getSchema().getType(name), schema.getType(name));
    assertEquals(
        all.getFileMetaData().getKeyValueMetaData(), some.getFileMetaData().getKeyValueMetaData());
    assertEquals(all.getFileMetaData().getCreatedBy(), some.getFileMetaData().getCreatedBy());

    assertEquals(all.getBlocks().size(), some.getBlocks().size());
    for (int i = 0; i < all.getBlocks().size(); i++) {
      BlockMetaData from = all.getBlocks().get(i);
      BlockMetaData to = some.getBlocks().get(i);
      assertEquals(from.getRowCount(), to.getRowCount());
      assertEquals(from.getTotalByteSize(), to.getTotalByteSize());
      assertEquals(from.getRowIndexOffset(), to.getRowIndexOffset());
      assertEquals(from.getOrdinal(), to.getOrdinal());
      assertEquals(from.getPath(), to.getPath());
      assertEquals(
          expected.stream().map(name -> start(from, name)).collect(Collectors.toList()),
          to.getColumns().stream()
              .map(ColumnChunkMetaData::getStartingPos)
              .collect(Collectors.toList()));
    }
  }

  private static long start(BlockMetaData block, String name) {
    return block.getColumns().stream()
        .filter(chunk -> chunk.getPath().toDotString().equals(name))
        .findFirst()
        .get()
        .getStartingPos();
  }

  @Test
  public void unknownColumnsAreLeftOut() throws Exception {
    ParquetMetadata some = ParquetFooter.read(file).project(Arrays.asList("c1", "missing"));
    assertEquals(2, some.getFileMetaData().getSchema().getFieldCount());
    for (BlockMetaData block : some.getBlocks()) assertEquals(2, block.getColumns().size());
  }

  @Test
  public void aProjectionWithoutColumnsStillHasTheKey() throws Exception {
    ParquetMetadata some = ParquetFooter.read(file).project(Collections.emptyList());
    assertEquals(1, some.getFileMetaData().getSchema().getFieldCount());
    for (BlockMetaData block : some.getBlocks()) assertEquals(1, block.getColumns().size());
  }

  @Test
  public void theSizeGrowsWithTheColumnChunks() throws Exception {
    long chunks = (long) all.getBlocks().size() * (COLUMNS + 1);
    long bytes = ParquetFooter.read(file).bytes();
    assertTrue(bytes > 500 * chunks && bytes < 700 * chunks + 4096, bytes + " for " + chunks);
  }
}
