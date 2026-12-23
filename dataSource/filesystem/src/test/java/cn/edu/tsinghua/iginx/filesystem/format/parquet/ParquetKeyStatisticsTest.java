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
package cn.edu.tsinghua.iginx.filesystem.format.parquet;

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.manager.dummy.Storer;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.google.common.collect.Range;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.junit.Test;
import shaded.iginx.org.apache.parquet.column.Encoding;
import shaded.iginx.org.apache.parquet.column.statistics.LongStatistics;
import shaded.iginx.org.apache.parquet.hadoop.metadata.BlockMetaData;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ColumnPath;
import shaded.iginx.org.apache.parquet.hadoop.metadata.CompressionCodecName;
import shaded.iginx.org.apache.parquet.hadoop.metadata.FileMetaData;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ParquetMetadata;
import shaded.iginx.org.apache.parquet.schema.MessageType;
import shaded.iginx.org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import shaded.iginx.org.apache.parquet.schema.Type;

public class ParquetKeyStatisticsTest {
  private static final ColumnPath ROW = ColumnPath.get("row");

  private static ParquetMetadata footer(BlockMetaData... blocks) {
    MessageType schema =
        new MessageType(
            "mapped",
            Storer.getParquetType("row", DataType.LONG, Type.Repetition.REQUIRED).withId(7));
    Map<String, String> metadata = new HashMap<>();
    metadata.put("iginx.layout.version", "1");
    metadata.put("iginx.layout.key-id", "7");
    return new ParquetMetadata(new FileMetaData(schema, metadata, "test"), Arrays.asList(blocks));
  }

  private static BlockMetaData block(LongStatistics stats) {
    BlockMetaData block = new BlockMetaData();
    block.setRowCount(1);
    block.addColumn(
        ColumnChunkMetaData.get(
            ROW,
            PrimitiveTypeName.INT64,
            CompressionCodecName.UNCOMPRESSED,
            Collections.singleton(Encoding.PLAIN),
            stats,
            0L,
            0L,
            1L,
            8L,
            8L));
    return block;
  }

  private static BlockMetaData known(long key) {
    LongStatistics stats = new LongStatistics();
    stats.updateStats(key);
    stats.setNumNulls(0);
    return block(stats);
  }

  @Test
  public void missingStatisticsCannotExcludeAnyKeyOrPublishPartialCounts() {
    for (LongStatistics stats : new LongStatistics[] {null, new LongStatistics()}) {
      if (stats != null) {
        stats.setNumNulls(-1);
      }
      ParquetMetadata meta = footer(known(4), block(stats), known(9));
      assertEquals(Range.closed(Long.MIN_VALUE, Long.MAX_VALUE), IParquetReader.getRangeOf(meta));
      assertFalse(IParquetReader.getCountsOf(meta).containsKey(ROW));
    }
  }

  @Test
  public void emptyBlocksDoNotWidenKnownBounds() {
    BlockMetaData empty = new BlockMetaData();
    empty.setRowCount(0);
    assertTrue(IParquetReader.getRangeOf(footer(empty)).isEmpty());
    ParquetMetadata meta = footer(known(4), empty, known(9));
    assertEquals(Range.closed(4L, 9L), IParquetReader.getRangeOf(meta));
    assertEquals(Long.valueOf(2), IParquetReader.getCountsOf(meta).get(ROW));
  }

  @Test
  public void missingKeyChunkAndInvalidBoundsAreErrors() {
    BlockMetaData missing = new BlockMetaData();
    missing.setRowCount(1);
    assertThrows(
        IllegalArgumentException.class, () -> IParquetReader.getRangeOf(footer(known(1), missing)));
    LongStatistics inverted = new LongStatistics();
    inverted.updateStats(9L);
    inverted.setMinMax(9L, 4L);
    assertThrows(
        IllegalArgumentException.class, () -> IParquetReader.getRangeOf(footer(block(inverted))));
  }
}
