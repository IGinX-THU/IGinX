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

import static cn.edu.tsinghua.iginx.thrift.DataType.LONG;
import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.physical.storage.domain.ColumnKey;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.util.AreaSet;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.manager.data.LongFormat;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.manager.data.SerializeUtils;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.manager.data.StringFormat;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.manager.dummy.Storer;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.manager.utils.TagKVUtils;
import cn.edu.tsinghua.iginx.filesystem.test.TableBuilder;
import com.google.common.collect.ImmutableRangeSet;
import com.google.common.collect.Range;
import java.nio.file.Path;
import java.util.*;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import shaded.iginx.org.apache.parquet.hadoop.metadata.FileMetaData;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ParquetMetadata;
import shaded.iginx.org.apache.parquet.schema.MessageType;
import shaded.iginx.org.apache.parquet.schema.Type;

public class ParquetKeyLayoutTest {
  @Rule public TemporaryFolder dir = new TemporaryFolder();

  @Test
  public void onlyValueColumnsHaveTranslatableNames() {
    Set<ColumnKey> columns = new HashSet<>();
    columns.add(ColumnKey.KEY);
    for (String name : Arrays.asList("key", "KEY", "KeY")) {
      ColumnKey value = new ColumnKey(name);
      assertEquals(value, TagKVUtils.splitFullName(TagKVUtils.toFullName(value)));
      columns.add(value);
    }
    assertEquals(4, columns.size());
    assertThrows(IllegalArgumentException.class, () -> TagKVUtils.toFullName(ColumnKey.KEY));
  }

  @Test
  public void reopenProjectAndFilterByRowKey() throws Exception {
    Path file = dir.getRoot().toPath().resolve("mapped.parquet");
    ParquetTestUtils.createFile(
        file,
        new TableBuilder(true, null)
            .names("key", "KEY", "KeY", "__iginx_value_0")
            .types(LONG, LONG, LONG, LONG)
            .key(11L, 21L, 31L, 41L, 51L)
            .key(12L, 22L, 32L, 42L, 52L)
            .build());
    Set<String> fields = new LinkedHashSet<>(Arrays.asList("KEY", "key", "__iginx_value_0"));
    IParquetReader reader =
        IParquetReader.builder(file).project(fields).filter(new KeyFilter(Op.E, 12L)).build();
    try (ParquetFormatRowStream rows = new ParquetFormatRowStream(reader, s -> s)) {
      assertTrue(reader.getLayout().isVersioned());
      assertEquals(Range.closed(11L, 12L), reader.getRange());
      Row row = rows.next();
      assertEquals(12L, row.getKey());
      assertArrayEquals(new Object[] {32L, 22L, 52L}, row.getValues());
      assertFalse(rows.hasNext());
    }
  }

  @Test
  public void keylessLongColumnIsNotAKey() throws Exception {
    Path file = dir.getRoot().toPath().resolve("keyless.parquet");
    ParquetTestUtils.createFile(
        file, new TableBuilder(false, null).names("key").types(LONG).row(99L).build());
    try (IParquetReader reader = IParquetReader.builder(file).build()) {
      assertNull(reader.getLayout().keyName());
      assertEquals(Range.closedOpen(0L, 1L), reader.getRange());
      assertEquals("key", reader.getLayout().logicalName("key"));
    }
  }

  @Test
  public void unversionedFilesKeepTheLegacyKey() throws Exception {
    Path file = dir.getRoot().toPath().resolve("legacy.parquet");
    MessageType schema =
        new MessageType(
            "old",
            Storer.getParquetType("key", LONG, Type.Repetition.REQUIRED),
            Storer.getParquetType("KEY", LONG, Type.Repetition.OPTIONAL));
    try (IParquetWriter writer = IParquetWriter.builder(file, schema).build()) {
      writer.write(new IRecord().add(0, 17L).add(1, 123L));
    }
    try (IParquetReader reader = IParquetReader.builder(file).build()) {
      assertFalse(reader.getLayout().isVersioned());
      assertEquals("KEY", reader.getLayout().logicalName("KEY"));
      assertEquals(Range.closed(17L, 17L), reader.getRange());
    }
  }

  @Test
  public void usesExplicitFieldIdAndRejectsIncompleteMappings() {
    MessageType schema =
        new MessageType(
            "mapped",
            Storer.getParquetType("key", LONG, Type.Repetition.OPTIONAL).withId(5),
            Storer.getParquetType("row", LONG, Type.Repetition.REQUIRED).withId(7));
    Map<String, String> metadata = new HashMap<>();
    metadata.put("iginx.layout.version", "1");
    metadata.put("iginx.layout.key-id", "7");
    metadata.put("iginx.layout.name.5", "key");
    ParquetLayout layout = layout(schema, metadata);
    assertEquals(1, layout.keyIndex(schema));
    assertEquals("key", layout.logicalName("key"));
    metadata.remove("iginx.layout.name.5");
    assertThrows(IllegalArgumentException.class, () -> layout(schema, metadata));
  }

  private static ParquetLayout layout(MessageType schema, Map<String, String> metadata) {
    return ParquetLayout.read(
        new ParquetMetadata(new FileMetaData(schema, metadata, "test"), Collections.emptyList()));
  }

  @Test
  public void tombstoneDoesNotPromoteKeyColumnDeletionToRowDeletion() {
    AreaSet<Long, String> areas = new AreaSet<>();
    areas.add(ImmutableRangeSet.of(Range.singleton(1L)));
    areas.add(Collections.singleton("key"), ImmutableRangeSet.of(Range.singleton(2L)));
    String serialized = SerializeUtils.serialize(areas, new LongFormat(), new StringFormat());
    assertEquals(
        areas,
        SerializeUtils.deserializeRangeTombstone(serialized, new LongFormat(), new StringFormat()));
  }
}
