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
package cn.edu.tsinghua.iginx.transform.data;

import static cn.edu.tsinghua.iginx.thrift.DataType.LONG;
import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.thrift.ColumnRole;
import cn.edu.tsinghua.iginx.transform.exception.WriteBatchException;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.channels.Channels;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class TransformKeyBridgeTest {

  @Rule public TemporaryFolder folder = new TemporaryFolder();

  @Test
  public void arrowIpcUsesTheKeyMarkerAndValueOrdinals() throws Exception {
    List<Field> fields =
        Arrays.asList(new Field("key", LONG), new Field("key", LONG), new Field("`key`", LONG));
    for (Header header : Arrays.asList(new Header(fields), new Header(Field.KEY, fields))) {
      BatchData batch = new BatchData(header);
      long first = header.hasKey() ? 10L : Row.NON_EXISTED_KEY;
      long second = header.hasKey() ? 11L : Row.NON_EXISTED_KEY;
      batch.appendRow(new Row(header, first, new Object[] {1L, 2L, null}));
      batch.appendRow(new Row(header, second, new Object[] {3L, 4L, 5L}));
      ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      try (VectorSchemaRoot root = batch.wrapAsVectorSchemaRoot();
          ArrowStreamWriter writer =
              new ArrowStreamWriter(root, null, Channels.newChannel(bytes))) {
        writer.start();
        writer.writeBatch();
        writer.end();
      }
      try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
          ArrowStreamReader stream =
              new ArrowStreamReader(new ByteArrayInputStream(bytes.toByteArray()), allocator)) {
        assertTrue(stream.loadNextBatch());
        ArrowReader reader = new ArrowReader(stream.getVectorSchemaRoot(), 1);
        for (Row expected : batch.getRowList()) {
          assertEquals(expected, reader.loadNextBatch().getRowList().get(0));
        }
        assertFalse(reader.hasNextBatch());
      }
    }
  }

  @Test
  public void unmarkedArrowKeyIsLiteralAndEmptyKeyOnlyBatchKeepsItsHeader() throws Exception {
    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        BigIntVector column = new BigIntVector("key", allocator)) {
      column.setSafe(0, 99L);
      VectorSchemaRoot root = VectorSchemaRoot.of(column);
      root.setRowCount(1);
      ArrowReader reader = new ArrowReader(root, 1);
      BatchData batch = reader.loadNextBatch();
      assertFalse(batch.getHeader().hasKey());
      assertArrayEquals(new Object[] {99L}, batch.getRowList().get(0).getValues());
    }
    try (VectorSchemaRoot root =
        new BatchData(Header.EMPTY_HEADER_WITH_KEY).wrapAsVectorSchemaRoot()) {
      ArrowReader reader = new ArrowReader(root, 1);
      assertEquals(Header.EMPTY_HEADER_WITH_KEY, reader.loadNextBatch().getHeader());
      assertFalse(reader.hasNextBatch());
    }
  }

  @Test
  public void chainedPemjaPreservesSourceAndValueWithoutPromotingEither() throws Exception {
    Header header = new Header(Field.KEY, Collections.singletonList(new Field("key", LONG)));
    List<String> names = new BatchData(header).getPythonColumnNames();
    assertEquals(Arrays.asList("key", "`key`"), names);
    BatchData returned =
        new PemjaReader(Arrays.asList(names, Arrays.asList(10L, 20L)), 1, true).loadNextBatch();
    assertFalse(returned.getHeader().hasKey());
    assertArrayEquals(new Object[] {10L, 20L}, returned.getRowList().get(0).getValues());
    assertEquals(names, returned.getPythonColumnNames());

    BatchData dropped =
        new PemjaReader(Arrays.asList(names.subList(1, 2), Collections.singletonList(20L)), 1, true)
            .loadNextBatch();
    assertFalse(dropped.hasPythonKey());
    assertEquals("key", dropped.getHeader().getField(0).getName());
    assertEquals(Collections.singletonList("`key`"), dropped.getPythonColumnNames());
    assertEquals(Collections.singletonList("`key`"), dropped.getExportColumnNames());

    CollectionWriter collector = new CollectionWriter();
    collector.write(returned);
    BatchData ordinary =
        new PemjaReader(Arrays.asList(names, Arrays.asList(1L, 2L)), 1, false).loadNextBatch();
    assertThrows(WriteBatchException.class, () -> collector.write(ordinary));
  }

  @Test
  public void computedKeyLabelAfterDroppingKeyIsOnlyForExport() throws Exception {
    // SumTransformerNoKey drops the temporary table's key, retaining both s1 projections.
    BatchData sums =
        new PemjaReader(
                Arrays.asList(
                    Arrays.asList("s1", "s1", "s2"), Arrays.asList(20100L, 20100L, 20300L)),
                1,
                true)
            .loadNextBatch();
    assertFalse(sums.hasPythonKey());

    // RowSumTransformer explicitly labels the first aggregate "key".
    BatchData result =
        new PemjaReader(
                Arrays.asList(Arrays.asList("key", "sum"), Arrays.asList(20100L, 40400L)),
                1,
                sums.hasPythonKey())
            .loadNextBatch();
    assertFalse(result.hasPythonKey());
    assertEquals(ColumnRole.VALUE, result.getHeader().getField(0).getRole());
    assertEquals(Arrays.asList("`key`", "sum"), result.getPythonColumnNames());

    Path file = folder.newFile().toPath();
    new FileAppendWriter(file.toString()).write(result);
    assertEquals(Arrays.asList("key,sum", "20100,40400"), Files.readAllLines(file));
  }

  @Test
  public void csvQuotesCaseVariantsWithoutChangingPythonNames() throws Exception {
    List<Field> values =
        Arrays.asList(new Field("key", LONG), new Field("Key", LONG), new Field("KEY", LONG));
    BatchData batch = new BatchData(new Header(Field.KEY, values));
    batch.appendRow(new Row(batch.getHeader(), 10L, new Object[] {1L, 2L, 3L}));
    Path file = folder.newFile().toPath();
    new FileAppendWriter(file.toString()).write(batch);
    assertEquals(Arrays.asList("key,`key`,`Key`,`KEY`", "10,1,2,3"), Files.readAllLines(file));
    assertEquals(Arrays.asList("key", "`key`", "Key", "KEY"), batch.getPythonColumnNames());
    assertEquals(
        Arrays.asList("`key`", "`Key`", "`KEY`"),
        new BatchData(new Header(values)).getExportColumnNames());
  }
}
