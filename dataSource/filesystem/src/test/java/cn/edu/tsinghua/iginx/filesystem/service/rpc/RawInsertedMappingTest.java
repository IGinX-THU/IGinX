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
package cn.edu.tsinghua.iginx.filesystem.service.rpc;

import cn.edu.tsinghua.iginx.engine.shared.data.write.BitmapView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.ColumnDataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawData;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawDataType;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RowDataView;
import cn.edu.tsinghua.iginx.filesystem.service.rpc.client.ClientObjectMappingUtils;
import cn.edu.tsinghua.iginx.filesystem.service.rpc.server.ServerObjectMappingUtils;
import cn.edu.tsinghua.iginx.filesystem.thrift.RawInserted;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.Bitmap;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Round trip of a write batch through the remote FileSystem RPC mapping (client {@code
 * constructRawInserted} → server {@code resolveRawInserted}) for data views that are slices of a
 * larger batch, as produced when one insert spans several fragments / storage units.
 */
public class RawInsertedMappingTest {

  private static final List<String> PATHS = Arrays.asList("t.a", "t.b", "t.c", "t.d");
  private static final List<DataType> TYPES =
      Arrays.asList(DataType.LONG, DataType.BINARY, DataType.DOUBLE, DataType.INTEGER);
  private static final List<Long> KEYS = Arrays.asList(10L, 20L, 30L);

  /** Logical content, null = absent. Rows are keys, columns are paths. */
  private static final Object[][] CELLS = {
    {1L, bytes("x0"), 1.5, 7},
    {2L, null, 2.5, null},
    {null, bytes("x2"), null, 9},
  };

  private static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  private static List<Map<String, String>> noTags() {
    List<Map<String, String>> tags = new ArrayList<>();
    for (int i = 0; i < PATHS.size(); i++) {
      tags.add(new HashMap<>());
    }
    return tags;
  }

  static RawData rowData() {
    Object[] values = new Object[KEYS.size()];
    List<Bitmap> bitmaps = new ArrayList<>();
    for (int i = 0; i < KEYS.size(); i++) {
      Bitmap bitmap = new Bitmap(PATHS.size());
      List<Object> present = new ArrayList<>();
      for (int j = 0; j < PATHS.size(); j++) {
        if (CELLS[i][j] != null) {
          bitmap.mark(j);
          present.add(CELLS[i][j]);
        }
      }
      values[i] = present.toArray();
      bitmaps.add(bitmap);
    }
    return new RawData(PATHS, noTags(), KEYS, values, TYPES, bitmaps, RawDataType.Row);
  }

  static RawData columnData() {
    Object[] values = new Object[PATHS.size()];
    List<Bitmap> bitmaps = new ArrayList<>();
    for (int j = 0; j < PATHS.size(); j++) {
      Bitmap bitmap = new Bitmap(KEYS.size());
      List<Object> present = new ArrayList<>();
      for (int i = 0; i < KEYS.size(); i++) {
        if (CELLS[i][j] != null) {
          bitmap.mark(i);
          present.add(CELLS[i][j]);
        }
      }
      values[j] = present.toArray();
      bitmaps.add(bitmap);
    }
    return new RawData(PATHS, noTags(), KEYS, values, TYPES, bitmaps, RawDataType.Column);
  }

  /** Reads a view into a [key][path] matrix, null for absent cells. */
  private static Object[][] cells(DataView view) {
    Object[][] out = new Object[view.getKeySize()][view.getPathNum()];
    if (view.isRowData()) {
      for (int i = 0; i < view.getKeySize(); i++) {
        BitmapView bitmap = view.getBitmapView(i);
        int index = 0;
        for (int j = 0; j < view.getPathNum(); j++) {
          if (bitmap.get(j)) {
            out[i][j] = view.getValue(i, index++);
          }
        }
      }
    } else {
      for (int j = 0; j < view.getPathNum(); j++) {
        BitmapView bitmap = view.getBitmapView(j);
        int index = 0;
        for (int i = 0; i < view.getKeySize(); i++) {
          if (bitmap.get(i)) {
            out[i][j] = view.getValue(j, index++);
          }
        }
      }
    }
    return out;
  }

  private static void assertRoundTrip(DataView sent) {
    RawInserted wire = ClientObjectMappingUtils.constructRawInserted(sent);
    DataView received = ServerObjectMappingUtils.resolveRawInserted(wire);

    Assertions.assertEquals(sent.getPathNum(), received.getPathNum());
    Assertions.assertEquals(sent.getKeySize(), received.getKeySize());
    for (int j = 0; j < sent.getPathNum(); j++) {
      Assertions.assertEquals(sent.getPath(j), received.getPath(j));
      Assertions.assertEquals(sent.getDataType(j), received.getDataType(j));
    }
    for (int i = 0; i < sent.getKeySize(); i++) {
      Assertions.assertEquals(sent.getKey(i), received.getKey(i));
    }
    Object[][] expected = cells(sent);
    Object[][] actual = cells(received);
    for (int i = 0; i < expected.length; i++) {
      for (int j = 0; j < expected[i].length; j++) {
        String where = "key " + i + ", path " + sent.getPath(j);
        if (expected[i][j] instanceof byte[]) {
          Assertions.assertArrayEquals((byte[]) expected[i][j], (byte[]) actual[i][j], where);
        } else {
          Assertions.assertEquals(expected[i][j], actual[i][j], where);
        }
      }
    }
  }

  @Test
  public void wholeRowBatch() {
    RawData data = rowData();
    assertRoundTrip(new RowDataView(data, 0, PATHS.size(), 0, KEYS.size()));
  }

  @Test
  public void rowBatchSlicedByPath() {
    RawData data = rowData();
    // the columns of a row batch that fall into one fragment: a suffix and a middle slice
    assertRoundTrip(new RowDataView(data, 2, 4, 0, KEYS.size()));
    assertRoundTrip(new RowDataView(data, 1, 3, 0, KEYS.size()));
    assertRoundTrip(new RowDataView(data, 3, 4, 1, 3));
  }

  @Test
  public void wholeColumnBatch() {
    RawData data = columnData();
    assertRoundTrip(new ColumnDataView(data, 0, PATHS.size(), 0, KEYS.size()));
  }

  @Test
  public void columnBatchSlicedByKey() {
    RawData data = columnData();
    // the keys of a column batch that fall into one fragment
    assertRoundTrip(new ColumnDataView(data, 0, PATHS.size(), 1, 3));
    assertRoundTrip(new ColumnDataView(data, 1, 3, 2, 3));
  }
}
