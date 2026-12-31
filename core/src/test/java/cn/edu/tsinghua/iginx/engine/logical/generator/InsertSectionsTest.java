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
package cn.edu.tsinghua.iginx.engine.logical.generator;

import static cn.edu.tsinghua.iginx.engine.logical.generator.WritePreflightTest.CHECK;
import static cn.edu.tsinghua.iginx.engine.logical.generator.WritePreflightTest.fragment;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.data.write.BitmapView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawData;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawDataType;
import cn.edu.tsinghua.iginx.engine.shared.operator.Insert;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.sql.statement.InsertStatement;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.Bitmap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Slicing an insert by fragments: a fragment that overlaps the span of the insert but holds none of
 * its paths or keys gets no section (it used to get an empty view, whose bitmap view threw "end
 * index should greater than start index" in the storage engine and failed the insert).
 */
public class InsertSectionsTest {

  // two tables written together, with a column shard [b, c) between them
  private static final List<String> PATHS = Arrays.asList("a.t1.x", "a.t1.y", "c.t3.z");
  private static final List<Long> KEYS = Arrays.asList(1L, 2L, 300L);

  private static final FragmentMeta LOW = fragment(null, "b", 0, Long.MAX_VALUE, 1);
  private static final FragmentMeta GAP = fragment("b", "c", 0, Long.MAX_VALUE, 1);
  private static final FragmentMeta HIGH = fragment("c", null, 0, Long.MAX_VALUE, 1);

  private static RawData rowData() {
    List<Bitmap> bitmaps = new ArrayList<>();
    Object[] values = new Object[KEYS.size()];
    for (int i = 0; i < KEYS.size(); i++) {
      Bitmap bitmap = new Bitmap(PATHS.size());
      Object[] row = new Object[PATHS.size()];
      for (int j = 0; j < PATHS.size(); j++) {
        bitmap.mark(j);
        row[j] = KEYS.get(i) * 10 + j;
      }
      bitmaps.add(bitmap);
      values[i] = row;
    }
    return new RawData(
        PATHS,
        Collections.emptyList(),
        KEYS,
        values,
        Collections.nCopies(PATHS.size(), DataType.LONG),
        bitmaps,
        RawDataType.Row);
  }

  private static RawData columnData() {
    List<Bitmap> bitmaps = new ArrayList<>();
    Object[] values = new Object[PATHS.size()];
    for (int j = 0; j < PATHS.size(); j++) {
      Bitmap bitmap = new Bitmap(KEYS.size());
      Object[] column = new Object[KEYS.size()];
      for (int i = 0; i < KEYS.size(); i++) {
        bitmap.mark(i);
        column[i] = KEYS.get(i) * 10 + j;
      }
      bitmaps.add(bitmap);
      values[j] = column;
    }
    return new RawData(
        PATHS,
        Collections.emptyList(),
        KEYS,
        values,
        Collections.nCopies(PATHS.size(), DataType.LONG),
        bitmaps,
        RawDataType.Column);
  }

  /** Every bitmap view of the section is valid, as the storage engines read them. */
  private static void assertReadable(DataView view) {
    int views = view.isRowData() ? view.getKeySize() : view.getPathNum();
    for (int i = 0; i < views; i++) {
      BitmapView bitmapView = view.getBitmapView(i);
      assertEquals(view.isRowData() ? view.getPathNum() : view.getKeySize(), bitmapView.getSize());
    }
  }

  private static void assertSection(
      DataView view, List<String> paths, List<Long> keys, RawDataType type) {
    assertNotNull(view);
    assertEquals(type, view.getRawDataType());
    assertEquals(paths, view.getPaths());
    List<Long> viewKeys = new ArrayList<>();
    for (int i = 0; i < view.getKeySize(); i++) {
      viewKeys.add(view.getKey(i));
    }
    assertEquals(keys, viewKeys);
    assertReadable(view);
  }

  private static List<DataView> sections(RawData data, FragmentMeta... fragments)
      throws PhysicalException {
    InsertStatement statement =
        new InsertStatement(
            data.getType(),
            data.getPaths(),
            data.getKeys(),
            data.getValuesList(),
            data.getDataTypeList(),
            data.getBitmaps(),
            data.getTagsList());
    List<DataView> views = new ArrayList<>();
    for (Source source :
        InsertSections.plan(
            statement, Collections.singletonList(Arrays.asList(fragments)), CHECK)) {
      views.add(((Insert) ((OperatorSource) source).getOperator()).getData());
    }
    return views;
  }

  @Test
  public void columnShardWithoutPathsOfTheInsertGetsNoSection() throws PhysicalException {
    for (RawData data : Arrays.asList(rowData(), columnData())) {
      List<DataView> sections = sections(data, LOW, GAP, HIGH);
      assertEquals(2, sections.size());
      assertSection(sections.get(0), PATHS.subList(0, 2), KEYS, data.getType());
      assertSection(sections.get(1), PATHS.subList(2, 3), KEYS, data.getType());
    }
  }

  @Test
  public void keyShardWithoutKeysOfTheInsertGetsNoSection() throws PhysicalException {
    FragmentMeta first = fragment(null, null, 0, 100, 1);
    FragmentMeta gap = fragment(null, null, 100, 200, 1);
    FragmentMeta last = fragment(null, null, 200, Long.MAX_VALUE, 1);
    for (RawData data : Arrays.asList(rowData(), columnData())) {
      List<DataView> sections = sections(data, first, gap, last);
      assertEquals(2, sections.size());
      assertSection(sections.get(0), PATHS, KEYS.subList(0, 2), data.getType());
      assertSection(sections.get(1), PATHS, KEYS.subList(2, 3), data.getType());
    }
  }

  @Test
  public void fragmentsOutsideTheSpanGetNoSection() throws PhysicalException {
    RawData data = rowData();
    List<DataView> sections =
        sections(
            data,
            fragment("d", null, 0, Long.MAX_VALUE, 1),
            fragment(null, "a", 0, Long.MAX_VALUE, 1),
            fragment(null, null, 301, Long.MAX_VALUE, 1),
            fragment(null, null, 0, 1, 1),
            fragment("a", "d", 1, 301, 1));
    assertEquals(1, sections.size());
    assertSection(sections.get(0), PATHS, KEYS, data.getType());
  }
}
