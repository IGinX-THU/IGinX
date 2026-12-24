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

import static java.util.Collections.singletonList;
import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawDataType;
import cn.edu.tsinghua.iginx.engine.shared.operator.Insert;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.BaseTagFilter;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.statement.InsertStatement;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.Test;

public class WritePreflightTest {
  private static final long L = Long.MIN_VALUE + 1;
  private static final long U = Long.MAX_VALUE;
  private static final WritePreflight CHECK =
      new WritePreflight(
          id ->
              new StorageEngineMeta(
                  id,
                  "localhost",
                  0,
                  Collections.emptyMap(),
                  id == 2 ? StorageEngineType.influxdb : StorageEngineType.filesystem,
                  0));

  private static FragmentMeta fragment(String start, String end, long left, long right, long id) {
    String name = "unit" + id;
    return new FragmentMeta(start, end, left, right, new StorageUnitMeta(name, id, name, true));
  }

  private static InsertStatement batch(boolean rows) throws Exception {
    InsertStatement insert =
        new InsertStatement(rows ? RawDataType.NonAlignedRow : RawDataType.NonAlignedColumn);
    insert.setPrefixPath("a");
    insert.setPath("x");
    insert.setPath("y");
    insert.setTypes(Arrays.asList(DataType.LONG, DataType.LONG));
    insert.setKeys(Arrays.asList(L, -1L));
    insert.setValues(new Object[][] {{1L, null}, {null, 2L}});
    if (rows) {
      insert.setCsvRecordNumbers(Arrays.asList(9L, 8L));
      insert.sortRows(insert.sortColumns(), false);
    } else {
      insert.sortData();
    }
    return insert;
  }

  private static List<Source> plan(InsertStatement batch, FragmentMeta... fragments) {
    return InsertSections.plan(batch, singletonList(Arrays.asList(fragments)), CHECK);
  }

  @Test
  public void coverageIsPerNonNullCellNotPerKeyOrColumn() throws Exception {
    FragmentMeta x = fragment(null, "a.y", L, 0, 1);
    FragmentMeta y = fragment("a.y", null, L, 0, 2);
    FragmentMeta empty = fragment("a.y", null, L, -1, 2);
    for (boolean rows : new boolean[] {true, false}) {
      InsertStatement batch = batch(rows);
      List<Source> sources = plan(batch, x, empty, y);
      assertEquals(2, sources.size());
      DataView view = ((Insert) ((OperatorSource) sources.get(1)).getOperator()).getData();
      assertEquals(1, view.getKeySize());
      assertEquals(Long.valueOf(-1), view.getKey(0));
      assertEquals(2L, view.getValue(0, 0));
      // Two hits in x cannot compensate for a missing y.
      assertThrows(SQLParserException.class, () -> plan(batch, x, x));
      assertThrows(SQLParserException.class, () -> plan(batch, x, empty));
      assertThrows(SQLParserException.class, () -> plan(batch, x, y, y));
      assertThrows(SQLParserException.class, () -> plan(batch));
    }
  }

  @Test
  public void aLaterShardOrItsReplicaCanRejectTheEntirePlan() throws Exception {
    InsertStatement batch = batch(true);
    FragmentMeta high = fragment(null, null, -1, U, 1);
    FragmentMeta low = fragment(null, null, L, -1, 2);
    SQLParserException failure =
        assertThrows(SQLParserException.class, () -> plan(batch, high, low));
    assertTrue(failure.getMessage().contains("InfluxDB"));
    assertTrue(failure.getMessage().contains("CSV line: 9"));
    StorageUnitMeta master = new StorageUnitMeta("master", 1, "master", true);
    low.setMasterStorageUnit(master);
    assertEquals(2, plan(batch, high, low).size());
    master.addReplica(new StorageUnitMeta("replica", 2, "master", false));
    assertThrows(SQLParserException.class, () -> plan(batch, high, low));
    assertThrows(
        SQLParserException.class,
        () ->
            CHECK.delete(
                low,
                Arrays.asList(new KeyRange(L, L + 1), new KeyRange(-3, -2)),
                singletonList("*"),
                null));
    CHECK.delete(low, singletonList(new KeyRange(L, -1)), singletonList("us.*"), null);
    assertThrows(
        SQLParserException.class,
        () ->
            CHECK.delete(
                low,
                singletonList(new KeyRange(L, -1)),
                singletonList("us.*"),
                new BaseTagFilter("k", "v")));
    CHECK.delete(low, Collections.emptyList(), Arrays.asList("ms.d1.s1", "*"), null);
    // A replica that cannot drop a field must veto the plan before us.* is dispatched.
    assertThrows(
        SQLParserException.class,
        () -> CHECK.delete(low, Collections.emptyList(), singletonList("ms.d1.s1"), null));
    CHECK.delete(high, Collections.emptyList(), singletonList("ms.d1.s1"), null);
    CHECK.insert(low, L + 1);
    CHECK.insert(high, U - 1);
  }
}
