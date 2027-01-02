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
import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.exception.UnconnectedStorageException;
import cn.edu.tsinghua.iginx.engine.physical.storage.IStorage;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawDataType;
import cn.edu.tsinghua.iginx.engine.shared.operator.Delete;
import cn.edu.tsinghua.iginx.engine.shared.operator.Insert;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.sql.statement.InsertStatement;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

public class WritePreflightTest {
  private static final long L = Long.MIN_VALUE + 1;
  private static final long U = Long.MAX_VALUE;
  /** Storage 3 is not connected. A replica on it refuses the plan. */
  static final WritePreflight CHECK = preflight(true);

  /** The same, with rejectWriteOnReplicaUnreachable=false, which is the default. */
  private static final WritePreflight LENIENT = preflight(false);

  private static WritePreflight preflight(boolean rejectUnconnectedReplica) {
    return new WritePreflight(
        id ->
            new StorageEngineMeta(
                id, "localhost", 0, Collections.emptyMap(), StorageEngineType.filesystem, 0),
        id -> id == 3 ? null : storage(id == 2),
        rejectUnconnectedReplica);
  }

  /** The strict storage cannot keep the lowest key or delete a single column. */
  private static IStorage storage(boolean strict) {
    return (IStorage)
        Proxy.newProxyInstance(
            IStorage.class.getClassLoader(),
            new Class<?>[] {IStorage.class},
            (proxy, method, args) -> {
              switch (method.getName()) {
                case "checkInsert":
                  if (strict && (long) args[0] == L) throw new PhysicalException("lowest key");
                  return null;
                case "checkDelete":
                  if (strict && !((Delete) args[0]).getPatterns().contains("*")) {
                    throw new PhysicalException("single column");
                  }
                  return null;
                default:
                  throw new AssertionError(method.getName());
              }
            });
  }

  private static Delete delete(FragmentMeta fragment, String... paths) {
    return Delete.dropColumns(new FragmentSource(fragment), Arrays.asList(paths), null);
  }

  static FragmentMeta fragment(String start, String end, long left, long right, long id) {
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
      insert.setRowPositions("CSV line", Arrays.asList(9L, 8L));
      insert.sortRows(insert.sortColumns(), false);
    } else {
      insert.sortData();
    }
    return insert;
  }

  private static List<Source> plan(InsertStatement batch, FragmentMeta... fragments)
      throws PhysicalException {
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
      assertThrows(PhysicalException.class, () -> plan(batch, x, x));
      assertThrows(PhysicalException.class, () -> plan(batch, x, empty));
      assertThrows(PhysicalException.class, () -> plan(batch, x, y, y));
      assertThrows(PhysicalException.class, () -> plan(batch));
    }
  }

  @Test
  public void aLaterShardOrItsReplicaCanRejectTheEntirePlan() throws Exception {
    InsertStatement batch = batch(true);
    FragmentMeta high = fragment(null, null, -1, U, 1);
    FragmentMeta low = fragment(null, null, L, -1, 2);
    PhysicalException failure = assertThrows(PhysicalException.class, () -> plan(batch, high, low));
    assertTrue(failure.getMessage().contains("Storage engine 2: lowest key"));
    assertTrue(failure.getMessage().contains("CSV line: 9"));
    StorageUnitMeta master = new StorageUnitMeta("master", 1, "master", true);
    low.setMasterStorageUnit(master);
    assertEquals(2, plan(batch, high, low).size());
    master.addReplica(new StorageUnitMeta("replica", 2, "master", false));
    assertThrows(PhysicalException.class, () -> plan(batch, high, low));
    // A replica that cannot drop a column must veto the plan before anything is dispatched.
    assertThrows(PhysicalException.class, () -> CHECK.delete(low, delete(low, "ms.d1.s1")));
    CHECK.delete(low, delete(low, "ms.d1.s1", "*"));
    CHECK.delete(high, delete(high, "ms.d1.s1"));
    CHECK.insert(low, L + 1, -2);
    CHECK.insert(high, -1, U - 1);
  }

  /** With rejectWriteOnReplicaUnreachable=true. */
  @Test
  public void anUnconnectedReplicaRejectsTheEntirePlan() throws Exception {
    InsertStatement batch = batch(true);
    FragmentMeta high = fragment(null, null, -1, U, 1);
    FragmentMeta low = fragment(null, null, L, -1, 1);
    assertEquals(2, plan(batch, high, low).size());
    low.getMasterStorageUnit().addReplica(new StorageUnitMeta("replica", 3, "unit1", false));
    PhysicalException failure =
        assertThrows(UnconnectedStorageException.class, () -> plan(batch, high, low));
    assertEquals("Insert task failed for unconnected storage: 3", failure.getMessage());
    assertThrows(
        UnconnectedStorageException.class, () -> CHECK.delete(low, delete(low, "ms.d1.s1")));
  }

  /**
   * By default a replica whose storage is away does not keep a write out: the master takes it, and
   * the replica is marked STALE and repaired when its storage is back.
   */
  @Test
  public void anUnconnectedReplicaIsLeftOutOfTheCheckByDefault() throws Exception {
    InsertStatement batch = batch(true);
    FragmentMeta high = fragment(null, null, -1, U, 1);
    FragmentMeta low = fragment(null, null, L, -1, 1);
    low.getMasterStorageUnit().addReplica(new StorageUnitMeta("replica", 3, "unit1", false));
    assertEquals(
        2, InsertSections.plan(batch, singletonList(Arrays.asList(high, low)), LENIENT).size());
    LENIENT.delete(low, delete(low, "ms.d1.s1"));
    LENIENT.insert(low, L + 1, -2);
  }

  /** The master has to take the write: without its storage there is none, whatever the setting. */
  @Test
  public void anUnconnectedMasterRejectsThePlanInEitherCase() throws Exception {
    FragmentMeta away = fragment(null, null, L, U, 3);
    for (WritePreflight check : Arrays.asList(CHECK, LENIENT)) {
      PhysicalException failure =
          assertThrows(UnconnectedStorageException.class, () -> check.insert(away, 0, 1));
      assertEquals("Insert task failed for unconnected storage: 3", failure.getMessage());
      assertThrows(
          UnconnectedStorageException.class, () -> check.delete(away, delete(away, "ms.d1.s1")));
    }
  }

  /** A replica that is there is asked, and can still refuse the plan for what it cannot do. */
  @Test
  public void aConnectedReplicaStillVetoesByDefault() throws Exception {
    FragmentMeta fragment = fragment(null, null, L, U, 1);
    StorageUnitMeta master = fragment.getMasterStorageUnit();
    master.addReplica(new StorageUnitMeta("away", 3, "unit1", false));
    LENIENT.delete(fragment, delete(fragment, "ms.d1.s1"));
    master.addReplica(new StorageUnitMeta("strict", 2, "unit1", false));
    PhysicalException failure =
        assertThrows(
            PhysicalException.class, () -> LENIENT.delete(fragment, delete(fragment, "ms.d1.s1")));
    assertTrue(failure.getMessage().contains("Storage engine 2: single column"));
    assertThrows(PhysicalException.class, () -> LENIENT.insert(fragment, L, 0));
    LENIENT.insert(fragment, L + 1, 0);
  }
}
