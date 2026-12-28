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
package cn.edu.tsinghua.iginx.metadata;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MIN_VAL;
import static cn.edu.tsinghua.iginx.engine.shared.source.EmptySource.EMPTY_SOURCE;
import static cn.edu.tsinghua.iginx.thrift.DataType.LONG;
import static java.util.Collections.singletonList;
import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.OperatorMemoryExecutor;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.naive.NaiveOperatorMemoryExecutor;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream.StreamOperatorMemoryExecutor;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.PathUnion;
import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.metadata.exception.MetaStorageException;
import cn.edu.tsinghua.iginx.metadata.storage.IMetaStorage;
import cn.edu.tsinghua.iginx.metadata.utils.FragmentUtils;
import cn.edu.tsinghua.iginx.sql.DeletePredicate;
import cn.edu.tsinghua.iginx.sql.TestUtils;
import cn.edu.tsinghua.iginx.sql.statement.DeleteStatement;
import java.lang.reflect.Proxy;
import java.util.*;
import java.util.ArrayList;
import java.util.List;
import org.junit.Test;

public class SignedFragmentCoverageTest {
  @Test
  public void fillOnlyGapsAcrossDifferentColumnCuts() throws Exception {
    StorageUnitMeta owner = new StorageUnitMeta("old", 7, "old", true);
    owner.addReplica(new StorageUnitMeta("oldReplica", 8, "old", false));
    Map<String, StorageUnitMeta> units = new HashMap<>();
    units.put(owner.getId(), owner);
    Map<ColumnsInterval, List<FragmentMeta>> fragments = new HashMap<>();
    FragmentMeta original = new FragmentMeta(null, null, 0, Long.MAX_VALUE, owner);
    FragmentMeta left = new FragmentMeta(null, "b", KEY_MIN_VAL, 0, owner);
    FragmentMeta partial = new FragmentMeta("b", "d", -1, 0, owner);
    for (FragmentMeta fragment : Arrays.asList(original, left, partial)) {
      fragments.put(fragment.getColumnsInterval(), new ArrayList<>(singletonList(fragment)));
    }
    List<FragmentMeta> added = new ArrayList<>();
    IMetaStorage storage =
        (IMetaStorage)
            Proxy.newProxyInstance(
                IMetaStorage.class.getClassLoader(),
                new Class<?>[] {IMetaStorage.class},
                (proxy, method, args) -> {
                  switch (method.getName()) {
                    case "addStorageUnit":
                      return "unit" + units.size();
                    case "updateStorageUnit":
                      return null;
                    case "addFragment":
                      added.add((FragmentMeta) args[0]);
                      return null;
                    default:
                      throw new AssertionError(method);
                  }
                });
    SignedFragmentCoverage.complete(storage, units, fragments, 1);
    SignedFragmentCoverage.complete(storage, units, fragments, 1);
    assertEquals(2, added.size());
    assertEquals(new FragmentMeta("b", "d", KEY_MIN_VAL, -1), added.get(0));
    assertEquals(new FragmentMeta("d", null, KEY_MIN_VAL, 0), added.get(1));
    assertEquals(5, units.size());
    for (FragmentMeta fragment : added) {
      StorageUnitMeta master = fragment.getMasterStorageUnit();
      assertNotEquals(owner.getId(), master.getId());
      assertEquals(7L, master.getStorageEngineId());
      assertEquals(8L, master.getReplicas().get(0).getStorageEngineId());
      assertEquals(master.getId(), master.getReplicas().get(0).getMasterId());
    }
    assertSame(owner, original.getMasterStorageUnit());
    assertEquals(new KeyInterval(0, Long.MAX_VALUE), original.getKeyInterval());
  }

  @Test
  public void missingZeroOwnerFailsBeforeAnyBackfill() throws Exception {
    IMetaStorage storage =
        (IMetaStorage)
            Proxy.newProxyInstance(
                IMetaStorage.class.getClassLoader(),
                new Class<?>[] {IMetaStorage.class},
                (proxy, method, args) -> {
                  throw new AssertionError(method);
                });
    StorageUnitMeta owner = new StorageUnitMeta("old", 7, "old", true);
    Map<String, StorageUnitMeta> units = Collections.singletonMap(owner.getId(), owner);
    FragmentMeta left = new FragmentMeta(null, "b", 0, Long.MAX_VALUE, owner);
    FragmentMeta dummy = new FragmentMeta("b", null, 0, Long.MAX_VALUE, owner);
    dummy.setDummyFragment(true);
    Map<ColumnsInterval, List<FragmentMeta>> fragments = new HashMap<>();
    fragments.put(dummy.getColumnsInterval(), singletonList(dummy));
    SignedFragmentCoverage.complete(storage, units, fragments, 1);

    // The left range needs a prefix, but the later range has no managed owner at zero.
    fragments.put(left.getColumnsInterval(), singletonList(left));
    for (FragmentMeta right :
        Arrays.asList(
            new FragmentMeta("b", null, 1, Long.MAX_VALUE, owner),
            new FragmentMeta("b", null, -1, 0, owner))) {
      fragments.put(right.getColumnsInterval(), Arrays.asList(dummy, right));
      MetaStorageException error =
          assertThrows(
              MetaStorageException.class,
              () -> SignedFragmentCoverage.complete(storage, units, fragments, 1));
      assertTrue(error.getMessage().contains("key 0"));
      assertEquals(singletonList(left), fragments.get(left.getColumnsInterval()));
    }
  }

  private static List<OperatorMemoryExecutor> executors() {
    return Arrays.asList(
        NaiveOperatorMemoryExecutor.getInstance(), StreamOperatorMemoryExecutor.getInstance());
  }

  private static RowStream legacyScan(OperatorMemoryExecutor executor) throws PhysicalException {
    Header a = new Header(Field.KEY, singletonList(new Field("nk.a", LONG)));
    Header c = new Header(Field.KEY, singletonList(new Field("nk.c", LONG)));
    Header both = new Header(Field.KEY, Arrays.asList(a.getField(0), c.getField(0)));
    // a: [L,0); c: [L,-1) backfill and [-1,0) history; both: [0,U).
    RowStream rows =
        new Table(
            a,
            Arrays.asList(new Row(a, -2, new Object[] {10L}), new Row(a, -1, new Object[] {11L})));
    for (Row row :
        Arrays.asList(
            new Row(c, -2, new Object[] {20L}),
            new Row(c, -1, new Object[] {21L}),
            new Row(both, 0, new Object[] {12L, 22L}))) {
      rows =
          executor.executeBinaryOperator(
              new PathUnion(EMPTY_SOURCE, EMPTY_SOURCE), rows, new Table(row), null);
    }
    return rows;
  }

  @Test
  public void differentColumnCutsPreserveNotInMatch() throws Exception {
    for (OperatorMemoryExecutor executor : executors()) {
      try (RowStream rows = legacyScan(executor)) {
        for (long key = -2; key <= 0; key++) {
          assertTrue(rows.hasNext());
          Row row = rows.next();
          assertEquals(key, row.getKey());
          assertArrayEquals(new Object[] {12 + key, 22 + key}, row.getValues());
        }
        assertFalse(rows.hasNext());
      }
      DeleteStatement delete =
          (DeleteStatement)
              TestUtils.buildStatement(
                  "DELETE FROM dst.v WHERE KEY NOT IN (SELECT KEY FROM nk WHERE a=10 AND c=20);");
      List<Object> keys = new ArrayList<>();
      try (RowStream rows = legacyScan(executor)) {
        while (rows.hasNext()) {
          Row row = rows.next();
          if (Arrays.equals(new Object[] {10L, 20L}, row.getValues())) {
            keys.add(row.getKey());
          }
        }
      }
      DeletePredicate.resolve(delete, query -> keys);
      assertEquals(
          Arrays.asList(new KeyRange(KEY_MIN_VAL, -2), new KeyRange(-1, Long.MAX_VALUE)),
          delete.getKeyRanges());
    }
  }

  @Test
  public void conflictingPathUnionValuesFailInsteadOfOverwriting() {
    Header header = new Header(Field.KEY, singletonList(new Field("nk.a", LONG)));
    for (OperatorMemoryExecutor executor : executors()) {
      assertThrows(
          PhysicalException.class,
          () -> {
            try (RowStream rows =
                executor.executeBinaryOperator(
                    new PathUnion(EMPTY_SOURCE, EMPTY_SOURCE),
                    new Table(new Row(header, -2, new Object[] {10L})),
                    new Table(new Row(header, -2, new Object[] {11L})),
                    null)) {
              rows.next();
            }
          });
    }
  }

  @Test
  public void restoredHistoryIsOrderedWithoutDuplicatingSpanningFragments() {
    FragmentMeta first = new FragmentMeta(null, null, KEY_MIN_VAL, -1);
    FragmentMeta crossing = new FragmentMeta(null, null, -1, 1);
    FragmentMeta active = new FragmentMeta(null, null, 1, Long.MAX_VALUE);
    assertEquals(
        Arrays.asList(first, crossing, active),
        DefaultMetaManager.mergeHistory(
            Arrays.asList(crossing, active), Arrays.asList(crossing, first)));
  }

  @Test
  public void pruningExcludesTouchingAndEmptyRanges() {
    FragmentMeta negative = new FragmentMeta(null, null, KEY_MIN_VAL, 0);
    FragmentMeta positive = new FragmentMeta(null, null, 0, Long.MAX_VALUE);
    assertTrue(FragmentUtils.mayMatchKeys(negative, singletonList(new KeyRange(-1, 0))));
    assertFalse(FragmentUtils.mayMatchKeys(positive, singletonList(new KeyRange(-1, 0))));
    assertFalse(FragmentUtils.mayMatchKeys(negative, singletonList(new KeyRange(0, 1))));
    assertFalse(FragmentUtils.mayMatchKeys(negative, singletonList(new KeyRange(-1, -1))));
    assertTrue(FragmentUtils.mayMatchKeys(negative, Collections.emptyList()));
    assertEquals(Long.MAX_VALUE, KeyInterval.getDefaultKeyInterval().getSpan());
  }
}
