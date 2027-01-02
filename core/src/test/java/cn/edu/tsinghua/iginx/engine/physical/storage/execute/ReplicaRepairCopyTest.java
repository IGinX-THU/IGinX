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
package cn.edu.tsinghua.iginx.engine.physical.storage.execute;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.physical.task.TaskExecuteResult;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.write.BitmapView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.operator.Delete;
import cn.edu.tsinghua.iginx.engine.shared.operator.Insert;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitState;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The copy of a repair: the replica ends up holding what the master holds, and is written to only
 * where the two differ.
 */
public class ReplicaRepairCopyTest {

  /** A storage unit in memory: key to path to value. Every column is a LONG. */
  private static final class Unit {
    final TreeMap<Long, TreeMap<String, Long>> rows = new TreeMap<>();
    final List<String> operations = new ArrayList<>();
    final List<String> reads = new ArrayList<>();
    int failAtOperation = -1;

    void put(long key, String path, long value) {
      rows.computeIfAbsent(key, k -> new TreeMap<>()).put(path, value);
    }

    /** The rows of a key interval; as with the engines, an end at the last key has no bound. */
    TaskExecuteResult project(KeyInterval interval) {
      reads.add(interval.getStartKey() + ".." + interval.getEndKey());
      Map<Long, TreeMap<String, Long>> rows =
          interval.getEndKey() == Long.MAX_VALUE
              ? this.rows.tailMap(interval.getStartKey(), true)
              : this.rows.subMap(interval.getStartKey(), true, interval.getEndKey(), false);
      TreeSet<String> paths = new TreeSet<>();
      rows.values().forEach(row -> paths.addAll(row.keySet()));
      List<Field> fields = new ArrayList<>();
      for (String path : paths) fields.add(new Field(path, DataType.LONG));
      Header header = new Header(Field.KEY, fields);
      List<Row> result = new ArrayList<>();
      for (Map.Entry<Long, TreeMap<String, Long>> row : rows.entrySet()) {
        Object[] values = new Object[fields.size()];
        int i = 0;
        for (String path : paths) values[i++] = row.getValue().get(path);
        result.add(new Row(header, row.getKey(), values));
      }
      return new TaskExecuteResult(new Table(header, result));
    }

    TaskExecuteResult execute(Operator operator) {
      if (operations.size() == failAtOperation) {
        operations.add("failed");
        return new TaskExecuteResult(new PhysicalException("connection reset"));
      }
      if (operator instanceof Delete) {
        Delete delete = (Delete) operator;
        for (KeyRange range : delete.getKeyRanges()) {
          operations.add("delete " + range.getActualBeginKey() + ".." + range.getActualEndKey());
          for (TreeMap<String, Long> row :
              rows.subMap(range.getActualBeginKey(), true, range.getActualEndKey(), true)
                  .values()) {
            row.keySet().removeAll(delete.getPatterns());
          }
        }
        rows.values().removeIf(Map::isEmpty);
      } else {
        DataView data = ((Insert) operator).getData();
        operations.add("insert " + data.getKeySize());
        for (int i = 0; i < data.getKeySize(); i++) {
          BitmapView bitmap = data.getBitmapView(i);
          int index = 0;
          for (int j = 0; j < data.getPathNum(); j++) {
            if (bitmap.get(j)) {
              put(data.getKey(i), data.getPath(j), (Long) data.getValue(i, index++));
            }
          }
        }
      }
      return new TaskExecuteResult();
    }
  }

  private final StorageUnitMeta masterMeta =
      new StorageUnitMeta("unit0000000000", 0, "unit0000000000", true);
  private final StorageUnitMeta replicaMeta =
      new StorageUnitMeta("unit0000000001", 1, "unit0000000000", false);
  private Unit master;
  private Unit replica;
  private ReplicaRepairer.Units units;

  @BeforeEach
  public void setUp() {
    master = new Unit();
    replica = new Unit();
    replicaMeta.setState(StorageUnitState.REPAIRING);
    units =
        (unit, fragment, operator) -> {
          Unit target = unit == masterMeta ? master : replica;
          return operator instanceof Project
              ? target.project(fragment.getKeyInterval())
              : target.execute(operator);
        };
  }

  private static FragmentMeta fragment(String from, String to, long start, long end) {
    return new FragmentMeta(from, to, start, end);
  }

  /** The rows that were written to the replica. */
  private long copy(FragmentMeta fragment, int batch) throws PhysicalException {
    return ReplicaRepairer.copy(units, fragment, masterMeta, replicaMeta, batch)[1];
  }

  /** A replica that holds what its master holds is read and not written to. */
  @Test
  public void replicaThatHoldsTheSameIsNotWrittenTo() throws Exception {
    for (long key = 0; key < 100; key++) {
      master.put(key, "t.a", key);
      replica.put(key, "t.a", key);
      if (key % 3 == 0) {
        master.put(key, "t.b", -key);
        replica.put(key, "t.b", -key);
      }
    }
    long[] rows =
        ReplicaRepairer.copy(
            units, fragment(null, null, 0, Long.MAX_VALUE), masterMeta, replicaMeta, 16);
    assertEquals(100, rows[0]);
    assertEquals(0, rows[1]);
    assertTrue(replica.operations.isEmpty());
  }

  /** Only the batches in which the two differ are written, whatever the difference is. */
  @Test
  public void onlyTheBatchesThatDifferAreWritten() throws Exception {
    for (long key = 0; key < 100; key++) {
      master.put(key, "t.a", key);
      replica.put(key, "t.a", key);
    }
    master.put(5, "t.a", -5); // another value, in the batch 0..9
    master.put(57, "t.b", 1); // a column more, in 50..59
    replica.put(71, "t.c", 1); // a column the master does not have, in 70..79
    replica.rows.remove(88L); // a row the replica lacks, in 80..89
    master.rows.remove(95L); // a row the master no longer has, in the last batch
    assertEquals(49, copy(fragment(null, null, 0, Long.MAX_VALUE), 10));
    assertEquals(master.rows, replica.rows);
    assertEquals(
        Arrays.asList(
            "delete 0..9",
            "insert 10",
            "delete 50..59",
            "insert 10",
            "delete 70..79",
            "insert 10",
            "delete 80..89",
            "insert 10",
            // a delete names its keys as [from, to): the largest long is the end of the last
            // fragment and not a key
            "delete 90..9223372036854775806",
            "insert 9"),
        replica.operations);
  }

  /** The replica may live on another node: it is read one batch of keys at a time. */
  @Test
  public void replicaIsReadOneBatchOfKeysAtATime() throws Exception {
    for (long key = 0; key < 30; key++) {
      master.put(key, "t.a", key);
      replica.put(key, "t.a", key);
    }
    copy(fragment(null, null, 0, 1000), 10);
    assertEquals(Arrays.asList("0..10", "10..20", "20..30", "30..1000"), replica.reads);
    assertEquals(1, master.reads.size());
  }

  /** The case of the report: the replica lacks the rows written while its node was down. */
  @Test
  public void rowsWrittenWhileTheReplicaWasAwayAreBroughtOver() throws Exception {
    master.put(1, "t.v", 10);
    master.put(2, "t.v", 20);
    replica.put(1, "t.v", 10);
    assertEquals(2, copy(fragment(null, null, 0, Long.MAX_VALUE), 1024));
    assertEquals(master.rows, replica.rows);
  }

  @Test
  public void whatTheMasterDeletedOrOverwroteMeanwhileGoesFromTheReplica() throws Exception {
    for (long key = 0; key < 50; key++) {
      master.put(key, "t.a", key);
      replica.put(key, "t.a", key);
    }
    master.rows.remove(7L); // a row deleted
    master.rows.subMap(40L, 50L).clear(); // the tail deleted
    master.put(20, "t.a", -1); // a value overwritten
    master.put(21, "t.b", 5); // a column added
    replica.put(60, "t.a", 60); // beyond the last row of the master
    for (long key = 0; key < 50; key++) replica.put(key, "t.gone", 1); // a column dropped
    copy(fragment(null, null, 0, Long.MAX_VALUE), 8);
    assertEquals(master.rows, replica.rows);
    assertFalse(replica.rows.containsKey(7L));
    assertFalse(replica.rows.containsKey(60L));
  }

  @Test
  public void emptyMasterEmptiesTheReplica() throws Exception {
    replica.put(1, "t.v", 1);
    replica.put(900, "t.v", 2);
    assertEquals(0, copy(fragment(null, null, 0, Long.MAX_VALUE), 4));
    assertTrue(replica.rows.isEmpty());
  }

  @Test
  public void nothingAtAllIsNothingToDo() throws Exception {
    assertEquals(0, copy(fragment(null, null, 0, Long.MAX_VALUE), 4));
    assertTrue(replica.operations.isEmpty());
  }

  /** A unit may hold other fragments: their columns and their keys are not touched. */
  @Test
  public void onlyTheColumnsAndKeysOfTheFragmentAreReplaced() throws Exception {
    for (long key : new long[] {5, 150, 250}) {
      master.put(key, "a.x", key);
      master.put(key, "m.y", key * 2);
      replica.put(key, "a.x", -key);
      replica.put(key, "m.y", -key);
    }
    copy(fragment("m", "n", 100, 200), 4);
    assertEquals(Long.valueOf(300), replica.rows.get(150L).get("m.y")); // repaired
    assertEquals(Long.valueOf(-150), replica.rows.get(150L).get("a.x")); // another column shard
    assertEquals(Long.valueOf(-5), replica.rows.get(5L).get("m.y")); // another key shard
    assertEquals(Long.valueOf(-250), replica.rows.get(250L).get("m.y"));
  }

  /** Each batch clears the keys up to its last row, the last one the rest: no gap is left. */
  @Test
  public void batchesClearTheirOwnKeyRangeAndTheRestIsClearedLast() throws Exception {
    for (long key = 10; key <= 50; key += 10) master.put(key, "t.v", key);
    copy(fragment(null, null, 0, 1000), 2);
    assertEquals(
        Arrays.asList(
            "delete 0..20", "insert 2", "delete 21..40", "insert 2", "delete 41..999", "insert 1"),
        replica.operations);
  }

  @Test
  public void lastPossibleKeyIsCopiedWithoutOverflow() throws Exception {
    master.put(Long.MAX_VALUE, "t.v", 1);
    master.put(3, "t.v", 2);
    replica.put(Long.MAX_VALUE - 1, "t.v", 9);
    copy(fragment(null, null, 0, Long.MAX_VALUE), 1);
    assertEquals(master.rows, replica.rows);
  }

  /**
   * A repair that stops halfway leaves the replica no worse than before, short of one batch: what
   * was replaced equals the master, the rest is what the replica held.
   */
  @Test
  public void repairThatStopsHalfwayKeepsWhatTheReplicaHeld() throws Exception {
    Map<Long, Long> before = new HashMap<>();
    for (long key = 0; key < 100; key++) {
      master.put(key, "t.v", key);
      if (key % 10 != 9) {
        replica.put(key, "t.v", key);
        before.put(key, key);
      }
    }
    replica.failAtOperation = 7; // the insert of the fourth batch
    assertThrows(PhysicalException.class, () -> copy(fragment(null, null, 0, Long.MAX_VALUE), 10));
    for (long key = 0; key < 30; key++) {
      assertEquals(master.rows.get(key), replica.rows.get(key)); // the three batches done
    }
    for (long key = 40; key < 100; key++) {
      assertEquals(before.containsKey(key), replica.rows.containsKey(key)); // not reached
    }
    assertTrue(before.size() - replica.rows.size() <= 10); // at most the one batch is missing
    assertNotEquals(master.rows, replica.rows);
  }

  /** A write that missed the replica during the repair set it to STALE: the repair stops. */
  @Test
  public void repairStopsOnceTheUnitIsNoLongerUnderRepair() throws Exception {
    for (long key = 0; key < 20; key++) master.put(key, "t.v", key);
    replicaMeta.setState(StorageUnitState.STALE);
    assertThrows(PhysicalException.class, () -> copy(fragment(null, null, 0, Long.MAX_VALUE), 5));
    assertTrue(replica.operations.size() <= 1);
  }
}
