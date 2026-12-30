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

import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.task.TaskExecuteResult;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawData;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawDataType;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RowDataView;
import cn.edu.tsinghua.iginx.engine.shared.operator.Delete;
import cn.edu.tsinghua.iginx.engine.shared.operator.Insert;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.metadata.IMetaManager;
import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.IginxMeta;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitState;
import cn.edu.tsinghua.iginx.metadata.utils.StorageEngineUtils;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.Bitmap;
import cn.edu.tsinghua.iginx.utils.ByteUtils;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Brings the replica storage units that missed writes (STALE) level with their master again, once
 * the storage engines of both are connected.
 *
 * <p>A repair holds every other write to the replica back, on all nodes, and makes the replica hold
 * what the master holds, one batch of keys at a time:
 *
 * <ol>
 *   <li>the unit goes from STALE to REPAIRING; every node stops handing tasks to it and says so;
 *   <li>the master is read in key order and compared with the same keys of the replica; where the
 *       two differ, the key range of the batch is deleted from the replica and the batch of the
 *       master is written to it;
 *   <li>the unit goes back to SYNCED, and the nodes run the writes that waited, in their order.
 * </ol>
 *
 * <p>The replica is never emptied first: it may be the only copy that can be read while the master
 * is away, and a repair that stops halfway leaves it no worse than it was, short of one batch. What
 * such a repair did is not lost either: the next one finds those keys equal and passes them by.
 *
 * <p>Whatever goes wrong, the unit goes back to STALE and is tried again at a later round.
 */
public class ReplicaRepairer {

  private static final Logger LOGGER = LoggerFactory.getLogger(ReplicaRepairer.class);

  private static final long ROUND_SECONDS = 30;

  private static final long ACKNOWLEDGE_MILLIS = 30_000;

  // For a node that joined while the replica was copied.
  private static final long LATE_ACKNOWLEDGE_MILLIS = 5_000;

  /** Runs an operator on a storage unit at once, past the queue of the unit. */
  interface Units {
    TaskExecuteResult execute(StorageUnitMeta unit, FragmentMeta fragment, Operator operator);
  }

  private final Units units;

  private final IMetaManager metaManager;

  private final int batchRows =
      (int) Math.max(1024, ConfigDescriptor.getInstance().getConfig().getMigrationBatchSize());

  private final ScheduledExecutorService worker =
      Executors.newSingleThreadScheduledExecutor(
          runnable -> {
            Thread thread = new Thread(runnable, "replica-repair");
            thread.setDaemon(true);
            return thread;
          });

  private static final long WATCH_SECONDS = 2;

  private final ScheduledExecutorService bystander =
      Executors.newSingleThreadScheduledExecutor(
          runnable -> {
            Thread thread = new Thread(runnable, "replica-repair-bystander");
            thread.setDaemon(true);
            return thread;
          });

  // The repairs seen at the last look, by a node that does not know the storage units yet.
  private final Set<String> seen = new HashSet<>();

  private final AtomicBoolean queued = new AtomicBoolean();

  // Units seen under repair with nobody repairing them, at the round before this one.
  private final Set<String> abandoned = new HashSet<>();

  // Rounds in which this node left a unit to the node its master lives on.
  private final Map<String, Integer> deferred = new HashMap<>();

  // The unit this node repairs right now; only the worker writes it.
  private volatile String repairing;

  ReplicaRepairer(Units units, IMetaManager metaManager) {
    this.units = units;
    this.metaManager = metaManager;
    worker.scheduleWithFixedDelay(this::round, ROUND_SECONDS, ROUND_SECONDS, TimeUnit.SECONDS);
    bystander.scheduleWithFixedDelay(
        this::acknowledgeAsBystander, WATCH_SECONDS, WATCH_SECONDS, TimeUnit.SECONDS);
  }

  /**
   * A node learns the storage units with its first request. Until then it is told of no repair, and
   * it has nothing to hold back either: it cannot write to a unit it does not know, and when it
   * learns the unit it learns that the unit is under repair. It says so here, so that the repair
   * does not wait for it in vain.
   */
  private void acknowledgeAsBystander() {
    try {
      List<StorageUnitMeta> known = metaManager.getStorageUnits();
      if (known != null) {
        for (StorageUnitMeta unit : known) {
          if (!unit.isDummy()) {
            bystander.shutdown(); // from now on the changes of the units arrive by themselves
            return;
          }
        }
      }
      Set<String> repairs = metaManager.listReplicaRepairs();
      for (String unit : repairs) {
        // Not at first sight: by the second look the unit is marked as under repair for sure.
        if (seen.contains(unit)) {
          metaManager.ackReplicaRepair(unit);
        }
      }
      seen.clear();
      seen.addAll(repairs);
    } catch (Exception | Error e) {
      LOGGER.warn("cannot look for repairs of storage units: ", e);
    }
  }

  /** Something changed that may make a repair possible, such as an engine that came back. */
  public void kick() {
    if (queued.compareAndSet(false, true)) {
      worker.execute(
          () -> {
            queued.set(false);
            round();
          });
    }
  }

  private void round() {
    try {
      List<StorageUnitMeta> units = metaManager.getStorageUnits();
      if (units == null) {
        return;
      }
      for (StorageUnitMeta unit : units) {
        if (unit.isMaster() || unit.isDummy()) {
          continue;
        }
        if (unit.state() == StorageUnitState.STALE) {
          abandoned.remove(unit.getId());
          repair(unit);
        } else if (unit.state() == StorageUnitState.REPAIRING) {
          giveUpIfAbandoned(unit);
        } else {
          abandoned.remove(unit.getId());
          deferred.remove(unit.getId());
        }
      }
    } catch (Exception | Error e) {
      LOGGER.error("round of replica repair failed: ", e);
    }
  }

  /** A repair whose node died would hold the writes to the unit back for ever. */
  private void giveUpIfAbandoned(StorageUnitMeta unit) {
    String id = unit.getId();
    // The record of a repair goes with the node that runs it, so a unit under repair without
    // one has lost its node. A record of this node that it is not working on is a leftover.
    Pair<Long, Set<Long>> repair = metaManager.getReplicaRepair(id);
    boolean alive =
        repair != null && (repair.k != metaManager.getIginxId() || id.equals(repairing));
    if (alive) {
      abandoned.remove(id);
      return;
    }
    if (abandoned.add(id)) {
      return; // seen for the first time: look again at the next round
    }
    abandoned.remove(id);
    if (repair != null) {
      metaManager.endReplicaRepair(id);
    }
    if (metaManager.changeReplicaState(
        id, EnumSet.of(StorageUnitState.REPAIRING), StorageUnitState.STALE)) {
      LOGGER.warn("repair of storage unit {} was abandoned by its node and is given up", id);
    }
  }

  /**
   * The nodes a repair waits for: those that can still write to a storage unit. The member list may
   * hold nodes that are gone, and with etcd it holds every node there ever was. So of the nodes
   * registered at one address only the last one counts, and a node that this one cannot reach is
   * not waited for.
   *
   * @param reachable the nodes this one reaches, null if it has not looked yet
   */
  static Set<Long> required(List<IginxMeta> members, long self, Set<Long> reachable) {
    Map<String, Long> last = new HashMap<>();
    for (IginxMeta iginx : members) {
      last.merge(iginx.getIp() + ":" + iginx.getPort(), iginx.getId(), Math::max);
    }
    Set<Long> ids = new TreeSet<>();
    for (long id : last.values()) {
      if (id == self || reachable == null || reachable.contains(id)) {
        ids.add(id);
      }
    }
    return ids;
  }

  private Set<Long> required() {
    long self = metaManager.getIginxId();
    return required(metaManager.getIginxList(), self, metaManager.getIginxConnectivity().get(self));
  }

  /** Whether the record of the repair of the unit is still the one this node opened. */
  private boolean owns(String id) {
    Pair<Long, Set<Long>> repair = metaManager.getReplicaRepair(id);
    return repair != null && repair.k == metaManager.getIginxId();
  }

  private void repair(StorageUnitMeta replica) {
    String id = replica.getId();
    StorageUnitMeta master = metaManager.getStorageUnit(replica.getMasterId());
    if (master == null
        || !metaManager.isStorageEngineInConnection(master.getStorageEngineId())
        || !metaManager.isStorageEngineInConnection(replica.getStorageEngineId())) {
      return; // not yet: one of the two cannot be reached from here
    }
    // The master is read in one go by a node that reaches it over the network, and row by row
    // by the node it lives on: leave the first rounds to that node.
    StorageEngineMeta masterEngine = metaManager.getStorageEngine(master.getStorageEngineId());
    if (masterEngine != null
        && !StorageEngineUtils.isLocal(masterEngine)
        && deferred.merge(id, 1, Integer::sum) <= 2) {
      return;
    }
    deferred.remove(id);
    if (!metaManager.beginReplicaRepair(id)) {
      return; // another node repairs it
    }
    boolean started = false;
    long begin = System.currentTimeMillis();
    try {
      if (!metaManager.changeReplicaState(
          id, EnumSet.of(StorageUnitState.STALE), StorageUnitState.REPAIRING)) {
        return;
      }
      started = true;
      repairing = id;
      LOGGER.info("repair of storage unit {} from {} begins", id, master.getId());
      awaitAcknowledgements(id, ACKNOWLEDGE_MILLIS);
      // A node that stood still for long loses the record of its repair, and another node may
      // have begun the repair anew: from then on this one must not touch the replica.
      Units guarded =
          (unit, fragment, operator) ->
              unit == replica && operator.getType() != OperatorType.Project && !owns(id)
                  ? new TaskExecuteResult(
                      new PhysicalException(
                          "the repair of storage unit " + id + " is no longer of this node"))
                  : units.execute(unit, fragment, operator);
      long compared = 0;
      long written = 0;
      for (FragmentMeta fragment : metaManager.getFragmentsByStorageUnit(master.getId())) {
        long[] rows = copy(guarded, fragment, master, replica, batchRows);
        compared += rows[0];
        written += rows[1];
      }
      // a node that came meanwhile holds its writes back as well, or the copy does not count
      awaitAcknowledgements(id, LATE_ACKNOWLEDGE_MILLIS);
      if (metaManager.changeReplicaState(
          id, EnumSet.of(StorageUnitState.REPAIRING), StorageUnitState.SYNCED)) {
        started = false;
        LOGGER.info(
            "repair of storage unit {} is complete: {} rows compared, {} written, in {} ms",
            id,
            compared,
            written,
            System.currentTimeMillis() - begin);
      }
    } catch (Exception | Error e) {
      LOGGER.warn("repair of storage unit {} failed and will be tried again: ", id, e);
    } finally {
      repairing = null;
      // Not if the repair is another node's by now: that node looks after it.
      if (owns(id)) {
        if (started) {
          // does nothing if a write that missed the unit meanwhile already set it to STALE
          metaManager.changeReplicaState(
              id, EnumSet.of(StorageUnitState.REPAIRING), StorageUnitState.STALE);
        }
        metaManager.endReplicaRepair(id);
      }
    }
  }

  private void awaitAcknowledgements(String id, long millis)
      throws PhysicalException, InterruptedException {
    long end = System.currentTimeMillis() + millis;
    while (true) {
      Pair<Long, Set<Long>> repair = metaManager.getReplicaRepair(id);
      if (repair == null || repair.k != metaManager.getIginxId()) {
        throw new PhysicalException(
            "the repair of storage unit " + id + " is no longer of this node");
      }
      Set<Long> missing = required();
      missing.removeAll(repair.v);
      if (missing.isEmpty()) {
        return;
      }
      if (System.currentTimeMillis() > end) {
        throw new PhysicalException("no acknowledgement of the repair from iginx " + missing);
      }
      Thread.sleep(100);
    }
  }

  private static RowStream rows(TaskExecuteResult result) throws PhysicalException {
    if (result.getException() != null) {
      throw result.getException();
    }
    return result.getRowStream();
  }

  private static void check(StorageUnitMeta replica, TaskExecuteResult result)
      throws PhysicalException {
    if (result.getException() != null) {
      throw result.getException();
    }
    if (replica.state() != StorageUnitState.REPAIRING) {
      throw new PhysicalException(
          "storage unit " + replica.getId() + " is " + replica.state() + ", the repair stops");
    }
  }

  /**
   * Makes the replica hold, of the fragment, what the master holds. The two are compared one batch
   * of keys at a time, and only where they differ the replica is written to: the key range of the
   * batch is cleared and the rows of the master are written. A replica that missed little is
   * therefore read, hardly written, and a repair that was stopped does not start from nothing.
   *
   * @return the rows of the master that were compared, and those that were written to the replica
   */
  static long[] copy(
      Units units,
      FragmentMeta fragment,
      StorageUnitMeta master,
      StorageUnitMeta replica,
      int batchRows)
      throws PhysicalException {
    ColumnsInterval columns = fragment.getColumnsInterval();
    KeyInterval keys = fragment.getKeyInterval();
    Project all = new Project(new FragmentSource(fragment), Collections.singletonList("*"), null);
    long compared = 0;
    long written = 0;
    try (RowStream source = rows(units.execute(master, fragment, all))) {
      List<Integer> picked = new ArrayList<>();
      List<Field> fields = new ArrayList<>();
      if (source != null) {
        List<Field> header = source.getHeader().getFields();
        for (int i = 0; i < header.size(); i++) {
          if (columns.isContain(header.get(i).getName())) {
            picked.add(i);
            fields.add(header.get(i));
          }
        }
      }
      List<Long> batchKeys = new ArrayList<>();
      List<Object[]> batchValues = new ArrayList<>();
      boolean more = source != null && !fields.isEmpty();
      long from = keys.getStartKey();
      while (true) {
        batchKeys.clear();
        batchValues.clear();
        while (more && batchKeys.size() < batchRows) {
          if (!source.hasNext()) {
            more = false;
            break;
          }
          Row row = source.next();
          // The engine is asked for the keys of the fragment; do not rely on it for what is
          // deleted from the replica next.
          if (row.getKey() < keys.getStartKey()
              || (row.getKey() >= keys.getEndKey() && keys.getEndKey() != Long.MAX_VALUE)) {
            continue;
          }
          Object[] values = new Object[picked.size()];
          boolean any = false;
          for (int i = 0; i < values.length; i++) {
            values[i] = row.getValues()[picked.get(i)];
            any |= values[i] != null;
          }
          if (any) {
            batchKeys.add(row.getKey());
            batchValues.add(values);
          }
        }
        // The batch stands for the keys up to its last row; the last one for the rest of the
        // fragment, where the replica must hold nothing more.
        long to;
        if (more) {
          to = batchKeys.get(batchKeys.size() - 1);
        } else if (keys.getEndKey() == Long.MAX_VALUE) {
          to = Long.MAX_VALUE;
        } else {
          to = keys.getEndKey() - 1;
        }
        if (from > to) {
          break;
        }
        compared += batchKeys.size();
        if (level(units, fragment, replica, fields, from, to, batchKeys, batchValues)) {
          written += batchKeys.size();
        }
        if (!more || to == Long.MAX_VALUE) {
          break;
        }
        from = to + 1;
      }
    }
    return new long[] {compared, written};
  }

  private static boolean same(Object left, Object right) {
    if (left == null || right == null) {
      return left == right;
    }
    if (left instanceof byte[] && right instanceof byte[]) {
      return java.util.Arrays.equals((byte[]) left, (byte[]) right);
    }
    return left.equals(right);
  }

  /**
   * Makes the replica hold, of the keys from..to of the fragment, exactly the given rows of the
   * master. Returns whether the replica had to be written to.
   */
  private static boolean level(
      Units units,
      FragmentMeta fragment,
      StorageUnitMeta replica,
      List<Field> fields,
      long from,
      long to,
      List<Long> batchKeys,
      List<Object[]> batchValues)
      throws PhysicalException {
    ColumnsInterval columns = fragment.getColumnsInterval();
    // Only these keys are read from the replica: it may live on another node, and what a node
    // reads from another one arrives in one piece.
    FragmentMeta window =
        new FragmentMeta(
            columns,
            new KeyInterval(from, to == Long.MAX_VALUE ? Long.MAX_VALUE : to + 1),
            fragment.getMasterStorageUnitId());
    Project read = new Project(new FragmentSource(window), Collections.singletonList("*"), null);
    Set<String> paths = new TreeSet<>();
    for (Field field : fields) {
      paths.add(field.getName());
    }
    boolean equal = true;
    try (RowStream held = rows(units.execute(replica, window, read))) {
      if (held != null) {
        List<Field> header = held.getHeader().getFields();
        Map<String, Integer> position = new HashMap<>();
        for (int i = 0; i < header.size(); i++) {
          if (columns.isContain(header.get(i).getName())) {
            position.put(header.get(i).getFullName(), i);
            paths.add(header.get(i).getName());
          }
        }
        // where the replica has each column of the master, and the columns only it has
        int[] there = new int[fields.size()];
        Set<Integer> extra = new HashSet<>(position.values());
        for (int i = 0; i < there.length; i++) {
          Integer at = position.get(fields.get(i).getFullName());
          there[i] = at == null ? -1 : at;
          extra.remove(at);
        }
        int next = 0;
        while (equal && held.hasNext()) {
          Row row = held.next();
          if (row.getKey() < from || row.getKey() > to) {
            continue;
          }
          Object[] values = row.getValues();
          boolean any = false;
          for (int at : position.values()) {
            any |= values[at] != null;
          }
          if (!any) {
            continue;
          }
          if (next >= batchKeys.size() || batchKeys.get(next) != row.getKey()) {
            equal = false;
            break;
          }
          Object[] expected = batchValues.get(next++);
          for (int i = 0; equal && i < there.length; i++) {
            equal = same(expected[i], there[i] < 0 ? null : values[there[i]]);
          }
          for (int at : extra) {
            equal &= values[at] == null;
          }
        }
        equal &= next == batchKeys.size();
      } else {
        equal = batchKeys.isEmpty();
      }
    }
    if (equal || paths.isEmpty()) {
      return false;
    }
    Operator delete =
        new Delete(
            new FragmentSource(fragment),
            Collections.singletonList(new KeyRange(from, true, to, true)),
            new ArrayList<>(paths),
            null);
    check(replica, units.execute(replica, fragment, delete));
    if (batchKeys.isEmpty()) {
      return true;
    }

    List<String> names = new ArrayList<>();
    List<Map<String, String>> tags = new ArrayList<>();
    List<DataType> types = new ArrayList<>();
    for (Field field : fields) {
      names.add(field.getName());
      tags.add(field.getTags());
      types.add(field.getType());
    }
    List<ByteBuffer> values = new ArrayList<>();
    List<Bitmap> bitmaps = new ArrayList<>();
    List<ByteBuffer> bitmapBuffers = new ArrayList<>();
    for (Object[] row : batchValues) {
      values.add(ByteUtils.getRowByteBuffer(row, types));
      Bitmap bitmap = new Bitmap(row.length);
      for (int i = 0; i < row.length; i++) {
        if (row[i] != null) {
          bitmap.mark(i);
        }
      }
      bitmaps.add(bitmap);
      bitmapBuffers.add(ByteBuffer.wrap(bitmap.getBytes()));
    }
    RawData data =
        new RawData(
            names,
            tags,
            new ArrayList<>(batchKeys),
            ByteUtils.getRowValuesByDataType(values, types, bitmapBuffers),
            types,
            bitmaps,
            RawDataType.NonAlignedRow);
    RowDataView view = new RowDataView(data, 0, names.size(), 0, batchKeys.size());
    Operator insert = new Insert(new FragmentSource(fragment), view);
    check(replica, units.execute(replica, fragment, insert));
    return true;
  }
}
