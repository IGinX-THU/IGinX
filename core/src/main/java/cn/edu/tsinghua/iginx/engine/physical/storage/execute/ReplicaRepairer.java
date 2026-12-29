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
 * <p>A repair holds every other write to the replica back, on all nodes, and replaces what the
 * replica holds by what the master holds, one batch of keys at a time:
 *
 * <ol>
 *   <li>the unit goes from STALE to REPAIRING; every node stops handing tasks to it and says so;
 *   <li>the master is read in key order, and for each batch the key range of the batch is deleted
 *       from the replica and the batch is written to it;
 *   <li>the unit goes back to SYNCED, and the nodes run the writes that waited.
 * </ol>
 *
 * <p>The replica is never emptied first: it may be the only copy that can be read while the master
 * is away, and a repair that stops halfway leaves it no worse than it was, short of one batch.
 *
 * <p>Whatever goes wrong, the unit goes back to STALE and is tried again at a later round.
 */
public class ReplicaRepairer {

  private static final Logger LOGGER = LoggerFactory.getLogger(ReplicaRepairer.class);

  private static final long ROUND_SECONDS = 30;

  private static final long ACKNOWLEDGE_MILLIS = 30_000;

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
        }
      }
    } catch (Exception | Error e) {
      LOGGER.error("round of replica repair failed: ", e);
    }
  }

  /** A repair whose node died would hold the writes to the unit back for ever. */
  private void giveUpIfAbandoned(StorageUnitMeta unit) {
    String id = unit.getId();
    Pair<Long, Set<Long>> repair = metaManager.getReplicaRepair(id);
    boolean alive =
        repair != null
            && (repair.k == metaManager.getIginxId() ? id.equals(repairing) : isMember(repair.k));
    if (alive) {
      abandoned.remove(id);
      return;
    }
    if (abandoned.add(id)) {
      return; // seen for the first time: its node may be about to write its record
    }
    abandoned.remove(id);
    if (metaManager.changeReplicaState(
        id, EnumSet.of(StorageUnitState.REPAIRING), StorageUnitState.STALE)) {
      LOGGER.warn("repair of storage unit {} was abandoned by its node and is given up", id);
      metaManager.endReplicaRepair(id);
    }
  }

  private boolean isMember(long iginxId) {
    for (IginxMeta iginx : metaManager.getIginxList()) {
      if (iginx.getId() == iginxId) {
        return true;
      }
    }
    return false;
  }

  private Set<Long> members() {
    Set<Long> ids = new HashSet<>();
    for (IginxMeta iginx : metaManager.getIginxList()) {
      ids.add(iginx.getId());
    }
    return ids;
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
      Set<Long> members = members();
      if (!metaManager.changeReplicaState(
          id, EnumSet.of(StorageUnitState.STALE), StorageUnitState.REPAIRING)) {
        return;
      }
      started = true;
      repairing = id;
      LOGGER.info("repair of storage unit {} from {} begins", id, master.getId());
      awaitAcknowledgements(id, members);
      long rows = 0;
      for (FragmentMeta fragment : metaManager.getFragmentsByStorageUnit(master.getId())) {
        rows += copy(units, fragment, master, replica, batchRows);
      }
      if (!members.equals(members())) {
        throw new PhysicalException("the members of the cluster changed during the repair");
      }
      if (metaManager.changeReplicaState(
          id, EnumSet.of(StorageUnitState.REPAIRING), StorageUnitState.SYNCED)) {
        started = false;
        LOGGER.info(
            "repair of storage unit {} is complete: {} rows in {} ms",
            id,
            rows,
            System.currentTimeMillis() - begin);
      }
    } catch (Exception | Error e) {
      LOGGER.warn("repair of storage unit {} failed and will be tried again: ", id, e);
    } finally {
      repairing = null;
      if (started) {
        // does nothing if a write that missed the unit meanwhile already set it to STALE
        metaManager.changeReplicaState(
            id, EnumSet.of(StorageUnitState.REPAIRING), StorageUnitState.STALE);
      }
      metaManager.endReplicaRepair(id);
    }
  }

  private void awaitAcknowledgements(String id, Set<Long> members)
      throws PhysicalException, InterruptedException {
    long end = System.currentTimeMillis() + ACKNOWLEDGE_MILLIS;
    while (true) {
      Pair<Long, Set<Long>> repair = metaManager.getReplicaRepair(id);
      if (repair != null && repair.v.containsAll(members)) {
        return;
      }
      if (System.currentTimeMillis() > end) {
        Set<Long> missing = new TreeSet<>(members);
        if (repair != null) {
          missing.removeAll(repair.v);
        }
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

  /** Replaces what the replica holds of the fragment by what the master holds; the rows copied. */
  static long copy(
      Units units,
      FragmentMeta fragment,
      StorageUnitMeta master,
      StorageUnitMeta replica,
      int batchRows)
      throws PhysicalException {
    ColumnsInterval columns = fragment.getColumnsInterval();
    KeyInterval keys = fragment.getKeyInterval();
    Project all = new Project(new FragmentSource(fragment), Collections.singletonList("*"), null);

    // The paths to clear: those of the master, and those only the replica still has.
    Set<String> paths = new TreeSet<>();
    try (RowStream there = rows(units.execute(replica, fragment, all))) {
      if (there != null) {
        for (Field field : there.getHeader().getFields()) {
          if (columns.isContain(field.getName())) {
            paths.add(field.getName());
          }
        }
      }
    }

    long copied = 0;
    try (RowStream source = rows(units.execute(master, fragment, all))) {
      List<Integer> picked = new ArrayList<>();
      List<String> names = new ArrayList<>();
      List<Map<String, String>> tags = new ArrayList<>();
      List<DataType> types = new ArrayList<>();
      if (source != null) {
        List<Field> fields = source.getHeader().getFields();
        for (int i = 0; i < fields.size(); i++) {
          Field field = fields.get(i);
          if (columns.isContain(field.getName())) {
            picked.add(i);
            names.add(field.getName());
            tags.add(field.getTags());
            types.add(field.getType());
            paths.add(field.getName());
          }
        }
      }
      if (paths.isEmpty()) {
        return 0;
      }
      List<String> patterns = new ArrayList<>(paths);
      List<Long> batchKeys = new ArrayList<>();
      List<Object[]> batchValues = new ArrayList<>();
      long from = keys.getStartKey();
      boolean open = true; // whether keys from "from" on are still to be cleared
      while (source != null && !names.isEmpty() && source.hasNext()) {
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
        if (!any) {
          continue;
        }
        batchKeys.add(row.getKey());
        batchValues.add(values);
        if (batchKeys.size() >= batchRows) {
          long last = batchKeys.get(batchKeys.size() - 1);
          replace(
              units, fragment, replica, patterns, names, tags, types, from, batchKeys, batchValues);
          copied += batchKeys.size();
          batchKeys.clear();
          batchValues.clear();
          open = last != Long.MAX_VALUE;
          from = last + 1;
        }
      }
      if (!batchKeys.isEmpty()) {
        long last = batchKeys.get(batchKeys.size() - 1);
        replace(
            units, fragment, replica, patterns, names, tags, types, from, batchKeys, batchValues);
        copied += batchKeys.size();
        open = last != Long.MAX_VALUE;
        from = last + 1;
      }
      // what the replica holds beyond the last row of the master
      if (open && from < keys.getEndKey()) {
        clear(
            units, fragment, replica, patterns, new KeyRange(from, true, keys.getEndKey(), false));
      } else if (open && keys.getEndKey() == Long.MAX_VALUE) {
        clear(units, fragment, replica, patterns, new KeyRange(from, true, Long.MAX_VALUE, true));
      }
    }
    return copied;
  }

  private static void clear(
      Units units,
      FragmentMeta fragment,
      StorageUnitMeta replica,
      List<String> patterns,
      KeyRange range)
      throws PhysicalException {
    Operator delete =
        new Delete(new FragmentSource(fragment), Collections.singletonList(range), patterns, null);
    check(replica, units.execute(replica, fragment, delete));
  }

  private static void replace(
      Units units,
      FragmentMeta fragment,
      StorageUnitMeta replica,
      List<String> patterns,
      List<String> names,
      List<Map<String, String>> tags,
      List<DataType> types,
      long from,
      List<Long> batchKeys,
      List<Object[]> batchValues)
      throws PhysicalException {
    long last = batchKeys.get(batchKeys.size() - 1);
    clear(units, fragment, replica, patterns, new KeyRange(from, true, last, true));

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
  }
}
