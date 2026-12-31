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

import cn.edu.tsinghua.iginx.auth.SessionManager;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.engine.physical.exception.NonExecutablePhysicalTaskException;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.exception.TooManyPhysicalTasksException;
import cn.edu.tsinghua.iginx.engine.physical.exception.UnconnectedStorageException;
import cn.edu.tsinghua.iginx.engine.physical.exception.UnexpectedOperatorException;
import cn.edu.tsinghua.iginx.engine.physical.exception.UnsupportedPhysicalTaskException;
import cn.edu.tsinghua.iginx.engine.physical.memory.MemoryPhysicalTaskDispatcher;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream.EmptyRowStream;
import cn.edu.tsinghua.iginx.engine.physical.optimizer.ReplicaDispatcher;
import cn.edu.tsinghua.iginx.engine.physical.storage.IStorage;
import cn.edu.tsinghua.iginx.engine.physical.storage.StorageManager;
import cn.edu.tsinghua.iginx.engine.physical.storage.StorageTaskThreadPoolExecutor;
import cn.edu.tsinghua.iginx.engine.physical.storage.domain.Column;
import cn.edu.tsinghua.iginx.engine.physical.storage.domain.DataArea;
import cn.edu.tsinghua.iginx.engine.physical.storage.execute.pushdown.strategy.NoPushDownStrategy;
import cn.edu.tsinghua.iginx.engine.physical.storage.execute.pushdown.strategy.PushDownStrategy;
import cn.edu.tsinghua.iginx.engine.physical.storage.execute.pushdown.strategy.PushDownStrategyFactory;
import cn.edu.tsinghua.iginx.engine.physical.storage.execute.stream.ShowColumnsRowStream;
import cn.edu.tsinghua.iginx.engine.physical.storage.queue.StoragePhysicalTaskQueue;
import cn.edu.tsinghua.iginx.engine.physical.storage.reconnect.StorageReconnectionManager;
import cn.edu.tsinghua.iginx.engine.physical.task.GlobalPhysicalTask;
import cn.edu.tsinghua.iginx.engine.physical.task.MemoryPhysicalTask;
import cn.edu.tsinghua.iginx.engine.physical.task.StoragePhysicalTask;
import cn.edu.tsinghua.iginx.engine.physical.task.TaskExecuteResult;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.SqlControl;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.operator.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.metadata.DefaultMetaManager;
import cn.edu.tsinghua.iginx.metadata.IMetaManager;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitState;
import cn.edu.tsinghua.iginx.metadata.hook.StorageEngineChangeHook;
import cn.edu.tsinghua.iginx.metadata.hook.StorageUnitHook;
import cn.edu.tsinghua.iginx.monitor.HotSpotMonitor;
import cn.edu.tsinghua.iginx.monitor.RequestsMonitor;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.schedulers.Schedulers;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class StoragePhysicalTaskExecutor {

  private static final Logger LOGGER = LoggerFactory.getLogger(StoragePhysicalTaskExecutor.class);

  private static final StoragePhysicalTaskExecutor INSTANCE = new StoragePhysicalTaskExecutor();

  private final IMetaManager metaManager = DefaultMetaManager.getInstance();

  private final StorageManager storageManager =
      new StorageManager(metaManager.getStorageEngineList());

  private final Map<String, StoragePhysicalTaskQueue> storageTaskQueues = new ConcurrentHashMap<>();

  private final Map<String, ExecutorService> dispatchers = new ConcurrentHashMap<>();

  private ReplicaDispatcher replicaDispatcher;

  /**
   * What holds the tasks of a replica storage unit back while the unit is repaired. During a repair
   * nothing but the repair writes to the unit, on any node: a write that got in between could be
   * overwritten with the older state the repair had read, or overwrite a newer one.
   */
  private static final class Gate {
    boolean repairing;
    // tasks handed to the storage and not finished yet
    int running;
    // when this node told the repair that it holds its writes back
    long acknowledgedAt;
    // Replica writes created before this are in the unit already: their master held them
    // when the last repair that completed read it.
    long coveredBefore;
    // The keys of the writes that the storage has in hand, first and last of each.
    final List<long[]> writing = new ArrayList<>();
    // What the writes weigh that wait for the repair that runs now.
    long held;

    boolean isWriting(long[] keys) {
      for (long[] other : writing) {
        if (keys[0] <= other[1] && other[0] <= keys[1]) {
          return true;
        }
      }
      return false;
    }
  }

  /** The first and the last key a write touches; null for what is not a write. */
  private static long[] keysOf(Operator op) {
    if (op instanceof Insert) {
      DataView data = ((Insert) op).getData();
      long first = Long.MAX_VALUE;
      long last = Long.MIN_VALUE;
      for (int i = 0; i < data.getKeySize(); i++) {
        first = Math.min(first, data.getKey(i));
        last = Math.max(last, data.getKey(i));
      }
      return first > last ? null : new long[] {first, last};
    }
    if (op instanceof Delete) {
      List<KeyRange> ranges = ((Delete) op).getKeyRanges();
      if (ranges == null || ranges.isEmpty()) {
        return new long[] {Long.MIN_VALUE, Long.MAX_VALUE};
      }
      long first = Long.MAX_VALUE;
      long last = Long.MIN_VALUE;
      for (KeyRange range : ranges) {
        first = Math.min(first, range.getActualBeginKey());
        last = Math.max(last, range.getActualEndKey());
      }
      return new long[] {first, last};
    }
    return null;
  }

  // Of its heap, what a node keeps waiting for one replica under repair. Beyond that the repair
  // is given up: the writes go to the replica as they are, and it is repaired again later.
  private static final long HELD_WRITES_LIMIT = Runtime.getRuntime().maxMemory() / 16;

  /** Roughly the memory a write keeps while it waits. */
  private static long weigh(Operator op) {
    long bytes = 2048; // the task, its context and what wraps its values
    if (op instanceof Insert) {
      DataView data = ((Insert) op).getData();
      bytes += (long) data.getKeySize() * data.getPathNum() * 48;
    }
    return bytes;
  }

  /** Counts one more write that waits for the repair of the unit; false if that is too many. */
  private boolean mayWait(String storageUnit, Operator op) {
    Gate gate = gateOf(storageUnit);
    if (gate == null) {
      return true;
    }
    synchronized (gate) {
      gate.held += weigh(op);
      return gate.held <= HELD_WRITES_LIMIT;
    }
  }

  private final Map<String, Gate> gates = new ConcurrentHashMap<>();

  private final ExecutorService acknowledger =
      Executors.newSingleThreadExecutor(
          runnable -> {
            Thread thread = new Thread(runnable, "replica-repair-ack");
            thread.setDaemon(true);
            return thread;
          });

  private final ReplicaRepairer replicaRepairer =
      new ReplicaRepairer(this::executeDirectly, metaManager);

  public ReplicaRepairer getReplicaRepairer() {
    return replicaRepairer;
  }

  private MemoryPhysicalTaskDispatcher memoryTaskExecutor;

  private final int maxCachedPhysicalTaskPerStorage =
      ConfigDescriptor.getInstance().getConfig().getMaxCachedPhysicalTaskPerStorage();

  private final boolean rejectWriteOnReplicaUnreachable =
      ConfigDescriptor.getInstance().getConfig().isRejectWriteOnReplicaUnreachable();

  private final boolean allowReadStaleReplica =
      ConfigDescriptor.getInstance().getConfig().isAllowReadStaleReplica();

  private StoragePhysicalTaskExecutor() {
    StorageUnitHook storageUnitHook =
        (before, after) -> {
          if (before == null && after != null) { // 新增加 du，处理这种事件，其他事件暂时不处理
            LOGGER.info("new storage unit {} come!", after.getId());
            String id = after.getId();
            boolean isDummy = after.isDummy();
            if (storageTaskQueues.containsKey(id)) {
              return;
            }
            storageTaskQueues.put(id, new StoragePhysicalTaskQueue());
            // 为拥有该分片的存储创建一个调度线程，用于调度任务执行
            ExecutorService dispatcher = Executors.newSingleThreadExecutor();
            long storageId = after.getStorageEngineId();
            dispatchers.put(id, dispatcher);
            dispatcher.submit(() -> runDispatcherTask(id, storageId, isDummy));
            LOGGER.info("process for new storage unit finished!");
          } else if (before != null && before == after) { // 副本存储单元的状态变了
            onReplicaState(after);
          }
        };
    StorageEngineChangeHook storageEngineChangeHook =
        (before, after) -> {
          if (before == null && after != null) { // 新增加存储，处理这种事件，其他事件暂时不处理
            if (after.getCreatedBy() != metaManager.getIginxId()
                && (!storageManager.addStorage(after)
                    || !DefaultMetaManager.getInstance()
                        .publishStorageConnections(Collections.singletonList(after)))) {
              StorageReconnectionManager.getInstance().addStorageEngine(after);
            }
          } else if (before != null && after == null) { // 删除引擎时，需要release（目前仅支持dummy & read only）
            try {
              StorageReconnectionManager.getInstance().removeStorageEngine(before);
              if (!storageManager.releaseStorage(before)) {
                LOGGER.error(
                    "Fail to release deleted storage engine. Please look into server log.");
              }
              LOGGER.info("Release storage with id={} succeeded.", before.getId());
            } catch (PhysicalException e) {
              LOGGER.error(
                  "unexpected exception during in releasing storage engine, please contact developer to check: ",
                  e);
            }
          }
        };
    metaManager.registerStorageEngineChangeHook(storageEngineChangeHook);
    metaManager.registerStorageUnitHook(storageUnitHook);
    List<StorageEngineMeta> storages = metaManager.getStorageEngineList();
    for (StorageEngineMeta storage : storages) {
      if (storage.isHasData()) {
        storageUnitHook.onChange(null, storage.getDummyStorageUnit());
      }
    }
  }

  private void runDispatcherTask(String id, long storageId, boolean isDummy) {
    try {
      StoragePhysicalTaskQueue taskQueue = storageTaskQueues.get(id);
      Pair<IStorage, ThreadPoolExecutor> p = storageManager.getStorage(storageId);
      boolean hasInitialized = p != null;
      while (true) {
        StoragePhysicalTask task = taskQueue.getTask();
        SqlControl control = task.getContext() == null ? null : task.getContext().getSqlControl();
        if (control != null && control.getCancellation() != null) {
          task.setResult(new TaskExecuteResult(new PhysicalException(control.getCancellation())));
          continue;
        }
        task.setStorageUnit(id);
        task.setDummyStorageUnit(isDummy);

        List<Operator> operators = task.getOperators();
        if (operators.isEmpty()) {
          task.setResult(new TaskExecuteResult(new NonExecutablePhysicalTaskException()));
          continue;
        }
        Operator op = operators.get(0);

        String storageUnit = task.getStorageUnit();
        StorageUnitMeta masterStorageUnit = task.getTargetFragment().getMasterStorageUnit();
        List<StorageUnitMeta> replicas = new ArrayList<>(masterStorageUnit.getReplicas());
        replicas.add(masterStorageUnit);
        switch (op.getType()) {
          case Project:
            if (!hasInitialized) {
              p = reconnectStorage(storageId);
              hasInitialized = p != null;
            }

            // 重连失败，尝试更换为副本中的数据
            if (!hasInitialized) {
              // 未找到可用的存储单元，查询失败
              if (!rerouteRead(task, storageUnit, true)) {
                List<Long> storageIds =
                    replicas.stream()
                        .map(StorageUnitMeta::getStorageEngineId)
                        .collect(Collectors.toList());
                task.setResult(new TaskExecuteResult(new UnconnectedStorageException(storageIds)));
                executeParentTaskIfNeed(task);
              }
              continue;
            }

            break;
          case Insert:
          case Delete:
            if (!hasInitialized) {
              p = reconnectStorage(storageId);
              if (p == null) { // 重连失败，则写入/删除失败
                task.setResult(
                    new TaskExecuteResult(
                        new UnconnectedStorageException(op.getType(), storageId)));
                if (task.isReplica()) {
                  metaManager.markReplicaStale(storageUnit);
                }
                failToExecuteInsertOrDelete(task, replicas);
                continue;
              }
              hasInitialized = true;
            }

            // 缺省情况下，副本连不上不影响写入：主副本写成功后把缺写的副本记为 STALE。
            // 已经写进主副本的写入（副本任务）无论如何都要尝试。
            if (task.isReplica() || !rejectWriteOnReplicaUnreachable) {
              break;
            }

            boolean existUnconnectedStorage =
                replicas.stream()
                    .anyMatch(
                        replica -> {
                          long replicaId = replica.getStorageEngineId();
                          // 写入/删除涉及的副本里有无法连接的存储且重连失败，则写入/删除失败
                          boolean unconnected =
                              !metaManager.isStorageEngineInConnection(replicaId)
                                  && reconnectStorage(replicaId) == null;
                          if (unconnected) {
                            task.setResult(
                                new TaskExecuteResult(
                                    new UnconnectedStorageException(op.getType(), replicaId)));
                          }
                          return unconnected;
                        });
            if (existUnconnectedStorage) {
              failToExecuteInsertOrDelete(task, replicas);
              continue;
            }

            break;
          default:
            task.setResult(new TaskExecuteResult(new UnsupportedPhysicalTaskException()));
            continue;
        }

        if (p.v.getQueue().size() > maxCachedPhysicalTaskPerStorage) {
          task.setResult(new TaskExecuteResult(new TooManyPhysicalTasksException(storageId)));
          if (task.isReplica()) {
            metaManager.markReplicaStale(storageUnit);
          }
          continue;
        }

        if (!task.getContext().isInternal() && isCancelled(task.getSessionId())) {
          if (control != null) control.cancel("SQL session closed.");
          task.setResult(new TaskExecuteResult(new PhysicalException("Session has been closed")));
          executeParentTaskIfNeed(task);
          LOGGER.warn("StoragePhysicalTask[sessionId={}] is cancelled.", task.getSessionId());
          continue;
        }

        Gate gate = isDummy ? null : gateOf(id);
        long[] keys = gate != null && task.isReplica() ? keysOf(op) : null;
        boolean covered = false;
        if (gate != null) {
          synchronized (gate) {
            while (true) {
              while (gate.repairing) {
                gate.wait();
              }
              if (task.isReplica() && task.getCreatedNanos() < gate.coveredBefore) {
                covered = true; // the repair brought it over
                break;
              }
              // The storage runs what it is handed on several threads, so two writes handed
              // over one after the other may arrive the other way round. To a master they come
              // from clients, and one that waits for its answer cannot overtake itself. To a
              // replica they come from this queue, many at once after a repair: a write to
              // keys that an earlier one still writes waits for it, or the older value could
              // land last.
              if (keys == null || !gate.isWriting(keys)) {
                break;
              }
              gate.wait(); // then look again: a repair may have begun meanwhile
            }
            if (!covered) {
              if (keys != null) {
                gate.writing.add(keys);
              }
              gate.running++;
            }
          }
        }
        if (covered) {
          task.setResult(new TaskExecuteResult());
          continue;
        }
        Pair<IStorage, ThreadPoolExecutor> pair = p;
        try {
          pair.v.execute(
              new StorageTaskThreadPoolExecutor.Request(
                  task.getContext(),
                  () -> {
                    try {
                      executeStorageTask(task, storageUnit, op, operators, pair);
                    } finally {
                      finished(gate, keys);
                    }
                  }));
        } catch (RuntimeException rejected) {
          finished(gate, keys);
          throw rejected;
        }
      }
    } catch (Exception e) {
      LOGGER.error(
          "unexpected exception during dispatcher storage task, please contact developer to check: ",
          e);
    }
  }

  private void executeStorageTask(
      StoragePhysicalTask task,
      String storageUnit,
      Operator op,
      List<Operator> operators,
      Pair<IStorage, ThreadPoolExecutor> pair) {
    TaskExecuteResult result = null;
    boolean handed = false; // whether the storage was handed a write
    long taskId = System.nanoTime();
    long startTime = System.currentTimeMillis();
    try (SqlControl.Scope ignored = SqlControl.enter(task.getContext())) {
      if (!task.getContext().isInternal() && isCancelled(task.getSessionId())) {
        throw new PhysicalException("Session has been closed");
      }
      FragmentMeta fragmentMeta = task.getTargetFragment();
      boolean isDummyStorageUnit = task.isDummyStorageUnit();
      DataArea dataArea =
          new DataArea(
              storageUnit,
              fragmentMeta.getKeyInterval(),
              isDummyStorageUnit && op instanceof Project && operators.size() == 1
                  ? task.getReadFilter()
                  : null);
      switch (op.getType()) {
        case Project:
          Project project = (Project) op;
          if (project.getPatterns().isEmpty()) {
            result =
                new NoPushDownStrategy()
                    .execute(
                        project,
                        operators,
                        dataArea,
                        pair.k,
                        isDummyStorageUnit,
                        task.getContext());
            break;
          }
          PushDownStrategy strategy =
              PushDownStrategyFactory.getStrategy(operators, pair.k, dataArea, isDummyStorageUnit);
          result =
              strategy.execute(
                  project, operators, dataArea, pair.k, isDummyStorageUnit, task.getContext());
          break;
        case Insert:
          handed = true;
          result = pair.k.executeInsert((Insert) op, dataArea);
          break;
        case Delete:
          if (((Delete) op).getPatterns().isEmpty()) {
            result = new TaskExecuteResult(new EmptyRowStream());
          } else {
            handed = true;
            result = pair.k.executeDelete((Delete) op, dataArea);
          }
          break;
        default:
          result = new TaskExecuteResult(new UnsupportedPhysicalTaskException());
      }
    } catch (Exception e) {
      // A connected engine can fail after initialization. Retry read-only tasks on each
      // remaining replica once; never replay a write or bypass an authorization failure.
      if (isConnectionLost(e)) {
        connectionLost(storageUnit);
      }
      if (op.getType() == OperatorType.Project
          && !task.isDummyStorageUnit()
          && isConnectionFailure(e)
          && rerouteRead(task, storageUnit, false)) return;
      LOGGER.error("execute task error: ", e);
      result = new TaskExecuteResult(new PhysicalException(e));
    } catch (Error e) {
      // Out of memory, most of the time. The request waits for the result of this task, and
      // this thread is the only one that knows there will be none: without the line below the
      // request would wait for ever. The result first, while there is little memory to spare.
      result = new TaskExecuteResult(new PhysicalException("storage task failed: " + e, e));
      try {
        LOGGER.error("execute task error: ", e);
      } catch (Error again) {
        // nothing left to write it with
      }
    }

    // An engine reports a failure either way: by throwing, or in its result.
    if (result != null
        && result.getException() != null
        && isConnectionLost(result.getException())) {
      connectionLost(storageUnit);
    }

    // Its master holds this write. Whatever kept it from the replica, the two differ from now on.
    if (task.isReplica() && result != null && result.getException() != null) {
      metaManager.markReplicaStale(storageUnit);
    }

    try {
      HotSpotMonitor.getInstance()
          .recordAfter(taskId, task.getTargetFragment(), task.getOperators().get(0).getType());
      RequestsMonitor.getInstance().record(task.getTargetFragment(), task.getOperators().get(0));
    } catch (Exception e) {
      LOGGER.error("Monitor catch error:", e);
    }

    long span = System.currentTimeMillis() - startTime;
    task.setSpan(span);
    task.setResult(result);

    executeParentTaskIfNeed(task);

    if (task.isNeedBroadcasting()) { // 需要传播
      boolean cancelled =
          task.getContext() != null
              && task.getContext().getSqlControl() != null
              && task.getContext().getSqlControl().getCancellation() != null;
      PhysicalException exception = result.getException();
      if (exception != null) {
        // A storage that reports a failure does not thereby say that nothing of the write
        // stayed: a commit can fail after the rows went in, a connection can break after the
        // request left. No replica is sent this write, so each may differ from here on. The
        // repair compares, and writes nothing where the storage in fact kept nothing.
        if (handed) {
          for (StorageUnitMeta unit : others(task.getTargetFragment(), task.getStorageUnit())) {
            metaManager.markReplicaStale(unit.getId());
          }
        }
        if (!cancelled) {
          LOGGER.error(
              "task {} will not broadcasting to replicas for the sake of exception",
              task,
              exception);
          task.setResult(new TaskExecuteResult(exception));
        }
      } else {
        for (StorageUnitMeta unit : others(task.getTargetFragment(), task.getStorageUnit())) {
          String replicaId = unit.getId();
          // The write is in this unit and will not reach that one: a request that was
          // cancelled does no more work, and an engine known to be away is not waited for.
          if (cancelled || !metaManager.isStorageEngineInConnection(unit.getStorageEngineId())) {
            metaManager.markReplicaStale(replicaId);
            continue;
          }
          StoragePhysicalTask replicaTask =
              new StoragePhysicalTask(
                  task.getOperators(), false, false, task.getContext().replicaContext());
          replicaTask.setReplica(true);
          StoragePhysicalTaskQueue queue = storageTaskQueues.get(replicaId);
          // A repair that outlasts what this node can keep waiting is given up: the writes
          // go to the replica as they are, and the replica is repaired again later.
          if (unit.state() == StorageUnitState.REPAIRING && !mayWait(replicaId, op)) {
            metaManager.markReplicaStale(replicaId);
          }
          queue.addTask(replicaTask);
          LOGGER.info("broadcasting task {} to {}", task, replicaId);
        }
      }
    }
  }

  /** The storage units of a fragment, without the one that a write went to. */
  private static List<StorageUnitMeta> others(FragmentMeta fragment, String written) {
    StorageUnitMeta master = fragment.getMasterStorageUnit();
    List<StorageUnitMeta> units = new ArrayList<>(master.getReplicas());
    units.add(master);
    units.removeIf(unit -> unit.getId().equals(written));
    return units;
  }

  /** The gate of a replica storage unit; a master storage unit is never repaired and has none. */
  private Gate gateOf(String storageUnit) {
    Gate gate = gates.get(storageUnit);
    if (gate != null) {
      return gate;
    }
    StorageUnitMeta unit = metaManager.getStorageUnit(storageUnit);
    if (unit == null || unit.isMaster() || unit.isDummy()) {
      return null;
    }
    gate = gates.computeIfAbsent(storageUnit, id -> new Gate());
    if (unit.state() == StorageUnitState.REPAIRING) {
      onReplicaState(unit); // a repair that began before this node knew the unit
    }
    return gate;
  }

  private static void finished(Gate gate, long[] keys) {
    if (gate != null) {
      synchronized (gate) {
        gate.running--;
        gate.writing.remove(keys);
        gate.notifyAll();
      }
    }
  }

  /** Follows the repair of a replica storage unit: hold the writes back, or let them go. */
  private void onReplicaState(StorageUnitMeta unit) {
    if (unit.isMaster() || unit.isDummy()) {
      return;
    }
    String id = unit.getId();
    Gate gate = gates.computeIfAbsent(id, key -> new Gate());
    StorageUnitState state = unit.state();
    synchronized (gate) {
      if (state != StorageUnitState.REPAIRING) {
        // Only what this node held back by its own acknowledgement is known to be covered.
        if (gate.repairing
            && state == StorageUnitState.SYNCED
            && gate.acknowledgedAt != Long.MAX_VALUE) {
          gate.coveredBefore = gate.acknowledgedAt;
        }
        gate.repairing = false;
        gate.held = 0;
        gate.notifyAll();
        return;
      }
      if (gate.repairing) {
        // The repair may be a new one that began before this node saw the last one end. It has
        // held its writes back all along, so what it said then holds for this one too.
        if (gate.acknowledgedAt != Long.MAX_VALUE) {
          acknowledger.execute(() -> metaManager.ackReplicaRepair(id));
        }
        return;
      }
      gate.repairing = true;
      gate.held = 0;
      gate.acknowledgedAt = Long.MAX_VALUE; // nothing is covered until it is acknowledged
    }
    acknowledger.execute(
        () -> {
          try {
            synchronized (gate) {
              // what the storage already has in hand may still land: wait for it
              while (gate.repairing && gate.running > 0) {
                gate.wait(1000);
              }
              if (!gate.repairing) {
                return;
              }
              gate.acknowledgedAt = System.nanoTime();
            }
            metaManager.ackReplicaRepair(id);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          } catch (RuntimeException e) {
            LOGGER.error("cannot acknowledge the repair of storage unit {}", id, e);
          }
        });
  }

  /**
   * Runs one operator on a storage unit at once, on the calling thread and past the queue of the
   * unit. Only the repair of a replica does that: the queue of the unit it writes to is held.
   */
  TaskExecuteResult executeDirectly(StorageUnitMeta unit, FragmentMeta fragment, Operator op) {
    Pair<IStorage, ThreadPoolExecutor> pair = storageManager.getStorage(unit.getStorageEngineId());
    if (pair == null) {
      return new TaskExecuteResult(
          new UnconnectedStorageException(op.getType(), unit.getStorageEngineId()));
    }
    DataArea dataArea = new DataArea(unit.getId(), fragment.getKeyInterval());
    try {
      switch (op.getType()) {
        case Project:
          return pair.k.executeProject((Project) op, dataArea);
        case Insert:
          return pair.k.executeInsert((Insert) op, dataArea);
        case Delete:
          return pair.k.executeDelete((Delete) op, dataArea);
        default:
          return new TaskExecuteResult(new UnsupportedPhysicalTaskException());
      }
    } catch (Exception e) {
      return new TaskExecuteResult(new PhysicalException(e));
    }
  }

  private MemoryPhysicalTask executeParentTaskIfNeed(StoragePhysicalTask task) {
    if (task.getFollowerTask() != null && task.isSync()) { // 只有同步任务才会影响后续任务的执行
      MemoryPhysicalTask followerTask = (MemoryPhysicalTask) task.getFollowerTask();
      boolean isFollowerTaskReady = followerTask.notifyParentReady();
      if (isFollowerTaskReady) {
        memoryTaskExecutor.addMemoryTask(followerTask);
      }
      return followerTask;
    }
    return null;
  }

  private void failToExecuteInsertOrDelete(
      StoragePhysicalTask task, List<StorageUnitMeta> replicas) {
    MemoryPhysicalTask followerTask = executeParentTaskIfNeed(task);
    if (followerTask == null) {
      return; // nobody waits for an asynchronous task, such as the copy of a write to a replica
    }
    for (StorageUnitMeta replica : replicas) {
      if (replica.getId().equals(task.getStorageUnit())) {
        continue;
      }
      followerTask.notifyParentReady();
    }
  }

  /** Returns the storage to be written, or null if it is not connected and cannot be now. */
  public IStorage getStorageForWrite(long id) {
    Pair<IStorage, ThreadPoolExecutor> storage = storageManager.getStorage(id);
    if (storage == null) {
      storage = reconnectStorage(id);
    }
    return storage == null ? null : storage.k;
  }

  private Pair<IStorage, ThreadPoolExecutor> reconnectStorage(long id) {
    Pair<IStorage, ThreadPoolExecutor> local = storageManager.getStorage(id);
    if (local != null && metaManager.isStorageEngineInConnection(id)) {
      return local;
    }

    StorageEngineMeta meta = metaManager.getStorageEngine(id);
    if (meta != null && storageManager.addStorage(meta)) {
      metaManager.addStorageConnection(Collections.singletonList(meta));
      LOGGER.info("Successfully reconnect to storage {}.", meta);
      return storageManager.getStorage(id);
    }
    return null;
  }

  /**
   * Sends a read that the given unit cannot serve to another unit of the same fragment: to one that
   * holds everything if there is one, else, if the configuration allows it, to a replica known to
   * have missed writes, with a warning in the answer. A replica under repair is never read.
   */
  private boolean rerouteRead(StoragePhysicalTask task, String failedUnit, boolean connectedOnly) {
    task.recordReadFailure(failedUnit);
    StorageUnitMeta master = task.getTargetFragment().getMasterStorageUnit();
    List<StorageUnitMeta> units = new ArrayList<>(master.getReplicas());
    units.add(master);
    StorageUnitMeta stale = null;
    for (StorageUnitMeta unit : units) {
      StoragePhysicalTaskQueue queue = storageTaskQueues.get(unit.getId());
      if (queue == null || task.hasReadFailure(unit.getId())) {
        continue;
      }
      long engine = unit.getStorageEngineId();
      if (connectedOnly
          && !metaManager.isStorageEngineInConnection(engine)
          && reconnectStorage(engine) == null) {
        continue;
      }
      if (unit.state() == StorageUnitState.SYNCED) {
        queue.addTask(task);
        return true;
      }
      if (unit.state() == StorageUnitState.STALE && stale == null) {
        stale = unit;
      }
    }
    if (stale == null || !allowReadStaleReplica) {
      return false;
    }
    String warning =
        String.format(
            "%s: storage unit %s may miss writes, master storage %d is unreachable.",
            RequestContext.STALE_REPLICA, stale.getId(), master.getStorageEngineId());
    LOGGER.warn(warning);
    if (task.getContext() != null) {
      task.getContext().setWarningMsg(warning);
    }
    storageTaskQueues.get(stale.getId()).addTask(task);
    return true;
  }

  /**
   * The engine of the unit stopped answering: say so to the cluster, which until now went on taking
   * it for connected, and leave coming back to the reconnection job.
   */
  private void connectionLost(String storageUnit) {
    StorageUnitMeta unit = metaManager.getStorageUnit(storageUnit);
    if (unit == null || unit.isDummy()) {
      return;
    }
    if (metaManager.removeStorageConnection(unit.getStorageEngineId())) {
      StorageEngineMeta engine = metaManager.getStorageEngine(unit.getStorageEngineId());
      if (engine != null) {
        StorageReconnectionManager.getInstance().addStorageEngine(engine);
      }
    }
  }

  /** A failure that tells the peer is gone, as opposed to one that only tells it is slow. */
  private static boolean isConnectionLost(Throwable error) {
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      if (cause instanceof java.net.SocketTimeoutException) return false;
      if (cause instanceof org.apache.thrift.transport.TTransportException
          && ((org.apache.thrift.transport.TTransportException) cause).getType()
              == org.apache.thrift.transport.TTransportException.TIMED_OUT) return false;
    }
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      if (cause instanceof org.apache.thrift.transport.TTransportException
          || cause instanceof java.net.SocketException
          || cause instanceof UnconnectedStorageException) return true;
    }
    return false;
  }

  private static boolean isConnectionFailure(Throwable error) {
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      if (cause instanceof org.apache.thrift.transport.TTransportException
          || cause instanceof java.net.SocketException
          || cause instanceof java.net.SocketTimeoutException
          || cause instanceof UnconnectedStorageException) return true;
    }
    return false;
  }

  private boolean isCancelled(long sessionId) {
    if (sessionId == 0) { // empty ctx
      return false;
    }
    return SessionManager.getInstance().isSessionClosed(sessionId);
  }

  public static StoragePhysicalTaskExecutor getInstance() {
    return INSTANCE;
  }

  public void commit(StoragePhysicalTask task) {
    commit(Collections.singletonList(task));
  }

  public void commitWithTargetStorageUnitId(StoragePhysicalTask task, String storageUnitId) {
    storageTaskQueues.get(storageUnitId).addTask(task);
  }

  public TaskExecuteResult executeGlobalTask(GlobalPhysicalTask task) {
    switch (task.getOperator().getType()) {
      case ShowColumns:
        long startTime = System.currentTimeMillis();
        TaskExecuteResult result = null;
        try (SqlControl.Scope ignored = SqlControl.enter(task.getContext())) {
          result = executeShowColumns((ShowColumns) task.getOperator());
        } catch (PhysicalException e) {
          result = new TaskExecuteResult(e);
          LOGGER.error("unexpected exception during execute show columns", e);
        }
        long span = System.currentTimeMillis() - startTime;
        task.setSpan(span);
        task.setResult(result);
        if (task.getFollowerTask() != null) {
          MemoryPhysicalTask followerTask = (MemoryPhysicalTask) task.getFollowerTask();
          boolean isFollowerTaskReady = followerTask.notifyParentReady();
          if (isFollowerTaskReady) {
            memoryTaskExecutor.addMemoryTask(followerTask);
          }
        }
        return result;
      default:
        return new TaskExecuteResult(
            new UnexpectedOperatorException("unknown op: " + task.getOperator().getType()));
    }
  }

  public TaskExecuteResult executeShowColumns(ShowColumns showColumns) throws PhysicalException {
    return new TaskExecuteResult(new ShowColumnsRowStream(iterateColumns(showColumns)));
  }

  public Iterator<Column> iterateColumns(ShowColumns showColumns) throws PhysicalException {
    if (showColumns.isEmptyResult()) {
      return Collections.<Column>emptyList().iterator();
    }
    List<StorageEngineMeta> storageEngineList = metaManager.getStorageEngineList();
    List<Flowable<Column>> allStreams = new ArrayList<>();

    if (ConfigDescriptor.getInstance().getConfig().getReplicaNum() > 0) {
      allStreams.add(Flowable.fromIterable(readReplicatedColumns(showColumns, storageEngineList)));
    } else
      for (StorageEngineMeta meta : storageEngineList) {
        Pair<IStorage, ThreadPoolExecutor> pair = storageManager.getStorage(meta.getId());
        if (pair == null || pair.k == null) {
          continue;
        }
        IStorage storage = pair.k;
        ThreadPoolExecutor executor = pair.v;

        Flowable<Column> stream =
            getColumnsFromStorage(showColumns, meta, storage)
                .subscribeOn(Schedulers.from(executor));

        allStreams.add(stream);
      }

    Flowable<Column> columnStream =
        Flowable.merge(allStreams, 20).distinct(Column::getPhysicalPath);

    int limit = showColumns.getLimit();
    int offset = showColumns.getOffset();
    if (offset > 0) {
      columnStream = columnStream.skip(offset);
    }
    if (limit < Integer.MAX_VALUE) {
      columnStream = columnStream.take(limit);
    }
    return columnStream.blockingIterable().iterator();
  }

  private List<Column> readReplicatedColumns(ShowColumns show, List<StorageEngineMeta> engines)
      throws PhysicalException {
    Map<StorageEngineMeta, Throwable> failures = new ConcurrentHashMap<>();
    Set<Long> completed = ConcurrentHashMap.newKeySet();
    List<Flowable<Column>> streams = new ArrayList<>();
    for (StorageEngineMeta engine : engines) {
      Pair<IStorage, ThreadPoolExecutor> storage = storageManager.getStorage(engine.getId());
      if (storage == null || storage.k == null) {
        failures.put(engine, new IllegalStateException("Storage is unavailable"));
        continue;
      }
      streams.add(
          Flowable.<Column>defer(() -> getColumnsFromStorage(show, engine, storage.k))
              .doOnComplete(() -> completed.add(engine.getId()))
              .onErrorResumeNext(
                  error -> {
                    if (!isConnectionFailure(error)) return Flowable.error(error);
                    failures.put(engine, error);
                    return Flowable.empty();
                  })
              .subscribeOn(Schedulers.from(storage.v)));
    }
    List<Column> columns;
    try {
      columns = Flowable.merge(streams, 20).toList().blockingGet();
    } catch (RuntimeException error) {
      throw new PhysicalException(error);
    }
    // Validate coverage before pagination. Never return a partial schema when a failed engine
    // holds unreplicated history or when every copy of any storage unit is unavailable.
    for (Map.Entry<StorageEngineMeta, Throwable> failure : failures.entrySet()) {
      if (!hasReadableColumnReplica(failure.getKey(), completed))
        throw new PhysicalException(failure.getValue());
    }
    return columns;
  }

  private boolean hasReadableColumnReplica(StorageEngineMeta failed, Set<Long> completed) {
    if (failed.isHasData()) return false;
    for (StorageUnitMeta unit : metaManager.getStorageUnits()) {
      if (unit.getStorageEngineId() != failed.getId()) continue;
      if (unit.isDummy()) return false;
      StorageUnitMeta master =
          unit.isMaster() ? unit : metaManager.getStorageUnit(unit.getMasterId());
      if (master == null) return false;
      if (!completed.contains(master.getStorageEngineId())
          && master.getReplicas().stream()
              .noneMatch(replica -> completed.contains(replica.getStorageEngineId()))) return false;
    }
    return true;
  }

  private Flowable<Column> getColumnsFromStorage(
      ShowColumns showColumns, StorageEngineMeta meta, IStorage storage) throws PhysicalException {
    Set<String> patterns = showColumns.getPathRegexSet();
    String schemaPrefix = meta.getSchemaPrefix();
    // schemaPrefix是在IGinX中定义的，数据源的路径中没有该前缀，因此需要剪掉patterns中前缀是schemaPrefix的部分
    patterns = StringUtils.cutSchemaPrefix(schemaPrefix, patterns);
    if (patterns.isEmpty()) {
      return Flowable.empty();
    }
    // 求patterns与dataPrefix的交集
    patterns = StringUtils.intersectDataPrefix(meta.getDataPrefix(), patterns);
    if (patterns.isEmpty()) {
      return Flowable.empty();
    }
    if (patterns.contains("*")) {
      patterns = Collections.emptySet();
    }
    Flowable<Column> stream = storage.getColumns(patterns, showColumns.getTagFilter());

    // 列名前加上schemaPrefix
    if (schemaPrefix != null) {
      return stream.map(
          col -> {
            col.setPath(schemaPrefix + "." + col.getPath());
            return col;
          });
    } else {
      return stream;
    }
  }

  public void commit(List<StoragePhysicalTask> tasks) {
    for (StoragePhysicalTask task : tasks) {
      if (replicaDispatcher == null) {
        storageTaskQueues
            .get(task.getTargetFragment().getMasterStorageUnitId())
            .addTask(task); // 默认情况下，异步写备，查询只查主
      } else {
        storageTaskQueues
            .get(replicaDispatcher.chooseReplica(task))
            .addTask(task); // 在优化策略提供了选择器的情况下，利用选择器提供的结果
      }
    }
  }

  public void init(
      MemoryPhysicalTaskDispatcher memoryTaskExecutor, ReplicaDispatcher replicaDispatcher) {
    this.memoryTaskExecutor = memoryTaskExecutor;
    this.replicaDispatcher = replicaDispatcher;
  }

  public StorageManager getStorageManager() {
    return storageManager;
  }
}
