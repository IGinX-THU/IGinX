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
import static cn.edu.tsinghua.iginx.metadata.utils.IdUtils.generateDummyStorageUnitId;
import static cn.edu.tsinghua.iginx.metadata.utils.ReshardStatus.EXECUTING;
import static cn.edu.tsinghua.iginx.metadata.utils.ReshardStatus.NON_RESHARDING;
import static cn.edu.tsinghua.iginx.metadata.utils.StorageEngineUtils.checkEmbeddedStorageExtraParams;
import static cn.edu.tsinghua.iginx.utils.HostUtils.convertHostNameToHostAddress;
import static cn.edu.tsinghua.iginx.utils.HostUtils.isValidHost;

import cn.edu.tsinghua.iginx.conf.Config;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.conf.Constants;
import cn.edu.tsinghua.iginx.engine.physical.storage.StorageManager;
import cn.edu.tsinghua.iginx.exception.SessionException;
import cn.edu.tsinghua.iginx.metadata.cache.DefaultMetaCache;
import cn.edu.tsinghua.iginx.metadata.cache.IMetaCache;
import cn.edu.tsinghua.iginx.metadata.entity.*;
import cn.edu.tsinghua.iginx.metadata.exception.MetaStorageException;
import cn.edu.tsinghua.iginx.metadata.hook.StorageEngineChangeHook;
import cn.edu.tsinghua.iginx.metadata.hook.StorageUnitHook;
import cn.edu.tsinghua.iginx.metadata.storage.IMetaStorage;
import cn.edu.tsinghua.iginx.metadata.storage.etcd.ETCDMetaStorage;
import cn.edu.tsinghua.iginx.metadata.storage.zk.ZooKeeperMetaStorage;
import cn.edu.tsinghua.iginx.metadata.utils.ReshardStatus;
import cn.edu.tsinghua.iginx.monitor.HotSpotMonitor;
import cn.edu.tsinghua.iginx.monitor.RequestsMonitor;
import cn.edu.tsinghua.iginx.policy.simple.ColumnCalDO;
import cn.edu.tsinghua.iginx.session.Session;
import cn.edu.tsinghua.iginx.sql.statement.InsertStatement;
import cn.edu.tsinghua.iginx.thrift.AuthType;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import cn.edu.tsinghua.iginx.thrift.UserType;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.utils.SnowFlakeUtils;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DefaultMetaManager implements IMetaManager {

  private static final Logger LOGGER = LoggerFactory.getLogger(DefaultMetaManager.class);
  private static final Config config = ConfigDescriptor.getInstance().getConfig();
  private static volatile DefaultMetaManager INSTANCE;
  private final IMetaCache cache;
  private final UserChangeTracker userChanges;

  private final IMetaStorage storage;
  private final List<StorageEngineChangeHook> storageEngineChangeHooks;
  private final List<StorageUnitHook> storageUnitHooks;
  private final RemoteMetaChanges remoteChanges;
  private IginxMembership membership;
  private volatile long id;

  // Exclusive upper bound of notified writes. Migration padding is applied only when requested.
  private final AtomicLong maxActiveEndKey = new AtomicLong(Long.MIN_VALUE);
  private AtomicInteger maxActiveEndKeyStatisticsCounter = new AtomicInteger(0);

  // 重分片状态
  private ReshardStatus reshardStatus = NON_RESHARDING;

  // 在重分片过程中，是否为提出者
  private boolean isProposer = false;

  private List<StorageEngineMeta> storageEngineListFromConf = new ArrayList<>();

  private DefaultMetaManager() {
    cache = DefaultMetaCache.getInstance();
    userChanges =
        new UserChangeTracker(
            (username, user) -> {
              if (user == null) cache.removeUser(username);
              else cache.addOrUpdateUser(user);
              cn.edu.tsinghua.iginx.auth.SessionManager.userChanged(username, user);
            });

    switch (config.getMetaStorage()) {
      case Constants.ZOOKEEPER_META:
        LOGGER.info("use zookeeper as meta storage.");
        storage = ZooKeeperMetaStorage.getInstance();
        break;
      case Constants.FILE_META:
        LOGGER.error("file as meta storage has depreciated.");
        storage = null;
        System.exit(-1);
        break;
      case Constants.ETCD_META:
        LOGGER.info("use etcd as meta storage");
        storage = ETCDMetaStorage.getInstance();
        break;
      default:
        // without configuration, file storage should be the safe choice
        LOGGER.info("unknown meta storage " + config.getMetaStorage());
        storage = null;
        System.exit(-1);
    }

    storageEngineChangeHooks = Collections.synchronizedList(new ArrayList<>());
    storageUnitHooks = Collections.synchronizedList(new ArrayList<>());
    remoteChanges = new RemoteMetaChanges(cache, () -> id, storageUnitHooks);

    try {
      initIginx();
      initStorageEngine();
      initStorageUnit();
      initFragment();
      initPolicy();
      initUser();
      initPyFunctions();
      initTransformJob();
      initMaxActiveEndKeyStatistics();
      initReshardStatus();
      initReshardCounter();
    } catch (MetaStorageException e) {
      LOGGER.error("init meta manager error: ", e);
      System.exit(-1);
    }
  }

  public static DefaultMetaManager getInstance() {
    if (INSTANCE == null) {
      synchronized (DefaultMetaManager.class) {
        if (INSTANCE == null) {
          INSTANCE = new DefaultMetaManager();
        }
      }
    }
    return INSTANCE;
  }

  private void initMaxActiveEndKeyStatistics() throws MetaStorageException {
    storage.registerMaxActiveEndKeyStatisticsChangeHook(
        (endKey) -> {
          if (endKey == Long.MIN_VALUE) {
            return;
          }
          maxActiveEndKey.accumulateAndGet(endKey, Math::max);
          int updatedCounter = maxActiveEndKeyStatisticsCounter.incrementAndGet();
          LOGGER.info(
              "iginx node {} increment max active end key statistics counter {}",
              this.id,
              updatedCounter);
        });
  }

  private void initReshardStatus() throws MetaStorageException {
    storage.registerReshardStatusHook(
        status -> {
          try {
            reshardStatus = status;
            if (reshardStatus.equals(EXECUTING)) {
              persistMaxActiveEndKey();

              storage.lockReshardCounter();
              storage.incrementReshardCounter();
              storage.releaseReshardCounter();
            }
            if (reshardStatus.equals(NON_RESHARDING)) {
              if (isProposer) {
                LOGGER.info("iginx node {}(proposer) finish to reshard", id);
              } else {
                LOGGER.info("iginx node {} finish to reshard", id);
              }

              isProposer = false;
              maxActiveEndKeyStatisticsCounter.set(0);
            }
          } catch (MetaStorageException e) {
            LOGGER.error("encounter error when switching reshard status: ", e);
          }
        });
    storage.lockReshardStatus();
    storage.removeReshardStatus();
    storage.releaseReshardStatus();
  }

  private void initReshardCounter() throws MetaStorageException {
    storage.registerReshardCounterChangeHook(
        counter -> {
          try {
            if (counter <= 0) {
              return;
            }
            if (isProposer && counter == getIginxList().size() - 1) {
              storage.lockReshardCounter();
              storage.resetReshardCounter();
              storage.releaseReshardCounter();

              if (reshardStatus == EXECUTING) {
                storage.lockReshardStatus();
                storage.updateReshardStatus(NON_RESHARDING);
                storage.releaseReshardStatus();
              }
            }
          } catch (MetaStorageException e) {
            LOGGER.error("encounter error when updating reshard counter: ", e);
          }
        });
    storage.lockReshardCounter();
    storage.removeReshardCounter();
    storage.releaseReshardCounter();
  }

  private void initIginx() throws MetaStorageException {
    membership =
        new IginxMembership(
            cache,
            storage,
            () -> id,
            DefaultMetaManager::reaches,
            this::publishStorageConnections,
            config.getRetryCount());
    storage.registerIginxChangeHook(membership::onChange);
    storage.registerSessionRecoveryHook(membership::sessionRestored);
    for (IginxMeta iginx : storage.loadIginx().values()) {
      cache.addIginx(iginx);
    }
    IginxMeta iginx = new IginxMeta(0L, config.getIp(), config.getPort(), new HashMap<>());
    iginx = storage.registerIginx(iginx);
    id = iginx.getId();
    SnowFlakeUtils.init(id);
    // The listener would add this node as well, but only once the event arrives.
    cache.addIginx(iginx);
    // Each peer is given a limited time to answer. This used to be storage.refreshAchievableIginx,
    // which waited for every peer without limit while holding the lock of the member list: one
    // peer that accepted the connection and did not answer kept this node from starting.
    membership.probeAtStart();
    cache.refreshIginxConnectivity(storage.refreshClusterIginxConnectivity());
    membership.start();
  }

  /** Whether a session with the given iginx can be opened from this one. */
  private static boolean reaches(IginxMeta iginx) {
    Session session = new Session(iginx.iginxMetaInfo());
    try {
      session.openSession();
      session.closeSession();
      return true;
    } catch (SessionException e) {
      LOGGER.info(
          "open session of iginx(id = {} ,ip = {} , port = {}) failed, because: ",
          iginx.getId(),
          iginx.getIp(),
          iginx.getPort(),
          e);
      return false;
    }
  }

  private void initStorageEngine() throws MetaStorageException {
    storage.registerStorageChangeHook(
        (id, storageEngine) -> {
          if (storageEngine != null) {
            addStorageEngine(id, storageEngine);
          } else {
            removeDummyStorageEngine(id, true, false);
          }
        });
    storageEngineListFromConf = resolveStorageEngineFromConf();
    storage.loadStorageEngine(storageEngineListFromConf);
  }

  private void initStorageUnit() throws MetaStorageException {
    storage.registerStorageUnitChangeHook(remoteChanges::onStorageUnit);
  }

  private void initFragment() throws MetaStorageException {
    storage.registerFragmentChangeHook(remoteChanges::onFragment);
  }

  private void initPolicy() {
    storage.registerTimeseriesChangeHook(cache::timeSeriesIsUpdated);
    storage.registerVersionChangeHook(
        (version, num) -> {
          double sum = cache.getSumFromColumns();
          Map<String, Double> timeseriesData =
              cache.getMaxValueFromColumns().stream()
                  .collect(Collectors.toMap(ColumnCalDO::getColumn, ColumnCalDO::getValue));
          double countSum = timeseriesData.values().stream().mapToDouble(Double::doubleValue).sum();
          if (countSum > 1e-9) {
            timeseriesData.forEach((k, v) -> timeseriesData.put(k, v / countSum * sum));
          }
          try {
            storage.updateTimeseriesData(timeseriesData, getIginxId(), version);
          } catch (Exception e) {
            LOGGER.error("unexpected error: ", e);
          }
        });
    int num = 0;
    try {
      storage.registerPolicy(getIginxId(), num);
      // 从元数据管理器取写入的最大时间戳
      maxActiveEndKey.set(storage.getMaxActiveEndKeyStatisticsOrDefault(Long.MIN_VALUE));
    } catch (Exception e) {
      LOGGER.error("unexpected error: ", e);
    }
  }

  private void initUser() throws MetaStorageException {
    storage.registerUserChangeHook(userChanges::accept);
    for (UserMeta user : storage.loadUser(resolveUserFromConf())) {
      userChanges.accept(user.getUsername(), user, user.getRevision());
    }
  }

  private void initPyFunctions() throws MetaStorageException {
    storage.registerPyFunctionChangeHook(
        ((name, pyFunctionMeta) -> {
          if (pyFunctionMeta == null) {
            cache.dropPyFunction(name);
          } else {
            cache.addOrUpdatePyFunction(pyFunctionMeta);
          }
        }));
    for (PyFunctionMeta task : storage.loadPyFunction()) {
      cache.addOrUpdatePyFunction(task);
    }
  }

  private void initTransformJob() throws MetaStorageException {
    storage.registerTransformJobChangeHook(
        ((name, job) -> {
          if (job == null) {
            cache.dropTransformJob(name);
          } else {
            cache.addOrUpdateTransformJob(job);
          }
        }));
    for (TransformJobMeta job : storage.loadTransformJobs()) {
      cache.addOrUpdateTransformJob(job);
    }
  }

  @Override
  public boolean addStorageEngines(List<StorageEngineMeta> storageEngineMetas) {
    try {
      for (StorageEngineMeta storageEngineMeta : storageEngineMetas) {
        long id = storage.addStorageEngine(getIginxId(), storageEngineMeta);
        storageEngineMeta.setId(id);
        addStorageEngine(id, storageEngineMeta);
      }
      return true;
    } catch (MetaStorageException e) {
      LOGGER.error("add storage engines error:", e);
    }
    return false;
  }

  public boolean replaceReadOnlyStorage(StorageEngineMeta candidate) {
    try {
      if (!storage.replaceReadOnlyStorage(candidate)) return false;
    } catch (MetaStorageException ex) {
      LOGGER.error("Cannot publish read-only storage {}", candidate.getId(), ex);
      return false;
    }
    // The watch might have already published this exact revision.
    cache.addStorageEngine(candidate);
    return true;
  }

  private void addStorageEngine(long storageEngineId, StorageEngineMeta storageEngineMeta) {
    if (storageEngineMeta.isHasData()) {
      StorageUnitMeta dummyStorageUnit = storageEngineMeta.getDummyStorageUnit();
      dummyStorageUnit.setStorageEngineId(storageEngineId);
      dummyStorageUnit.setId(generateDummyStorageUnitId(storageEngineId));
      dummyStorageUnit.setMasterId(dummyStorageUnit.getId());
      FragmentMeta dummyFragment = storageEngineMeta.getDummyFragment();
      dummyFragment.setMasterStorageUnit(dummyStorageUnit);
      dummyFragment.setMasterStorageUnitId(dummyStorageUnit.getId());
    }
    StorageEngineMeta previous = cache.getStorageEngine(storageEngineId);
    cache.addStorageEngine(storageEngineMeta);
    remoteChanges.onStorageEngineAdded();
    // Reload keeps the same RPC endpoint, engine and dummy unit. Never reconnect on an update.
    if (previous != null
        && (storageEngineMeta.getMountRevision() > 0 || previous.getMountRevision() > 0)) return;
    for (StorageEngineChangeHook hook : storageEngineChangeHooks) {
      hook.onChange(null, storageEngineMeta);
    }
    if (storageEngineMeta.isHasData()) {
      for (StorageUnitHook storageUnitHook : storageUnitHooks) {
        storageUnitHook.onChange(null, storageEngineMeta.getDummyStorageUnit());
      }
    }
  }

  @Override
  public boolean removeDummyStorageEngine(
      long storageEngineId, boolean forAllIginx, boolean checkExist) {
    StorageEngineMeta storageEngineMeta = getStorageEngine(storageEngineId);
    // 存在性必须在删除元数据存储中的节点之前检查：节点删除后，元数据存储的监听线程会异步地
    // 从缓存中移除同一个引擎，若之后再检查，可能因监听线程抢先而误判为不存在。
    if (checkExist && storageEngineMeta == null) {
      LOGGER.error("unexpected dummy storage engine {} to be removed", storageEngineId);
      return false;
    }
    try {
      // release 对接层
      for (StorageEngineChangeHook hook : storageEngineChangeHooks) {
        hook.onChange(storageEngineMeta, null);
      }
      storage.removeDummyStorageEngine(id, storageEngineId, forAllIginx);
      // 缓存可能已被监听线程清理，此处不再校验存在性
      return cache.removeDummyStorageEngine(id, storageEngineId, forAllIginx, false);
    } catch (MetaStorageException e) {
      LOGGER.error("remove dummy storage engine {} error: ", storageEngineId, e);
    }
    return false;
  }

  @Override
  public List<StorageEngineMeta> getStorageEngineList() {
    return new ArrayList<>(cache.getStorageEngineList());
  }

  @Override
  public List<StorageEngineMeta> getConnectStorageEngines() {
    List<StorageEngineMeta> connectStorageEngines = new ArrayList<>();
    cache
        .getStorageEngineList()
        .forEach(
            s -> {
              if (isStorageEngineInConnection(s.getId())) {
                connectStorageEngines.add(s);
              }
            });
    return connectStorageEngines;
  }

  @Override
  public boolean isStorageEngineInConnection(long id) {
    Set<Long> connectIds = cache.getStorageConnections().get(this.id);
    return connectIds != null && connectIds.contains(id);
  }

  @Override
  public List<StorageEngineMeta> getWritableStorageEngineList() {
    return getConnectStorageEngines().stream()
        .filter(e -> !e.isReadOnly())
        .collect(Collectors.toList());
  }

  @Override
  public int getStorageEngineNum() {
    return cache.getStorageEngineList().size();
  }

  @Override
  public StorageEngineMeta getStorageEngine(long id) {
    return cache.getStorageEngine(id);
  }

  @Override
  public StorageUnitMeta getStorageUnit(String id) {
    return cache.getStorageUnit(id);
  }

  @Override
  public Map<String, StorageUnitMeta> getStorageUnits(Set<String> ids) {
    return cache.getStorageUnits(ids);
  }

  @Override
  public List<StorageUnitMeta> getStorageUnits() {
    return cache.getStorageUnits();
  }

  @Override
  public List<IginxMeta> getIginxList() {
    return new ArrayList<>(cache.getIginxList());
  }

  @Override
  public IginxMeta getIginxMeta() {
    return cache.getIginx(id);
  }

  @Override
  public long getIginxId() {
    return id;
  }

  @Override
  public Map<Long, Set<Long>> getIginxConnectivity() {
    return cache.getIginxConnectivity();
  }

  // Prevent an older refresh from overwriting the snapshot of a newer reconnect.
  private final Object connectionUpdates = new Object();

  @Override
  public void addStorageConnection(List<StorageEngineMeta> storageEngines) {
    publishStorageConnections(storageEngines);
  }

  public boolean publishStorageConnections(List<StorageEngineMeta> engines) {
    synchronized (connectionUpdates) {
      try {
        storage.addStorageConnection(id, engines);
        Map<Long, Set<Long>> snapshot = storage.refreshClusterStorageConnections();
        cache.updateStorageConnections(snapshot);
        Set<Long> mine = snapshot.getOrDefault(id, Collections.emptySet());
        return engines.stream().allMatch(engine -> mine.contains(engine.getId()));
      } catch (MetaStorageException e) {
        LOGGER.error("Failed to publish storage connections for IGinX {}", id, e);
        return false;
      }
    }
  }

  @Override
  public void updateStorageConnection(List<StorageEngineMeta> storageEngines) {
    synchronized (connectionUpdates) {
      try {
        cache.updateStorageConnections(storage.refreshClusterStorageConnections());
      } catch (MetaStorageException e) {
        LOGGER.error("update storage engine connections {} error: ", storageEngines, e);
      }
    }
  }

  @Override
  public boolean removeStorageConnection(long storageEngineId) {
    synchronized (connectionUpdates) {
      if (!isStorageEngineInConnection(storageEngineId)) {
        return false;
      }
      try {
        storage.removeStorageConnection(id, storageEngineId);
        cache.updateStorageConnections(storage.refreshClusterStorageConnections());
        LOGGER.warn("IGinX {} lost its connection to storage engine {}", id, storageEngineId);
        return true;
      } catch (MetaStorageException e) {
        LOGGER.error("Failed to remove storage connection {} of IGinX {}", storageEngineId, id, e);
        return false;
      }
    }
  }

  @Override
  public boolean markReplicaStale(String storageUnitId) {
    if (!changeReplicaState(
        storageUnitId,
        EnumSet.of(StorageUnitState.SYNCED, StorageUnitState.REPAIRING),
        StorageUnitState.STALE)) {
      return false;
    }
    LOGGER.warn(
        "replica storage unit {} missed a write: it is STALE until it is repaired", storageUnitId);
    return true;
  }

  /**
   * Changes the state of a replica storage unit if it is one of {@code from}, here and for every
   * other node. The check is made on the stored state, under the storage unit lock: this node may
   * not have seen the latest change of another one yet.
   */
  @Override
  public boolean changeReplicaState(
      String storageUnitId, Set<StorageUnitState> from, StorageUnitState to) {
    StorageUnitMeta unit = cache.getStorageUnit(storageUnitId);
    if (unit == null || unit.isMaster() || unit.isDummy()) {
      return false;
    }
    // The usual case of a replica that keeps missing writes: no access to the storage at all.
    if (to == StorageUnitState.STALE && unit.state() == StorageUnitState.STALE) {
      return false;
    }
    try {
      storage.lockStorageUnit();
      try {
        if (!storage.changeStorageUnitState(storageUnitId, from, to)) {
          return false;
        }
      } finally {
        storage.releaseStorageUnit();
      }
    } catch (MetaStorageException e) {
      LOGGER.error("cannot set storage unit {} to {}: ", storageUnitId, to, e);
      return false;
    }
    unit.setState(to);
    LOGGER.info("replica storage unit {} is {} now", storageUnitId, to);
    for (StorageUnitHook hook : storageUnitHooks) {
      hook.onChange(unit, unit);
    }
    return true;
  }

  @Override
  public boolean beginReplicaRepair(String storageUnitId) {
    try {
      return storage.beginStorageUnitRepair(storageUnitId, id);
    } catch (MetaStorageException e) {
      LOGGER.error("cannot begin the repair of storage unit {}: ", storageUnitId, e);
      return false;
    }
  }

  @Override
  public void ackReplicaRepair(String storageUnitId) {
    try {
      storage.ackStorageUnitRepair(storageUnitId, id);
    } catch (MetaStorageException e) {
      LOGGER.error("cannot acknowledge the repair of storage unit {}: ", storageUnitId, e);
    }
  }

  @Override
  public Pair<Long, Set<Long>> getReplicaRepair(String storageUnitId) {
    try {
      return storage.getStorageUnitRepair(storageUnitId);
    } catch (MetaStorageException e) {
      LOGGER.error("cannot read the repair of storage unit {}: ", storageUnitId, e);
      return null;
    }
  }

  @Override
  public Set<String> listReplicaRepairs() {
    try {
      return storage.listStorageUnitRepairs();
    } catch (MetaStorageException e) {
      LOGGER.error("cannot list the repairs of storage units: ", e);
      return Collections.emptySet();
    }
  }

  @Override
  public void endReplicaRepair(String storageUnitId) {
    try {
      storage.endStorageUnitRepair(storageUnitId);
    } catch (MetaStorageException e) {
      LOGGER.error("cannot end the repair of storage unit {}: ", storageUnitId, e);
    }
  }

  @Override
  public Map<Long, Set<Long>> getStorageConnections() {
    return new HashMap<>(cache.getStorageConnections());
  }

  @Override
  public List<FragmentMeta> getFragments() {
    List<FragmentMeta> fragments = cache.getFragments();
    if (cache.getFragmentMinKey() == KEY_MIN_VAL) {
      return fragments;
    }
    return getFragmentMapByColumnsInterval(new ColumnsInterval(null, null)).values().stream()
        .flatMap(List::stream)
        .collect(Collectors.toList());
  }

  @Override
  public List<FragmentMeta> getFragmentsByStorageUnit(String storageUnitId) {
    if (cache.getFragmentMinKey() == KEY_MIN_VAL) {
      return cache.getFragmentListByStorageUnitId(storageUnitId);
    }
    return getFragments().stream()
        .filter(f -> storageUnitId.equals(f.getMasterStorageUnitId()))
        .sorted(Comparator.comparingLong(f -> f.getKeyInterval().getStartKey()))
        .collect(Collectors.toList());
  }

  @Override
  public Pair<ColumnsInterval, KeyInterval> getBoundaryOfStorageUnit(String storageUnitId) {
    List<FragmentMeta> fragmentMetaList = getFragmentsByStorageUnit(storageUnitId);

    String startPath = fragmentMetaList.get(0).getColumnsInterval().getStartColumn();
    String endPath = fragmentMetaList.get(0).getColumnsInterval().getEndColumn();
    long startKey = fragmentMetaList.get(0).getKeyInterval().getStartKey();
    long endKey = fragmentMetaList.get(0).getKeyInterval().getEndKey();

    for (int i = 1; i < fragmentMetaList.size(); i++) {
      FragmentMeta meta = fragmentMetaList.get(i);
      if (meta.getKeyInterval().getStartKey() < startKey) {
        startKey = meta.getKeyInterval().getStartKey();
      }
      if (meta.getKeyInterval().getEndKey() > endKey) {
        endKey = meta.getKeyInterval().getEndKey();
      }
      if (startPath != null) {
        if (StringUtils.compare(startPath, meta.getColumnsInterval().getStartColumn(), true) > 0) {
          startPath = meta.getColumnsInterval().getStartColumn();
        }
      }
      if (endPath != null) {
        if (StringUtils.compare(endPath, meta.getColumnsInterval().getEndColumn(), false) < 0) {
          endPath = meta.getColumnsInterval().getEndColumn();
        }
      }
    }
    return new Pair<>(new ColumnsInterval(startPath, endPath), new KeyInterval(startKey, endKey));
  }

  @Override
  public Map<ColumnsInterval, List<FragmentMeta>> getFragmentMapByColumnsInterval(
      ColumnsInterval columnsInterval) {
    return getFragmentMapByColumnsInterval(columnsInterval, false);
  }

  @Override
  public Map<ColumnsInterval, List<FragmentMeta>> getFragmentMapByColumnsInterval(
      ColumnsInterval columnsInterval, boolean withDummyFragment) {
    Map<ColumnsInterval, List<FragmentMeta>> fragments =
        cache.getFragmentMapByColumnsInterval(columnsInterval);
    restoreHistory(fragments, columnsInterval, KeyInterval.getDefaultKeyInterval());
    if (withDummyFragment) {
      mergeToFragmentMap(fragments, cache.getDummyFragmentsByColumnsInterval(columnsInterval));
    }
    return fragments;
  }

  @Override
  public boolean hasDummyFragment(ColumnsInterval columnsInterval) {
    List<FragmentMeta> fragmentList = cache.getDummyFragmentsByColumnsInterval(columnsInterval);
    return !fragmentList.isEmpty();
  }

  @Override
  public boolean hasWritableStorageEngines() {
    return !getWritableStorageEngineList().isEmpty();
  }

  @Override
  public Map<ColumnsInterval, FragmentMeta> getLatestFragmentMapByColumnsInterval(
      ColumnsInterval columnsInterval) {
    return cache.getLatestFragmentMapByColumnsInterval(columnsInterval);
  }

  @Override
  public Map<ColumnsInterval, FragmentMeta> getLatestFragmentMap() {
    return cache.getLatestFragmentMap();
  }

  @Override
  public Map<ColumnsInterval, List<FragmentMeta>> getFragmentMapByColumnsIntervalAndKeyInterval(
      ColumnsInterval columnsInterval, KeyInterval keyInterval) {
    return getFragmentMapByColumnsIntervalAndKeyInterval(columnsInterval, keyInterval, false);
  }

  @Override
  public Map<ColumnsInterval, List<FragmentMeta>> getFragmentMapByColumnsIntervalAndKeyInterval(
      ColumnsInterval columnsInterval, KeyInterval keyInterval, boolean withDummyFragment) {
    Map<ColumnsInterval, List<FragmentMeta>> fragmentsMap =
        cache.getFragmentMapByColumnsIntervalAndKeyInterval(columnsInterval, keyInterval);
    restoreHistory(fragmentsMap, columnsInterval, keyInterval);
    if (withDummyFragment) {
      List<FragmentMeta> fragmentList =
          cache.getDummyFragmentsByColumnsIntervalAndKeyInterval(columnsInterval, keyInterval);
      mergeToFragmentMap(fragmentsMap, fragmentList);
    }
    return fragmentsMap;
  }

  private void restoreHistory(
      Map<ColumnsInterval, List<FragmentMeta>> fragmentsMap,
      ColumnsInterval columnsInterval,
      KeyInterval keyInterval) {
    // Read the watermark after taking the snapshot: a concurrent eviction can cause overlap,
    // but never a gap. Other column partitions may also span the watermark.
    long cutoff = cache.getFragmentMinKey();
    if (cutoff > KEY_MIN_VAL && keyInterval.getStartKey() < cutoff) {
      KeyInterval history =
          new KeyInterval(keyInterval.getStartKey(), Math.min(keyInterval.getEndKey(), cutoff));
      Map<ColumnsInterval, List<FragmentMeta>> older =
          storage.getFragmentMapByColumnsIntervalAndKeyInterval(columnsInterval, history);
      updateStorageUnitReference(older);
      older.forEach(
          (columns, list) -> fragmentsMap.merge(columns, list, DefaultMetaManager::mergeHistory));
    }
  }

  static List<FragmentMeta> mergeHistory(List<FragmentMeta> recent, List<FragmentMeta> history) {
    // The metadata identity within a column interval is its start key, even after a split.
    Map<Long, FragmentMeta> ordered = new TreeMap<>();
    recent.forEach(f -> ordered.put(f.getKeyInterval().getStartKey(), f));
    history.forEach(f -> ordered.put(f.getKeyInterval().getStartKey(), f));
    return new ArrayList<>(ordered.values());
  }

  private void mergeToFragmentMap(
      Map<ColumnsInterval, List<FragmentMeta>> fragmentsMap, List<FragmentMeta> fragmentList) {
    for (FragmentMeta fragment : fragmentList) {
      ColumnsInterval columnsInterval = fragment.getColumnsInterval();
      if (!fragmentsMap.containsKey(columnsInterval)) {
        fragmentsMap.put(columnsInterval, new ArrayList<>());
      }
      List<FragmentMeta> currentFragmentList = fragmentsMap.get(columnsInterval);
      int index = 0;
      while (index < currentFragmentList.size()) {
        if (currentFragmentList.get(index).getKeyInterval().getStartKey()
            <= fragment.getKeyInterval().getStartKey()) {
          index++;
        } else {
          break;
        }
      }
      currentFragmentList.add(index, fragment);
    }
  }

  @Override
  public List<FragmentMeta> getFragmentListByColumnName(String colName) {
    return getFragmentListByColumnNameAndKeyInterval(colName, KeyInterval.getDefaultKeyInterval());
  }

  @Override
  public FragmentMeta getLatestFragmentByColumnName(String colName) { // 最新的分片数据必须被缓存
    return cache.getLatestFragmentByColumnName(colName);
  }

  @Override
  public List<FragmentMeta> getFragmentListByColumnNameAndKeyInterval(
      String colName, KeyInterval keyInterval) {
    return getFragmentMapByColumnsIntervalAndKeyInterval(
            new ColumnsInterval(colName, colName), keyInterval)
        .values().stream()
        .flatMap(List::stream)
        .sorted(Comparator.comparingLong(f -> f.getKeyInterval().getStartKey()))
        .collect(Collectors.toList());
  }

  @Override
  public boolean createFragmentsAndStorageUnits(
      List<StorageUnitMeta> storageUnits, List<FragmentMeta> fragments) {
    checkFragmentCompletion(fragments);
    try {
      storage.lockFragment();
      storage.lockStorageUnit();

      Map<String, StorageUnitMeta> fakeIdToStorageUnit = new HashMap<>(); // 假名翻译工具
      for (StorageUnitMeta masterStorageUnit : storageUnits) {
        masterStorageUnit.setCreatedBy(id);
        String fakeName = masterStorageUnit.getId();
        String actualName = storage.addStorageUnit();
        StorageUnitMeta actualMasterStorageUnit =
            RemoteMetaChanges.createdByResharding(
                masterStorageUnit.renameStorageUnitMeta(actualName, actualName));
        cache.updateStorageUnit(actualMasterStorageUnit);
        for (StorageUnitHook hook : storageUnitHooks) {
          hook.onChange(null, actualMasterStorageUnit);
        }
        storage.updateStorageUnit(actualMasterStorageUnit);
        fakeIdToStorageUnit.put(fakeName, actualMasterStorageUnit);
        for (StorageUnitMeta slaveStorageUnit : masterStorageUnit.getReplicas()) {
          slaveStorageUnit.setCreatedBy(id);
          String slaveFakeName = slaveStorageUnit.getId();
          String slaveActualName = storage.addStorageUnit();
          StorageUnitMeta actualSlaveStorageUnit =
              RemoteMetaChanges.createdByResharding(
                  slaveStorageUnit.renameStorageUnitMeta(slaveActualName, actualName));
          actualMasterStorageUnit.addReplica(actualSlaveStorageUnit);
          for (StorageUnitHook hook : storageUnitHooks) {
            hook.onChange(null, actualSlaveStorageUnit);
          }
          cache.updateStorageUnit(actualSlaveStorageUnit);
          storage.updateStorageUnit(actualSlaveStorageUnit);
          fakeIdToStorageUnit.put(slaveFakeName, actualSlaveStorageUnit);
        }
      }

      Map<ColumnsInterval, FragmentMeta> latestFragments = getLatestFragmentMap();
      for (FragmentMeta originalFragmentMeta : latestFragments.values()) {
        FragmentMeta fragmentMeta =
            originalFragmentMeta.endFragmentMeta(fragments.get(0).getKeyInterval().getStartKey());
        // 在更新分片时，先更新本地
        fragmentMeta.setUpdatedBy(id);
        cache.updateFragment(fragmentMeta);
        storage.updateFragment(fragmentMeta);
      }

      for (FragmentMeta fragmentMeta : fragments) {
        fragmentMeta.setCreatedBy(id);
        fragmentMeta.setInitialFragment(false);
        StorageUnitMeta storageUnit = fakeIdToStorageUnit.get(fragmentMeta.getFakeStorageUnitId());
        if (storageUnit.isMaster()) {
          fragmentMeta.setMasterStorageUnit(storageUnit);
        } else {
          fragmentMeta.setMasterStorageUnit(getStorageUnit(storageUnit.getMasterId()));
        }
        cache.addFragment(fragmentMeta);
        storage.addFragment(fragmentMeta);
      }
      return true;
    } catch (MetaStorageException e) {
      LOGGER.error("create fragment error: ", e);
    } finally {
      try {
        storage.releaseFragment();
        storage.releaseStorageUnit();
      } catch (MetaStorageException e) {
        LOGGER.error("release fragment lock error: ", e);
      }
    }
    return false;
  }

  @Override
  public FragmentMeta splitFragmentAndStorageUnit(
      StorageUnitMeta toAddStorageUnit, FragmentMeta toAddFragment, FragmentMeta fragment) {
    try {
      storage.lockFragment();
      storage.lockStorageUnit();

      // 更新du
      LOGGER.info("update du");
      toAddStorageUnit.setCreatedBy(id);
      String actualName = storage.addStorageUnit();
      StorageUnitMeta actualMasterStorageUnit =
          RemoteMetaChanges.createdByResharding(
              toAddStorageUnit.renameStorageUnitMeta(actualName, actualName));
      cache.updateStorageUnit(actualMasterStorageUnit);
      for (StorageUnitHook hook : storageUnitHooks) {
        hook.onChange(null, actualMasterStorageUnit);
      }
      storage.updateStorageUnit(actualMasterStorageUnit);
      for (StorageUnitMeta slaveStorageUnit : toAddStorageUnit.getReplicas()) {
        slaveStorageUnit.setCreatedBy(id);
        String slaveActualName = storage.addStorageUnit();
        StorageUnitMeta actualSlaveStorageUnit =
            RemoteMetaChanges.createdByResharding(
                slaveStorageUnit.renameStorageUnitMeta(slaveActualName, actualName));
        actualMasterStorageUnit.addReplica(actualSlaveStorageUnit);
        for (StorageUnitHook hook : storageUnitHooks) {
          hook.onChange(null, actualSlaveStorageUnit);
        }
        cache.updateStorageUnit(actualSlaveStorageUnit);
        storage.updateStorageUnit(actualSlaveStorageUnit);
      }

      // 结束旧分片
      cache.deleteFragmentByColumnsInterval(fragment.getColumnsInterval(), fragment);
      fragment = fragment.endFragmentMeta(toAddFragment.getKeyInterval().getStartKey());
      cache.addFragment(fragment);
      fragment.setUpdatedBy(id);
      storage.updateFragment(fragment);

      // 更新新分片
      toAddFragment.setCreatedBy(id);
      toAddFragment.setInitialFragment(false);
      if (toAddStorageUnit.isMaster()) {
        toAddFragment.setMasterStorageUnit(actualMasterStorageUnit);
      } else {
        toAddFragment.setMasterStorageUnit(getStorageUnit(actualMasterStorageUnit.getMasterId()));
      }
      cache.addFragment(toAddFragment);
      storage.addFragment(toAddFragment);
    } catch (MetaStorageException e) {
      LOGGER.error("create fragment error: ", e);
    } finally {
      try {
        storage.releaseFragment();
        storage.releaseStorageUnit();
      } catch (MetaStorageException e) {
        LOGGER.error("release fragment lock error: ", e);
      }
    }

    return fragment;
  }

  @Override
  public void removeFragment(FragmentMeta fragmentMeta) {
    try {
      storage.lockFragment();
      cache.deleteFragmentByColumnsInterval(fragmentMeta.getColumnsInterval(), fragmentMeta);
      storage.removeFragment(fragmentMeta);
    } catch (MetaStorageException e) {
      LOGGER.error("remove fragment error: ", e);
    } finally {
      try {
        storage.releaseFragment();
      } catch (MetaStorageException e) {
        LOGGER.error("release fragment lock error: ", e);
      }
    }
  }

  @Override
  public void addFragment(FragmentMeta fragmentMeta) {
    try {
      storage.lockFragment();
      cache.addFragment(fragmentMeta);
      storage.addFragment(fragmentMeta);
    } catch (MetaStorageException e) {
      LOGGER.error("add fragment error: ", e);
    } finally {
      try {
        storage.releaseFragment();
      } catch (MetaStorageException e) {
        LOGGER.error("release fragment lock error: ", e);
      }
    }
  }

  @Override
  public void endFragmentByColumnsInterval(FragmentMeta fragmentMeta, String endColumn) {
    try {
      storage.lockFragment();
      ColumnsInterval sourceColumnsInterval =
          new ColumnsInterval(
              fragmentMeta.getColumnsInterval().getStartColumn(),
              fragmentMeta.getColumnsInterval().getEndColumn());
      cache.deleteFragmentByColumnsInterval(fragmentMeta.getColumnsInterval(), fragmentMeta);
      fragmentMeta.getColumnsInterval().setEndColumn(endColumn);
      cache.addFragment(fragmentMeta);
      storage.updateFragmentByColumnsInterval(sourceColumnsInterval, fragmentMeta);
    } catch (MetaStorageException e) {
      LOGGER.error("end fragment by time series interval error: ", e);
    } finally {
      try {
        storage.releaseFragment();
      } catch (MetaStorageException e) {
        LOGGER.error("release fragment lock error: ", e);
      }
    }
  }

  @Override
  public void updateFragmentByColumnsInterval(
      ColumnsInterval columnsInterval, FragmentMeta fragmentMeta) {
    try {
      storage.lockFragment();
      cache.updateFragmentByColumnsInterval(columnsInterval, fragmentMeta);
      storage.updateFragmentByColumnsInterval(columnsInterval, fragmentMeta);
    } catch (Exception e) {
      LOGGER.error("update fragment error: ", e);
    } finally {
      try {
        storage.releaseFragment();
      } catch (MetaStorageException e) {
        LOGGER.error("release fragment lock error: ", e);
      }
    }
  }

  @Override
  public boolean hasFragment() {
    return cache.hasFragment();
  }

  private void checkInitialFragmentCompletion(List<FragmentMeta> fragments) {
    Map<Long, List<FragmentMeta>> fragmentsByStartKey = new HashMap<>();
    for (FragmentMeta fragment : fragments) {
      List<FragmentMeta> fragmentList =
          fragmentsByStartKey.computeIfAbsent(
              fragment.getKeyInterval().getStartKey(), e -> new ArrayList<>());
      fragmentList.add(fragment);
    }
    // 检查空间边界是否完备
    for (long startKey : fragmentsByStartKey.keySet()) {
      List<FragmentMeta> fragmentList = fragmentsByStartKey.get(startKey);
      long endKey = fragmentList.get(0).getKeyInterval().getEndKey();
      Map<String, Integer> borders = new HashMap<>();
      for (FragmentMeta fragment : fragmentList) {
        if (endKey != fragment.getKeyInterval().getEndKey()) {
          LOGGER.error("fragments which have the same start key should also have the same end key");
          return;
        }
        String startColumn = fragment.getColumnsInterval().getStartColumn();
        String endColumn = fragment.getColumnsInterval().getEndColumn();
        borders.put(startColumn, borders.getOrDefault(startColumn, 0) - 1);
        borders.put(endColumn, borders.getOrDefault(endColumn, 0) + 1);
      }
      for (String border : borders.keySet()) {
        if (borders.get(border) != 0) {
          LOGGER.error("initial fragments should be completion");
          return;
        }
      }
    }
    // 检查时间边界是否完备
    Map<Long, Integer> keyBorders = new HashMap<>();
    for (long startKey : fragmentsByStartKey.keySet()) {
      long endKey = fragmentsByStartKey.get(startKey).get(0).getKeyInterval().getEndKey();
      keyBorders.put(startKey, keyBorders.getOrDefault(startKey, 0) - 1);
      keyBorders.put(endKey, keyBorders.getOrDefault(endKey, 0) + 1);
    }
    boolean seeMinKey = false, seeMaxKey = false;
    for (long key : keyBorders.keySet()) {
      if (key == KEY_MIN_VAL) {
        seeMinKey = true;
        if (keyBorders.get(key) != -1) {
          LOGGER.error("initial fragments should be completion");
          return;
        }
        continue;
      }
      if (key == Long.MAX_VALUE) {
        seeMaxKey = true;
        if (keyBorders.get(key) != 1) {
          LOGGER.error("initial fragments should be completion");
          return;
        }
        continue;
      }
      if (keyBorders.get(key) != 0) {
        LOGGER.error("initial fragments should be completion");
        return;
      }
    }
    if (!seeMinKey || !seeMaxKey) {
      LOGGER.error("initial fragments should be completion");
    }
  }

  private void checkFragmentCompletion(List<FragmentMeta> fragments) {
    long startKey = fragments.get(0).getKeyInterval().getStartKey();
    Map<String, Integer> borders = new HashMap<>();
    for (FragmentMeta fragment : fragments) {
      if (fragment.getKeyInterval().getEndKey() != Long.MAX_VALUE) {
        LOGGER.error("end key for new fragment should be Long.MAX_VALUE");
        return;
      }
      if (startKey != fragment.getKeyInterval().getStartKey()) {
        LOGGER.error("new fragments created at the same key should have the same start key");
        return;
      }
      String startTs = fragment.getColumnsInterval().getStartColumn();
      String endTs = fragment.getColumnsInterval().getEndColumn();
      borders.put(startTs, borders.getOrDefault(startTs, 0) - 1);
      borders.put(endTs, borders.getOrDefault(endTs, 0) + 1);
    }
    for (String border : borders.keySet()) {
      if (borders.get(border) != 0) {
        LOGGER.error("new fragments created at the same key should be completion");
        return;
      }
    }
  }

  @Override
  public boolean createInitialFragmentsAndStorageUnits(
      List<StorageUnitMeta> storageUnits, List<FragmentMeta> initialFragments) {
    // 必须同时初始化 fragment 和 cache，并且这个方法的主体部分在任意时刻
    // 只能由某个 iginx 的某个线程执行
    if (cache.hasFragment() && cache.hasStorageUnit()) {
      return false;
    }
    checkInitialFragmentCompletion(initialFragments);
    List<StorageUnitMeta> newStorageUnits = new ArrayList<>();
    try {
      storage.lockFragment();
      storage.lockStorageUnit();

      // 接下来的部分只有一个 iginx 的一个线程执行
      if (cache.hasFragment() && cache.hasStorageUnit()) {
        return false;
      }
      // 查看一下服务器上是不是已经有了
      Map<String, StorageUnitMeta> globalStorageUnits = storage.loadStorageUnit();
      if (globalStorageUnits != null && !globalStorageUnits.isEmpty()) { // 服务器上已经有人创建过了，本地只需要加载
        Map<ColumnsInterval, List<FragmentMeta>> globalFragmentMap = storage.loadFragment();
        try {
          SignedFragmentCoverage.complete(storage, globalFragmentMap);
        } catch (MetaStorageException e) {
          throw new IllegalStateException("Cannot initialize signed fragment coverage", e);
        }
        newStorageUnits.addAll(globalStorageUnits.values());
        newStorageUnits.sort(Comparator.comparing(StorageUnitMeta::getId));
        LOGGER.warn("server has created storage unit, just need to load.");
        LOGGER.warn("notify storage unit listeners.");
        for (StorageUnitHook hook : storageUnitHooks) {
          for (StorageUnitMeta meta : newStorageUnits) {
            hook.onChange(null, meta);
          }
        }
        LOGGER.warn("notify storage unit listeners finished.");
        // 再初始化缓存
        cache.initStorageUnit(globalStorageUnits);
        cache.initFragment(globalFragmentMap);
        return false;
      }

      // 确实没有人创建过，以我为准
      Map<String, StorageUnitMeta> fakeIdToStorageUnit = new HashMap<>(); // 假名翻译工具
      for (StorageUnitMeta masterStorageUnit : storageUnits) {
        masterStorageUnit.setCreatedBy(id);
        String fakeName = masterStorageUnit.getId();
        String actualName = storage.addStorageUnit();
        StorageUnitMeta actualMasterStorageUnit =
            masterStorageUnit.renameStorageUnitMeta(actualName, actualName);
        storage.updateStorageUnit(actualMasterStorageUnit);
        fakeIdToStorageUnit.put(fakeName, actualMasterStorageUnit);
        for (StorageUnitMeta slaveStorageUnit : masterStorageUnit.getReplicas()) {
          slaveStorageUnit.setCreatedBy(id);
          String slaveFakeName = slaveStorageUnit.getId();
          String slaveActualName = storage.addStorageUnit();
          StorageUnitMeta actualSlaveStorageUnit =
              slaveStorageUnit.renameStorageUnitMeta(slaveActualName, actualName);
          actualMasterStorageUnit.addReplica(actualSlaveStorageUnit);
          storage.updateStorageUnit(actualSlaveStorageUnit);
          fakeIdToStorageUnit.put(slaveFakeName, actualSlaveStorageUnit);
        }
      }
      initialFragments.sort(Comparator.comparingLong(o -> o.getKeyInterval().getStartKey()));
      for (FragmentMeta fragmentMeta : initialFragments) {
        fragmentMeta.setCreatedBy(id);
        StorageUnitMeta storageUnit = fakeIdToStorageUnit.get(fragmentMeta.getFakeStorageUnitId());
        if (storageUnit.isMaster()) {
          fragmentMeta.setMasterStorageUnit(storageUnit);
        } else {
          fragmentMeta.setMasterStorageUnit(getStorageUnit(storageUnit.getMasterId()));
        }
        storage.addFragment(fragmentMeta);
      }
      Map<String, StorageUnitMeta> loadedStorageUnits = storage.loadStorageUnit();
      newStorageUnits.addAll(loadedStorageUnits.values());
      newStorageUnits.sort(Comparator.comparing(StorageUnitMeta::getId));
      // 先通知
      LOGGER.warn("i have created storage unit.");
      LOGGER.warn("notify storage unit listeners.");
      for (StorageUnitHook hook : storageUnitHooks) {
        for (StorageUnitMeta meta : newStorageUnits) {
          hook.onChange(null, meta);
        }
      }
      LOGGER.warn("notify storage unit listeners finished.");
      // 再初始化缓存
      cache.initStorageUnit(loadedStorageUnits);
      cache.initFragment(storage.loadFragment());
      return true;
    } catch (MetaStorageException e) {
      LOGGER.error("encounter error when init fragment: ", e);
    } finally {
      try {
        storage.releaseStorageUnit();
        storage.releaseFragment();
      } catch (MetaStorageException e) {
        LOGGER.error("encounter error when release fragment lock: ", e);
      }
    }
    return false;
  }

  @Override
  public StorageUnitMeta generateNewStorageUnitMetaByFragment(
      FragmentMeta fragmentMeta, long targetStorageId) throws MetaStorageException {
    String actualName = storage.addStorageUnit();
    StorageUnitMeta storageUnitMeta =
        new StorageUnitMeta(actualName, targetStorageId, actualName, true, false);
    storageUnitMeta.setCreatedBy(getIginxId());

    cache.updateStorageUnit(storageUnitMeta);
    for (StorageUnitHook hook : storageUnitHooks) {
      hook.onChange(null, storageUnitMeta);
    }
    storage.updateStorageUnit(storageUnitMeta);
    return storageUnitMeta;
  }

  @Override
  public List<Long> selectStorageEngineIdList() {
    List<Long> storageEngineIdList =
        getWritableStorageEngineList().stream()
            .map(StorageEngineMeta::getId)
            .collect(Collectors.toList());
    if (storageEngineIdList.size() <= 1 + config.getReplicaNum()) {
      return storageEngineIdList;
    }
    Random random = new Random();
    for (int i = 0; i < storageEngineIdList.size(); i++) {
      int next = random.nextInt(storageEngineIdList.size());
      Long value = storageEngineIdList.get(next);
      storageEngineIdList.set(next, storageEngineIdList.get(i));
      storageEngineIdList.set(i, value);
    }
    return storageEngineIdList.subList(0, 1 + config.getReplicaNum());
  }

  @Override
  public void registerStorageEngineChangeHook(StorageEngineChangeHook hook) {
    if (hook != null) {
      this.storageEngineChangeHooks.add(hook);
    }
  }

  private List<StorageEngineMeta> resolveStorageEngineFromConf() {
    List<StorageEngineMeta> storageEngineMetaList = new ArrayList<>();
    String[] storageEngineStrings = config.getStorageEngineList().split(",");
    for (int i = 0; i < storageEngineStrings.length; i++) {
      if (storageEngineStrings[i].isEmpty()) {
        continue;
      }
      String[] storageEngineParts = storageEngineStrings[i].split("#");
      String ip = convertHostNameToHostAddress(storageEngineParts[0]);
      if (!isValidHost(ip)) { // IP 不合法
        LOGGER.error("ip {} is invalid", ip);
        continue;
      }
      int port = -1;
      if (!storageEngineParts[1].isEmpty()) {
        port = Integer.parseInt(storageEngineParts[1]);
      }
      String storageEngine = storageEngineParts[2];
      Map<String, String> extraParams = new HashMap<>();
      String[] KAndV;
      for (int j = 3; j < storageEngineParts.length; j++) {
        if (storageEngineParts[j].contains("\"")) {
          KAndV = storageEngineParts[j].split("\"");
          extraParams.put(KAndV[0].substring(0, KAndV[0].length() - 1), KAndV[1]);
        } else {
          KAndV = storageEngineParts[j].split("=");
          if (KAndV.length != 2) {
            LOGGER.error("unexpected storage engine meta info {}", storageEngineStrings[i]);
            continue;
          }
          extraParams.put(KAndV[0], KAndV[1]);
        }
      }
      boolean hasData = Boolean.parseBoolean(extraParams.getOrDefault(Constants.HAS_DATA, "false"));
      String dataPrefix = null;
      if (hasData && extraParams.containsKey(Constants.DATA_PREFIX)) {
        dataPrefix = extraParams.get(Constants.DATA_PREFIX);
      }
      boolean readOnly =
          Boolean.parseBoolean(extraParams.getOrDefault(Constants.IS_READ_ONLY, "false"));
      if (!checkEmbeddedStorageExtraParams(
          StorageEngineType.valueOf(storageEngine.toLowerCase()), extraParams)) {
        LOGGER.error(
            "missing params or providing invalid ones for {} in config file",
            storageEngineStrings[i]);
        continue;
      }
      String schemaPrefix = extraParams.get(Constants.SCHEMA_PREFIX);

      StorageEngineMeta storage =
          new StorageEngineMeta(
              -1,
              ip,
              port,
              hasData,
              dataPrefix,
              schemaPrefix,
              readOnly,
              extraParams,
              StorageEngineType.valueOf(storageEngine.toLowerCase()),
              id);
      if (hasData) {
        StorageUnitMeta dummyStorageUnit = new StorageUnitMeta(generateDummyStorageUnitId(i), i);
        Pair<ColumnsInterval, KeyInterval> boundary = StorageManager.getBoundaryOfStorage(storage);
        if (boundary == null) {
          LOGGER.error("Skip dummy engine:{}. Failed to obtain boundary.", storageEngineStrings[i]);
          continue;
        }
        FragmentMeta dummyFragment;

        if (dataPrefix == null) {
          boundary.k.setSchemaPrefix(schemaPrefix);
          dummyFragment = new FragmentMeta(boundary.k, boundary.v, dummyStorageUnit);
        } else {
          ColumnsInterval columnsInterval = new ColumnsInterval(dataPrefix);
          columnsInterval.setSchemaPrefix(schemaPrefix);
          dummyFragment = new FragmentMeta(columnsInterval, boundary.v, dummyStorageUnit);
        }
        dummyFragment.setDummyFragment(true);
        storage.setDummyStorageUnit(dummyStorageUnit);
        storage.setDummyFragment(dummyFragment);
      }
      storageEngineMetaList.add(storage);
    }
    return storageEngineMetaList;
  }

  @Override
  public List<StorageEngineMeta> getStorageEngineListFromConf() {
    if (storageEngineListFromConf.isEmpty()) {
      storageEngineListFromConf = resolveStorageEngineFromConf();
    }
    return storageEngineListFromConf;
  }

  private UserMeta resolveUserFromConf() {
    String username = config.getUsername();
    String password = config.getPassword();
    UserType userType = UserType.Administrator;
    Set<AuthType> auths = new HashSet<>();
    auths.add(AuthType.Read);
    auths.add(AuthType.Write);
    auths.add(AuthType.Admin);
    auths.add(AuthType.Cluster);
    return new UserMeta(username, password, userType, auths);
  }

  @Override
  public int setReplicaNum(int replicaNum) {
    try {
      return storage.setReplicaNum(replicaNum);
    } catch (MetaStorageException e) {
      LOGGER.error("set replica number error: ", e);
      return replicaNum;
    }
  }

  @Override
  public boolean addUser(UserMeta user) {
    try {
      storage.addUser(user);
      userChanges.accept(user.getUsername(), user, user.getRevision());
      return true;
    } catch (MetaStorageException e) {
      LOGGER.error("add user error: ", e);
      return false;
    }
  }

  @Override
  public boolean updateUser(String username, String password, Set<AuthType> auths) {
    List<UserMeta> users = cache.getUser(Collections.singletonList(username));
    if (users.size() == 0) { // 待更新的用户不存在
      return false;
    }
    UserMeta user = users.get(0).copy();
    if (password != null) {
      user.setPassword(password);
    }
    if (auths != null) {
      user.setAuths(auths);
    }
    try {
      storage.updateUser(user);
      userChanges.accept(username, user, user.getRevision());
      return true;
    } catch (MetaStorageException e) {
      LOGGER.error("update user error: ", e);
      return false;
    }
  }

  @Override
  public boolean removeUser(String username) {
    try {
      long revision = storage.removeUser(username);
      userChanges.accept(username, null, revision);
      return true;
    } catch (MetaStorageException e) {
      LOGGER.error("remove user error: ", e);
      return false;
    }
  }

  @Override
  public UserMeta getUser(String username) {
    List<UserMeta> users = cache.getUser(Collections.singletonList(username));
    if (users.size() == 0) {
      return null;
    }
    return users.get(0);
  }

  protected void updateStorageUnitReference(Map<ColumnsInterval, List<FragmentMeta>> fragmentsMap) {
    for (List<FragmentMeta> fragments : fragmentsMap.values()) {
      for (FragmentMeta fragment : fragments) {
        fragment.setMasterStorageUnit(cache.getStorageUnit(fragment.getMasterStorageUnitId()));
      }
    }
  }

  protected void updateStorageUnitReference(List<FragmentMeta> fragments) {
    for (FragmentMeta fragment : fragments) {
      fragment.setMasterStorageUnit(cache.getStorageUnit(fragment.getMasterStorageUnitId()));
    }
  }

  @Override
  public List<UserMeta> getUsers() {
    return cache.getUser();
  }

  @Override
  public List<UserMeta> getUsers(List<String> username) {
    return cache.getUser(username);
  }

  @Override
  public void registerStorageUnitHook(StorageUnitHook hook) {
    this.storageUnitHooks.add(hook);
  }

  @Override
  public boolean election() {
    return storage.election();
  }

  @Override
  public void saveColumnsData(InsertStatement statement) {
    cache.saveColumnsData(statement);
  }

  @Override
  public List<ColumnCalDO> getMaxValueFromColumns() {
    return cache.getMaxValueFromColumns();
  }

  @Override
  public Map<String, Double> getColumnsData() {
    return storage.getColumnsData();
  }

  @Override
  public int updateVersion() {
    return storage.updateVersion();
  }

  @Override
  public Map<Integer, Integer> getColumnsVersionMap() {
    return cache.getColumnsVersionMap();
  }

  @Override
  public boolean addPyFunction(PyFunctionMeta pyFunctionMeta) {
    try {
      storage.addPyFunction(pyFunctionMeta);
      cache.addOrUpdatePyFunction(pyFunctionMeta);
      return true;
    } catch (MetaStorageException e) {
      LOGGER.error("add python function error: ", e);
      return false;
    }
  }

  @Override
  public boolean updatePyFunction(PyFunctionMeta pyFunctionMeta) {
    try {
      storage.updatePyFunction(pyFunctionMeta);
      cache.addOrUpdatePyFunction(pyFunctionMeta);
      return true;
    } catch (MetaStorageException e) {
      LOGGER.error("add python function error: ", e);
      return false;
    }
  }

  @Override
  public boolean dropPyFunction(String name) {
    try {
      cache.dropPyFunction(name);
      storage.dropPyFunction(name);
      return true;
    } catch (MetaStorageException e) {
      LOGGER.error("drop python function error: ", e);
      return false;
    }
  }

  @Override
  public PyFunctionMeta getPyFunction(String name) {
    return cache.getPyFunction(name);
  }

  @Override
  public List<PyFunctionMeta> getPyFunctions() {
    return cache.getPyFunctions();
  }

  @Override
  public List<PyFunctionMeta> getPyFunctionsByModule(String moduleName) {
    return cache.getPyFunctionsByModule(moduleName);
  }

  public boolean storeTransformJob(TransformJobMeta job) {
    try {
      storage.storeTransformJob(job);
      cache.addOrUpdateTransformJob(job);
      return true;
    } catch (MetaStorageException e) {
      LOGGER.error("add transform job error: ", e);
      return false;
    }
  }

  @Override
  public boolean dropTransformJob(String name) {
    try {
      cache.dropTransformJob(name);
      storage.dropTransformJob(name);
      return true;
    } catch (MetaStorageException e) {
      LOGGER.error("drop transform job error: ", e);
      return false;
    }
  }

  @Override
  public boolean updateTransformJob(TransformJobMeta jobMeta) {
    try {
      storage.updateTransformJob(jobMeta);
      cache.addOrUpdateTransformJob(jobMeta);
      return true;
    } catch (MetaStorageException e) {
      LOGGER.error("update transform job error: ", e);
      return false;
    }
  }

  @Override
  public List<TransformJobMeta> getTransformJobs() {
    return cache.getTransformJob();
  }

  @Override
  public void updateFragmentRequests(
      Map<FragmentMeta, Long> writeRequestsMap, Map<FragmentMeta, Long> readRequestsMap) {
    try {
      storage.lockFragmentRequestsCounter();
      storage.updateFragmentRequests(writeRequestsMap, readRequestsMap);
      storage.incrementFragmentRequestsCounter();
      storage.releaseFragmentRequestsCounter();
    } catch (Exception e) {
      LOGGER.error("encounter error when update fragment requests: ", e);
    }
  }

  @Override
  public void updateFragmentHeat(
      Map<FragmentMeta, Long> writeHotspotMap, Map<FragmentMeta, Long> readHotspotMap) {
    try {
      storage.lockFragmentHeatCounter();
      storage.updateFragmentHeat(writeHotspotMap, readHotspotMap);
      storage.incrementFragmentHeatCounter();
      storage.releaseFragmentHeatCounter();
    } catch (Exception e) {
      LOGGER.error("encounter error when update fragment heat: ", e);
    }
  }

  @Override
  public void clearMonitors() {
    try {
      Thread.sleep(1000);
      if (getIginxList().get(0).getId() == getIginxId()) {
        storage.lockFragmentRequestsCounter();
        storage.lockFragmentHeatCounter();
        storage.lockTimeseriesHeatCounter();

        storage.resetFragmentRequestsCounter();
        storage.resetFragmentHeatCounter();
        storage.resetTimeseriesHeatCounter();
        storage.removeFragmentRequests();
        storage.removeFragmentHeat();
        storage.removeTimeseriesHeat();

        storage.releaseFragmentRequestsCounter();
        storage.releaseFragmentHeatCounter();
        storage.releaseTimeseriesHeatCounter();
      }
      HotSpotMonitor.getInstance().clear();
      RequestsMonitor.getInstance().clear();
    } catch (Exception e) {
      LOGGER.error("encounter error when clear monitors: ", e);
    }
  }

  @Override
  public Pair<Map<FragmentMeta, Long>, Map<FragmentMeta, Long>> loadFragmentHeat() {
    try {
      return storage.loadFragmentHeat(cache);
    } catch (Exception e) {
      LOGGER.error("encounter error when remove fragment heat: ", e);
      return new Pair<>(new HashMap<>(), new HashMap<>());
    }
  }

  @Override
  public void updateFragmentPoints(FragmentMeta fragmentMeta, long points) {
    try {
      storage.updateFragmentPoints(fragmentMeta, points);
    } catch (Exception e) {
      LOGGER.error("encounter error when add fragment points: ", e);
    }
  }

  @Override
  public Map<FragmentMeta, Long> loadFragmentPoints() {
    try {
      return storage.loadFragmentPoints(cache);
    } catch (Exception e) {
      LOGGER.error("encounter error when load fragment points: ", e);
      return new HashMap<>();
    }
  }

  @Override
  public void updateMaxActiveEndKey(long endKey) {
    if (endKey == Long.MIN_VALUE) {
      return;
    }
    maxActiveEndKey.accumulateAndGet(endKey == Long.MAX_VALUE ? endKey : endKey + 1, Math::max);
  }

  @Override
  public long getMaxActiveKey() {
    long end = maxActiveEndKey.get();
    return end == Long.MIN_VALUE ? end : end - 1;
  }

  @Override
  public long getMaxActiveEndKey() {
    long end = maxActiveEndKey.get();
    if (end == Long.MIN_VALUE) {
      return end;
    }
    long margin = TimeUnit.SECONDS.toMillis(Math.max(0, config.getReshardFragmentTimeMargin()));
    long extra = Math.max(0, margin - 1); // Already one past the greatest observed key.
    return end > Long.MAX_VALUE - extra ? Long.MAX_VALUE : end + extra;
  }

  @Override
  public void submitMaxActiveEndKey() {
    try {
      persistMaxActiveEndKey();
    } catch (MetaStorageException e) {
      LOGGER.error("encounter error when submitting max active key: ", e);
    }
  }

  private void persistMaxActiveEndKey() throws MetaStorageException {
    if (maxActiveEndKey.get() == Long.MIN_VALUE) {
      return;
    }
    storage.lockMaxActiveEndKeyStatistics();
    try {
      long published = storage.getMaxActiveEndKeyStatisticsOrDefault(Long.MIN_VALUE);
      storage.addOrUpdateMaxActiveEndKeyStatistics(
          maxActiveEndKey.accumulateAndGet(published, Math::max));
    } finally {
      storage.releaseMaxActiveEndKeyStatistics();
    }
  }
}
