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
package cn.edu.tsinghua.iginx.metadata.storage;

import cn.edu.tsinghua.iginx.metadata.cache.IMetaCache;
import cn.edu.tsinghua.iginx.metadata.entity.*;
import cn.edu.tsinghua.iginx.metadata.exception.MetaStorageException;
import cn.edu.tsinghua.iginx.metadata.hook.*;
import cn.edu.tsinghua.iginx.metadata.utils.ReshardStatus;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.List;
import java.util.Map;
import java.util.Set;

public interface IMetaStorage {

  Map<Long, IginxMeta> loadIginx() throws MetaStorageException;

  IginxMeta registerIginx(IginxMeta iginx) throws MetaStorageException;

  void registerIginxChangeHook(IginxChangeHook hook);

  Map<Long, StorageEngineMeta> loadStorageEngine(List<StorageEngineMeta> storageEngines)
      throws MetaStorageException;

  long addStorageEngine(long iginxId, StorageEngineMeta storageEngine) throws MetaStorageException;

  /** Publish a validated replacement without removing the engine or its connections. */
  boolean replaceReadOnlyStorage(StorageEngineMeta replacement) throws MetaStorageException;

  void removeDummyStorageEngine(long iginxId, long storageEngineId, boolean forAllIginx)
      throws MetaStorageException;

  void registerStorageChangeHook(StorageChangeHook hook);

  void refreshAchievableIginx(IginxMeta iginx) throws MetaStorageException;

  /** Replaces the record of the peers that the given node reaches. */
  void updateAchievableIginx(IginxMeta iginx, Set<Long> reachable) throws MetaStorageException;

  /**
   * Puts the membership record of the given node back, under the id it has, if the record is gone
   * (it is bound to the session of the node with this storage). Returns whether it was gone.
   */
  default boolean ensureIginxRegistered(IginxMeta iginx) throws MetaStorageException {
    return false;
  }

  /**
   * The hook runs whenever the connection to this storage is back after an interruption; the
   * session may then be a new one. It runs on a thread of the client and must not block.
   */
  default void registerSessionRecoveryHook(Runnable hook) {}

  Map<Long, Set<Long>> refreshClusterIginxConnectivity() throws MetaStorageException;

  /**
   * Opens the record of a repair of the replica storage unit, run by the given iginx. Returns false
   * if another iginx holds the record. The record ends with {@link #endStorageUnitRepair}, and,
   * where the storage can tell, with the iginx that opened it.
   */
  boolean beginStorageUnitRepair(String storageUnitId, long iginxId) throws MetaStorageException;

  /**
   * The given iginx lets no write of its own reach the storage unit until the repair ends. It
   * answers the record that is open now: a later repair of the unit does not see it.
   */
  void ackStorageUnitRepair(String storageUnitId, long iginxId) throws MetaStorageException;

  /** Who repairs the storage unit, and who acknowledged that repair; null if nobody repairs it. */
  Pair<Long, Set<Long>> getStorageUnitRepair(String storageUnitId) throws MetaStorageException;

  void endStorageUnitRepair(String storageUnitId) throws MetaStorageException;

  /** The storage units that are being repaired right now. */
  Set<String> listStorageUnitRepairs() throws MetaStorageException;

  /** Takes the storage engine out of the ones that the given iginx is connected to. */
  void removeStorageConnection(long iginxId, long storageEngineId) throws MetaStorageException;

  void addStorageConnection(long iginxId, List<StorageEngineMeta> storageEngines)
      throws MetaStorageException;

  Map<Long, Set<Long>> refreshClusterStorageConnections() throws MetaStorageException;

  Map<String, StorageUnitMeta> loadStorageUnit() throws MetaStorageException;

  void lockStorageUnit() throws MetaStorageException;

  String addStorageUnit() throws MetaStorageException;

  void updateStorageUnit(StorageUnitMeta storageUnitMeta) throws MetaStorageException;

  void releaseStorageUnit() throws MetaStorageException;

  /**
   * Changes the state of a storage unit, as it is in this storage and not in a cache: nothing
   * happens, and false is returned, unless the state is one of {@code from}. Only called with the
   * storage unit lock held.
   */
  boolean changeStorageUnitState(
      String storageUnitId, java.util.Set<StorageUnitState> from, StorageUnitState to)
      throws MetaStorageException;

  void registerStorageUnitChangeHook(StorageUnitChangeHook hook);

  Map<ColumnsInterval, List<FragmentMeta>> loadFragment() throws MetaStorageException;

  void lockFragment() throws MetaStorageException;

  List<FragmentMeta> getFragmentListByColumnNameAndKeyInterval(
      String columnName, KeyInterval keyInterval);

  Map<ColumnsInterval, List<FragmentMeta>> getFragmentMapByColumnsIntervalAndKeyInterval(
      ColumnsInterval columnsInterval, KeyInterval keyInterval);

  void updateFragment(FragmentMeta fragmentMeta) throws MetaStorageException;

  void updateFragmentByColumnsInterval(ColumnsInterval columnsInterval, FragmentMeta fragmentMeta)
      throws MetaStorageException;

  void removeFragment(FragmentMeta fragmentMeta) throws MetaStorageException;

  void addFragment(FragmentMeta fragmentMeta) throws MetaStorageException;

  void releaseFragment() throws MetaStorageException;

  void registerFragmentChangeHook(FragmentChangeHook hook);

  List<UserMeta> loadUser(UserMeta userMeta) throws MetaStorageException;

  void registerUserChangeHook(UserChangeHook hook);

  void addUser(UserMeta userMeta) throws MetaStorageException;

  void updateUser(UserMeta userMeta) throws MetaStorageException;

  long removeUser(String username) throws MetaStorageException;

  void registerTimeseriesChangeHook(TimeSeriesChangeHook hook);

  void registerVersionChangeHook(VersionChangeHook hook);

  boolean election();

  void updateTimeseriesData(Map<String, Double> timeseriesData, long iginxid, long version)
      throws Exception;

  Map<String, Double> getColumnsData();

  void registerPolicy(long iginxId, int num) throws Exception;

  int updateVersion();

  void registerPyFunctionChangeHook(PyFunctionChangeHook hook);

  List<PyFunctionMeta> loadPyFunction() throws MetaStorageException;

  void addPyFunction(PyFunctionMeta pyFunctionMeta) throws MetaStorageException;

  void updatePyFunction(PyFunctionMeta pyFunctionMeta) throws MetaStorageException;

  void dropPyFunction(String name) throws MetaStorageException;

  void registerTransformJobChangeHook(TransformJobChangeHook hook);

  void storeTransformJob(TransformJobMeta jobMeta) throws MetaStorageException;

  void dropTransformJob(String name) throws MetaStorageException;

  void updateTransformJob(TransformJobMeta jobMeta) throws MetaStorageException;

  List<TransformJobMeta> loadTransformJobs() throws MetaStorageException;

  void updateTimeseriesLoad(Map<String, Long> timeseriesLoadMap) throws Exception;

  Map<String, Long> loadTimeseriesHeat() throws MetaStorageException, Exception;

  void removeTimeseriesHeat() throws MetaStorageException;

  void lockTimeseriesHeatCounter() throws MetaStorageException;

  void incrementTimeseriesHeatCounter() throws MetaStorageException;

  void resetTimeseriesHeatCounter() throws MetaStorageException;

  void releaseTimeseriesHeatCounter() throws MetaStorageException;

  int getTimeseriesHeatCounter() throws MetaStorageException;

  void updateFragmentRequests(
      Map<FragmentMeta, Long> writeRequestsMap, Map<FragmentMeta, Long> readRequestsMap)
      throws Exception;

  void removeFragmentRequests() throws MetaStorageException;

  void lockFragmentRequestsCounter() throws MetaStorageException;

  void incrementFragmentRequestsCounter() throws MetaStorageException;

  void resetFragmentRequestsCounter() throws MetaStorageException;

  void releaseFragmentRequestsCounter() throws MetaStorageException;

  int getFragmentRequestsCounter() throws MetaStorageException;

  Map<FragmentMeta, Long> loadFragmentPoints(IMetaCache cache) throws Exception;

  void deleteFragmentPoints(ColumnsInterval columnsInterval, KeyInterval keyInterval)
      throws Exception;

  void updateFragmentPoints(FragmentMeta fragmentMeta, long points) throws Exception;

  void updateFragmentHeat(
      Map<FragmentMeta, Long> writeHotspotMap, Map<FragmentMeta, Long> readHotspotMap)
      throws Exception;

  Pair<Map<FragmentMeta, Long>, Map<FragmentMeta, Long>> loadFragmentHeat(IMetaCache cache)
      throws Exception;

  void removeFragmentHeat() throws MetaStorageException;

  void lockFragmentHeatCounter() throws MetaStorageException;

  void incrementFragmentHeatCounter() throws MetaStorageException;

  void resetFragmentHeatCounter() throws MetaStorageException;

  void releaseFragmentHeatCounter() throws MetaStorageException;

  int getFragmentHeatCounter() throws MetaStorageException;

  boolean proposeToReshard() throws MetaStorageException;

  void lockReshardStatus() throws MetaStorageException;

  void updateReshardStatus(ReshardStatus status) throws MetaStorageException;

  void releaseReshardStatus() throws MetaStorageException;

  void removeReshardStatus() throws MetaStorageException;

  void registerReshardStatusHook(ReshardStatusChangeHook hook);

  void lockReshardCounter() throws MetaStorageException;

  void incrementReshardCounter() throws MetaStorageException;

  void resetReshardCounter() throws MetaStorageException;

  void releaseReshardCounter() throws MetaStorageException;

  void removeReshardCounter() throws MetaStorageException;

  void registerReshardCounterChangeHook(ReshardCounterChangeHook hook);

  void lockMaxActiveEndKeyStatistics() throws MetaStorageException;

  void addOrUpdateMaxActiveEndKeyStatistics(long endKey) throws MetaStorageException;

  long getMaxActiveEndKeyStatistics() throws MetaStorageException;

  /** Legacy backends used different valid keys (0 or -1) for an absent statistic. */
  default long getMaxActiveEndKeyStatisticsOrDefault(long absent) throws MetaStorageException {
    return getMaxActiveEndKeyStatistics();
  }

  void releaseMaxActiveEndKeyStatistics() throws MetaStorageException;

  void registerMaxActiveEndKeyStatisticsChangeHook(MaxActiveEndKeyStatisticsChangeHook hook)
      throws MetaStorageException;

  int setReplicaNum(int replicaNum) throws MetaStorageException;
}
