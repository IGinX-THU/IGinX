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

import cn.edu.tsinghua.iginx.metadata.entity.*;
import cn.edu.tsinghua.iginx.metadata.exception.MetaStorageException;
import cn.edu.tsinghua.iginx.metadata.hook.StorageEngineChangeHook;
import cn.edu.tsinghua.iginx.metadata.hook.StorageUnitHook;
import cn.edu.tsinghua.iginx.policy.simple.ColumnCalDO;
import cn.edu.tsinghua.iginx.sql.statement.InsertStatement;
import cn.edu.tsinghua.iginx.thrift.AuthType;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.List;
import java.util.Map;
import java.util.Set;

public interface IMetaManager {

  /** 批量新增存储引擎节点 */
  boolean addStorageEngines(List<StorageEngineMeta> storageEngineMetas);

  /** 删除存储引擎节点（仅限于dummy） */
  boolean removeDummyStorageEngine(long storageEngineId, boolean forAllIginx, boolean checkExist);

  /** 获取所有的存储引擎实例的原信息（包括每个存储引擎的存储单元列表） */
  List<StorageEngineMeta> getStorageEngineList();

  /** 获取与当前iginx连接的存储引擎实例的原信息 */
  List<StorageEngineMeta> getConnectStorageEngines();

  /** 查询某个存储引擎是否已连接 */
  boolean isStorageEngineInConnection(long id);

  List<StorageEngineMeta> getWritableStorageEngineList();

  /** 获取存储引擎实例的数量 */
  int getStorageEngineNum();

  /** 获取某个存储引擎实例的原信息（包括存储引擎的存储单元列表） */
  StorageEngineMeta getStorageEngine(long id);

  StorageUnitMeta getStorageUnit(String id);

  Map<String, StorageUnitMeta> getStorageUnits(Set<String> ids);

  List<StorageUnitMeta> getStorageUnits();

  /** 获取所有活跃的 iginx 节点的元信息 */
  List<IginxMeta> getIginxList();

  /** 获取当前 iginx 节点的元信息 */
  IginxMeta getIginxMeta();

  /** 获取当前 iginx 节点的 ID */
  long getIginxId();

  /** 获取集群中 iginx 节点之间的连通性 */
  Map<Long, Set<Long>> getIginxConnectivity();

  /** 记录 iginx 节点和存储节点的连接信息 */
  void addStorageConnection(List<StorageEngineMeta> storageEngines);

  void updateStorageConnection(List<StorageEngineMeta> storageEngines);

  /**
   * 把存储节点从本 iginx 节点的连接信息里移出（执行任务时发现连接已断开）。
   *
   * @return 之前是否在连接信息里
   */
  boolean removeStorageConnection(long storageEngineId);

  /**
   * 记录某个副本存储单元缺了写入：它不再与主存储单元一致，补齐之前只在主存储单元不可达时才会被读到，且读取结果带警告。 已经记录过的不会重复写元数据。
   *
   * @return 这一次是否改变了状态
   */
  boolean markReplicaStale(String storageUnitId);

  /**
   * 修改副本存储单元的状态：只有当元数据里的状态是 from 之一时才修改，并通知所有节点。
   *
   * @return 是否修改了
   */
  boolean changeReplicaState(String storageUnitId, Set<StorageUnitState> from, StorageUnitState to);

  /** 登记本节点开始补齐某个副本存储单元；已有别的节点在补齐时返回 false */
  boolean beginReplicaRepair(String storageUnitId);

  /** 本节点应答：补齐结束之前，不再让自己的写入到达这个副本存储单元 */
  void ackReplicaRepair(String storageUnitId);

  /** 谁在补齐这个副本存储单元、哪些节点已经应答；没有人在补齐时返回 null */
  Pair<Long, Set<Long>> getReplicaRepair(String storageUnitId);

  void endReplicaRepair(String storageUnitId);

  /** 正在补齐的副本存储单元 */
  Set<String> listReplicaRepairs();

  /** 获取集群中 iginx 节点与存储节点的连接信息 */
  Map<Long, Set<Long>> getStorageConnections();

  /** 获取所有的分片，用于 debug */
  List<FragmentMeta> getFragments();

  List<FragmentMeta> getFragmentsByStorageUnit(String storageUnitId);

  /** 获取某个du的序列和key范围 */
  Pair<ColumnsInterval, KeyInterval> getBoundaryOfStorageUnit(String storageUnitId);

  /** 获取某个列区间的所有分片，不会返回虚拟堆叠分片 */
  Map<ColumnsInterval, List<FragmentMeta>> getFragmentMapByColumnsInterval(
      ColumnsInterval columnsInterval);

  /** 获取某个列区间的所有分片，根据参数决定是否返回虚拟堆叠分片 */
  Map<ColumnsInterval, List<FragmentMeta>> getFragmentMapByColumnsInterval(
      ColumnsInterval columnsInterval, boolean withDummyFragment);

  /** 查询某个列区间是否有虚拟堆叠分片 */
  boolean hasDummyFragment(ColumnsInterval columnsInterval);

  /** 集群中是否存在可写的存储引擎 */
  boolean hasWritableStorageEngines();

  /** 获取某个key区间的所有最新的分片（这些分片一定也都是未终结的分片） */
  Map<ColumnsInterval, FragmentMeta> getLatestFragmentMapByColumnsInterval(
      ColumnsInterval columnsInterval);

  /** 获取全部最新的分片，不会返回虚拟堆叠分片 */
  Map<ColumnsInterval, FragmentMeta> getLatestFragmentMap();

  /** 获取某个列区间在某个时间区间的所有分片，不会返回虚拟堆叠分片。 */
  Map<ColumnsInterval, List<FragmentMeta>> getFragmentMapByColumnsIntervalAndKeyInterval(
      ColumnsInterval columnsInterval, KeyInterval keyInterval);

  /** 获取某个列区间在某个key区间的所有分片，根据参数决定是否返回虚拟堆叠分片 */
  Map<ColumnsInterval, List<FragmentMeta>> getFragmentMapByColumnsIntervalAndKeyInterval(
      ColumnsInterval columnsInterval, KeyInterval keyInterval, boolean withDummyFragment);

  /** 获取某个列的所有分片（按照key排序），会返回虚拟堆叠分片 */
  List<FragmentMeta> getFragmentListByColumnName(String colName);

  /** 获取某个列的最新分片 */
  FragmentMeta getLatestFragmentByColumnName(String colName);

  /** 获取某个列在某个key区间的所有分片（按照分片时间戳排序） */
  List<FragmentMeta> getFragmentListByColumnNameAndKeyInterval(
      String colName, KeyInterval keyInterval);

  /** 创建分片和存储单元 */
  boolean createFragmentsAndStorageUnits(
      List<StorageUnitMeta> storageUnits, List<FragmentMeta> fragments);

  /**
   * 用于负载均衡，切割分片和du
   *
   * @return
   */
  FragmentMeta splitFragmentAndStorageUnit(
      StorageUnitMeta toAddStorageUnit, FragmentMeta toAddFragment, FragmentMeta fragment);

  /** 是否已经创建过分片 */
  boolean hasFragment();

  /** 创建初始分片和初始存储单元 */
  boolean createInitialFragmentsAndStorageUnits(
      List<StorageUnitMeta> storageUnits, List<FragmentMeta> initialFragments);

  /** 用于重分片，在目标节点创建相应的du */
  StorageUnitMeta generateNewStorageUnitMetaByFragment(
      FragmentMeta fragmentMeta, long targetStorageId) throws MetaStorageException;

  /**
   * 为新创建的分片选择存储引擎实例
   *
   * @return 选出的存储引擎实例 Id 列表
   */
  List<Long> selectStorageEngineIdList();

  void registerStorageEngineChangeHook(StorageEngineChangeHook hook);

  boolean addUser(UserMeta user);

  boolean updateUser(String username, String password, Set<AuthType> auths);

  boolean removeUser(String username);

  UserMeta getUser(String username);

  List<UserMeta> getUsers();

  List<UserMeta> getUsers(List<String> username);

  void registerStorageUnitHook(StorageUnitHook hook);

  boolean election();

  void saveColumnsData(InsertStatement statement);

  List<ColumnCalDO> getMaxValueFromColumns();

  Map<String, Double> getColumnsData();

  int updateVersion();

  Map<Integer, Integer> getColumnsVersionMap();

  boolean addPyFunction(PyFunctionMeta pyFunctionMeta);

  boolean updatePyFunction(PyFunctionMeta pyFunctionMeta);

  boolean dropPyFunction(String name);

  PyFunctionMeta getPyFunction(String name);

  List<PyFunctionMeta> getPyFunctions();

  List<PyFunctionMeta> getPyFunctionsByModule(String moduleName);

  boolean storeTransformJob(TransformJobMeta jobMeta);

  boolean updateTransformJob(TransformJobMeta jobMeta);

  boolean dropTransformJob(String name);

  List<TransformJobMeta> getTransformJobs();

  void updateFragmentRequests(
      Map<FragmentMeta, Long> writeRequestsMap, Map<FragmentMeta, Long> readRequestsMap)
      throws Exception;

  void updateFragmentHeat(
      Map<FragmentMeta, Long> writeHotspotMap, Map<FragmentMeta, Long> readHotspotMap)
      throws Exception;

  Pair<Map<FragmentMeta, Long>, Map<FragmentMeta, Long>> loadFragmentHeat() throws Exception;

  void updateFragmentPoints(FragmentMeta fragmentMeta, long points);

  Map<FragmentMeta, Long> loadFragmentPoints() throws Exception;

  void clearMonitors();

  void removeFragment(FragmentMeta fragmentMeta);

  void addFragment(FragmentMeta fragmentMeta);

  void endFragmentByColumnsInterval(FragmentMeta fragmentMeta, String endColumn);

  void updateFragmentByColumnsInterval(ColumnsInterval columnsInterval, FragmentMeta fragmentMeta);

  void updateMaxActiveEndKey(long endKey);

  /** The greatest row key known to have been written, or Long.MIN_VALUE if there is none. */
  long getMaxActiveKey();

  long getMaxActiveEndKey();

  void submitMaxActiveEndKey();

  /** resolve storage engine list from config file */
  List<StorageEngineMeta> getStorageEngineListFromConf();

  int setReplicaNum(int replicaNum);
}
