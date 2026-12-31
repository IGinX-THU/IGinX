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
package cn.edu.tsinghua.iginx;

import static cn.edu.tsinghua.iginx.metadata.utils.IdUtils.generateDummyStorageUnitId;
import static cn.edu.tsinghua.iginx.metadata.utils.StorageEngineUtils.*;
import static cn.edu.tsinghua.iginx.utils.ByteUtils.getLongArrayFromByteBuffer;
import static cn.edu.tsinghua.iginx.utils.HostUtils.*;
import static cn.edu.tsinghua.iginx.utils.StringUtils.isEqual;

import cn.edu.tsinghua.iginx.auth.FilePermissionManager;
import cn.edu.tsinghua.iginx.auth.SessionManager;
import cn.edu.tsinghua.iginx.auth.UploadRegistry;
import cn.edu.tsinghua.iginx.auth.UserManager;
import cn.edu.tsinghua.iginx.auth.entity.FileAccessType;
import cn.edu.tsinghua.iginx.auth.utils.FilePermissionRuleNameFilters;
import cn.edu.tsinghua.iginx.conf.Config;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.conf.Constants;
import cn.edu.tsinghua.iginx.engine.ContextBuilder;
import cn.edu.tsinghua.iginx.engine.StatementExecutor;
import cn.edu.tsinghua.iginx.engine.logical.optimizer.IRuleCollection;
import cn.edu.tsinghua.iginx.engine.physical.PhysicalEngineImpl;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.storage.IStorage;
import cn.edu.tsinghua.iginx.engine.physical.storage.StorageManager;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.Result;
import cn.edu.tsinghua.iginx.engine.shared.exception.UncheckedExecutionException;
import cn.edu.tsinghua.iginx.engine.shared.function.manager.FunctionManager;
import cn.edu.tsinghua.iginx.exception.StatusCode;
import cn.edu.tsinghua.iginx.metadata.DefaultMetaManager;
import cn.edu.tsinghua.iginx.metadata.IMetaManager;
import cn.edu.tsinghua.iginx.metadata.entity.*;
import cn.edu.tsinghua.iginx.resource.QueryResourceManager;
import cn.edu.tsinghua.iginx.security.SecurityConfig;
import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.transform.exception.TransformException;
import cn.edu.tsinghua.iginx.transform.exec.TransformJobManager;
import cn.edu.tsinghua.iginx.utils.*;
import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.thrift.TApplicationException;
import org.apache.thrift.TException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class IginxWorker implements IService.Iface {

  private static final Logger LOGGER = LoggerFactory.getLogger(IginxWorker.class);

  private static final Config config = ConfigDescriptor.getInstance().getConfig();

  private static final IginxWorker instance = new IginxWorker();

  private final IMetaManager metaManager = DefaultMetaManager.getInstance();

  private final UserManager userManager = UserManager.getInstance();

  private final SessionManager sessionManager = SessionManager.getInstance();

  private final QueryResourceManager queryManager = QueryResourceManager.getInstance();

  private final ContextBuilder contextBuilder = ContextBuilder.getInstance();

  private final StatementExecutor executor = StatementExecutor.getInstance();

  // to init scheduled jobs
  private final TransformJobManager transformJobManager = TransformJobManager.getInstance();

  private IginxWorker() {
    // if there are new local filesystem in conf, add them to cluster.
    if (!addLocalStorageEngineMetas()) {
      LOGGER.error("there are no valid storage engines!");
      System.exit(-1);
    }
    loadReplicaNum();
  }

  private boolean addLocalStorageEngineMetas() {
    List<StorageEngineMeta> localMetas = new ArrayList<>();
    boolean hasOtherMetas = false;
    Status status = new Status(RpcUtils.SUCCESS.code);
    for (StorageEngineMeta metaFromConf : metaManager.getStorageEngineListFromConf()) {
      if (!isEmbeddedStorageEngine(metaFromConf.getStorageEngine())) {
        hasOtherMetas = true;
        continue;
      }
      Map<String, String> extraParams = metaFromConf.getExtraParams();
      if (!checkEmbeddedStorageExtraParams(metaFromConf.getStorageEngine(), extraParams)) {
        LOGGER.error(
            "missing params or providing invalid ones for {} in config file.", metaFromConf);
        status.addToSubStatus(RpcUtils.FAILURE);
        continue;
      }
      metaFromConf.setExtraParams(extraParams);
      boolean hasAdded = false;
      for (StorageEngineMeta meta : metaManager.getStorageEngineList()) {
        if (metaFromConf.equals(meta)) {
          hasAdded = true;
          break;
        }
      }
      if (hasAdded) {
        hasOtherMetas = true;
        continue;
      }
      if (isLocal(metaFromConf)) {
        localMetas.add(metaFromConf);
      }
    }
    if (!localMetas.isEmpty()) {
      addStorageEngineMetas(localMetas, status);
    } else if (!hasOtherMetas) {
      return false;
    }
    return true;
  }

  private void loadReplicaNum() {
    int replicaNumConf = config.getReplicaNum();
    int writableStorageNum = metaManager.getWritableStorageEngineList().size();
    int replicaNumToBeSet = Math.max(0, replicaNumConf);
    int replicaNumInMeta = metaManager.setReplicaNum(replicaNumToBeSet);
    config.setReplicaNum(replicaNumInMeta);
    if (writableStorageNum < (long) replicaNumInMeta + 1) {
      LOGGER.warn(
          "Only {} writable storage engines are available; {} are required for replication.",
          writableStorageNum,
          (long) replicaNumInMeta + 1);
    }
    LOGGER.info("Replica number has been set to {}.", replicaNumInMeta);
  }

  public static IginxWorker getInstance() {
    return instance;
  }

  @Override
  public OpenSessionResp openSession(OpenSessionReq req) throws TApplicationException {
    SessionManager.checkProtocolVersion(req);
    return sessionManager.openSession(req);
  }

  @Override
  public Status closeSession(CloseSessionReq req) {
    if (SecurityConfig.getInstance().isEnabled()
        && !sessionManager.isValidSession(req.getSessionId())) {
      return RpcUtils.ACCESS_DENY;
    }
    sessionManager.closeSession(req.getSessionId());
    return RpcUtils.SUCCESS;
  }

  @Override
  public Status deleteColumns(DeleteColumnsReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "deleteColumns")) {
      return RpcUtils.ACCESS_DENY;
    }
    RequestContext ctx = contextBuilder.build(req);
    executor.execute(ctx);
    return ctx.getResult().getStatus();
  }

  @Override
  public Status insertColumnRecords(InsertColumnRecordsReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "insertColumnRecords")) {
      return RpcUtils.ACCESS_DENY;
    }
    if (!StringUtils.allHasMoreThanOneSubPath(req.getPaths())) {
      LOGGER.error("Insert paths must have more than one sub paths.");
      return RpcUtils.FAILURE;
    }
    return executeInsert(() -> contextBuilder.build(req));
  }

  @Override
  public Status insertNonAlignedColumnRecords(InsertNonAlignedColumnRecordsReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "insertNonAlignedColumnRecords")) {
      return RpcUtils.ACCESS_DENY;
    }
    if (!StringUtils.allHasMoreThanOneSubPath(req.getPaths())) {
      LOGGER.error("Insert paths must have more than one sub paths.");
      return RpcUtils.FAILURE;
    }
    return executeInsert(() -> contextBuilder.build(req));
  }

  @Override
  public Status insertRowRecords(InsertRowRecordsReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "insertRowRecords")) {
      return RpcUtils.ACCESS_DENY;
    }
    if (!StringUtils.allHasMoreThanOneSubPath(req.getPaths())) {
      LOGGER.error("Insert paths must have more than one sub paths.");
      return RpcUtils.FAILURE;
    }
    return executeInsert(() -> contextBuilder.build(req));
  }

  @Override
  public Status insertNonAlignedRowRecords(InsertNonAlignedRowRecordsReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "insertNonAlignedRowRecords")) {
      return RpcUtils.ACCESS_DENY;
    }
    if (!StringUtils.allHasMoreThanOneSubPath(req.getPaths())) {
      LOGGER.error("Insert paths must have more than one sub paths.");
      return RpcUtils.FAILURE;
    }
    return executeInsert(() -> contextBuilder.build(req));
  }

  private Status executeInsert(Supplier<RequestContext> request) {
    RequestContext ctx;
    try {
      ctx = request.get();
    } catch (UncheckedExecutionException e) {
      return RpcUtils.ErrorStatus(e.getMessage());
    }
    executor.execute(ctx);
    return ctx.getResult().getStatus();
  }

  @Override
  public Status deleteDataInColumns(DeleteDataInColumnsReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "deleteDataInColumns")) {
      return RpcUtils.ACCESS_DENY;
    }
    RequestContext ctx = contextBuilder.build(req);
    executor.execute(ctx);
    return ctx.getResult().getStatus();
  }

  @Override
  public QueryDataResp queryData(QueryDataReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "queryData")) {
      return new QueryDataResp(RpcUtils.ACCESS_DENY);
    }
    RequestContext ctx = contextBuilder.build(req);
    executor.execute(ctx);
    return ctx.getResult().getQueryDataResp();
  }

  @Override
  public Status removeStorageEngine(RemoveStorageEngineReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "removeStorageEngine")) {
      return RpcUtils.ACCESS_DENY;
    }
    List<RemovedStorageEngineInfo> removedStorageEngineInfoList =
        req.getRemovedStorageEngineInfoList();
    Status status = new Status(RpcUtils.SUCCESS.code);

    for (RemovedStorageEngineInfo info : removedStorageEngineInfoList) {
      StorageEngineMeta storageEngineMeta = null;
      String infoIp = convertHostNameToHostAddress(info.getIp());
      String infoSchemaPrefix = info.getSchemaPrefix();
      String infoDataPrefix = info.getDataPrefix();
      int infoPort = info.getPort();
      for (StorageEngineMeta meta : metaManager.getStorageEngineList()) {
        String metaIp = meta.getIp(),
            metaSchemaPrefix = meta.getSchemaPrefix(),
            metaDataPrefix = meta.getDataPrefix();
        int metaPort = meta.getPort();
        if (!infoIp.equals(metaIp)) {
          continue;
        }
        if (infoPort != metaPort) {
          continue;
        }
        if (!isEqual(infoSchemaPrefix, metaSchemaPrefix)) {
          continue;
        }
        if (!isEqual(infoDataPrefix, metaDataPrefix)) {
          continue;
        }
        storageEngineMeta = meta;
        break;
      }
      if (storageEngineMeta == null
          || storageEngineMeta.getDummyFragment() == null
          || storageEngineMeta.getDummyStorageUnit() == null) {
        partialFailAndLog(status, String.format("dummy storage engine %s does not exist.", info));
        continue;
      }
      if (!storageEngineMeta.isHasData()) {
        partialFailAndLog(status, String.format("dummy storage engine %s has no data.", info));
        continue;
      }
      if (!storageEngineMeta.isReadOnly()) {
        partialFailAndLog(status, String.format("dummy storage engine %s is not read-only.", info));
        continue;
      }
      // 更新 zk 以及缓存中的元数据信息
      if (!metaManager.removeDummyStorageEngine(
          storageEngineMeta.getId(), req.isForAllIginx(), true)) {
        partialFailAndLog(
            status,
            String.format("unexpected error during removing dummy storage engine %s.", info));
      }
    }

    if (status.isSetSubStatus()) {
      if (status.subStatus.size() == removedStorageEngineInfoList.size()) {
        status.setCode(RpcUtils.FAILURE.code); // 所有请求均失败
        status.setMessage("remove history data source failed");
      } else {
        status.setCode(RpcUtils.PARTIAL_SUCCESS.code); // 部分请求失败
        status.setMessage("remove history data source succeeded partially");
      }
    }

    return status;
  }

  @Override
  public Status addStorageEngines(AddStorageEnginesReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "addStorageEngines")) {
      return RpcUtils.ACCESS_DENY;
    }
    List<StorageEngine> storageEngines = req.getStorageEngines();
    List<StorageEngineMeta> storageEngineMetas = new ArrayList<>();
    Status status = new Status(RpcUtils.SUCCESS.code);

    for (StorageEngine storageEngine : storageEngines) {
      String ip = convertHostNameToHostAddress(storageEngine.getIp());
      int port = storageEngine.getPort();
      StorageEngineType type = storageEngine.getType();
      Map<String, String> extraParams = storageEngine.getExtraParams();
      // 仅add时，默认为true
      boolean hasData = Boolean.parseBoolean(extraParams.getOrDefault(Constants.HAS_DATA, "true"));
      String dataPrefix = null;
      if (hasData && extraParams.containsKey(Constants.DATA_PREFIX)) {
        dataPrefix = extraParams.get(Constants.DATA_PREFIX);
      }
      // 仅add时，默认为true
      boolean readOnly =
          Boolean.parseBoolean(extraParams.getOrDefault(Constants.IS_READ_ONLY, "true"));

      if (!isValidHost(ip)) { // IP 不合法
        partialFailAndLog(status, String.format("ip %s is invalid.", ip));
        continue;
      }
      if (isEmbeddedStorageEngine(type) && !isLocalHost(ip)) { // 非本地的文件系统引擎不可注册
        partialFailAndLog(
            status, String.format("redirect to %s:%s.", ip, extraParams.get("iginx_port")));
        continue;
      }
      if (!hasData & readOnly) { // 无意义的存储引擎：不带数据且只读
        partialFailAndLog(
            status,
            String.format("normal storage engine %s should not be read-only.", storageEngine));
        continue;
      }
      if (isEmbeddedStorageEngine(type)) {
        // ADD defaults to a read-only history mount, unlike a storageEngineList entry.
        extraParams = new HashMap<>(extraParams);
        extraParams.put(Constants.HAS_DATA, Boolean.toString(hasData));
        extraParams.put(Constants.IS_READ_ONLY, Boolean.toString(readOnly));
      }
      if (!checkEmbeddedStorageExtraParams(type, extraParams)) { // 参数不合法
        partialFailAndLog(
            status,
            String.format(
                "missing params or providing invalid ones for %s in statement.", storageEngine));
        continue;
      }
      String schemaPrefix = extraParams.get(Constants.SCHEMA_PREFIX);
      StorageEngineMeta meta =
          new StorageEngineMeta(
              -1,
              ip,
              port,
              hasData,
              dataPrefix,
              schemaPrefix,
              readOnly,
              extraParams,
              type,
              metaManager.getIginxId());
      storageEngineMetas.add(meta);
    }

    if (status.isSetSubStatus()) {
      if (status.subStatus.size() == storageEngines.size()) {
        status
            .setCode(RpcUtils.FAILURE.code)
            .setMessage("No valid engine can be registered. Detailed information:\n");
        appendFullMsg(status);
        return status;
      } else {
        status.setCode(RpcUtils.PARTIAL_SUCCESS.code); // 部分请求失败，message待后续处理时设置
      }
    }

    addStorageEngineMetas(storageEngineMetas, status, false);
    return status;
  }

  private void addStorageEngineMetas(List<StorageEngineMeta> storageEngineMetas, Status status) {
    addStorageEngineMetas(storageEngineMetas, status, true);
    if (status.code != RpcUtils.SUCCESS.code) {
      LOGGER.error("add local storage engines failed when initializing IginxWorker!");
    }
  }

  private void addStorageEngineMetas(
      List<StorageEngineMeta> storageEngineMetas, Status status, boolean hasChecked) {
    List<StorageEngineMeta> storageEnginesExistInMeta = new ArrayList<>();
    // 检测是否与已有的存储引擎冲突
    if (!hasChecked) {
      List<StorageEngineMeta> currentStorageEngines = metaManager.getStorageEngineList();
      List<StorageEngineMeta> storageEnginesToBeRemoved = new ArrayList<>();
      for (StorageEngineMeta storageEngine : storageEngineMetas) {
        for (StorageEngineMeta currentStorageEngine : currentStorageEngines) {
          if (storageEngine.equals(currentStorageEngine)) {
            if (!metaManager.getConnectStorageEngines().contains(currentStorageEngine)) {
              // 元数据里注册过该数据库，仅需重新连接
              setDummyInfo(storageEngine, currentStorageEngine.getId());
              storageEngine.setId(currentStorageEngine.getId());
              storageEnginesExistInMeta.add(storageEngine);
            } else {
              // 存在相同数据库
              storageEnginesToBeRemoved.add(storageEngine);
              partialFailAndLog(
                  status, String.format("repeatedly add storage engine %s.", storageEngine));
            }
            break;
          } else if (storageEngine.isSameAddress(currentStorageEngine)) {
            LOGGER.debug(
                "same address engine {} for new engine {}.", currentStorageEngine, storageEngine);
            // 已有相同IP、端口的数据库
            if (StorageManager.testEngineConnection(currentStorageEngine)) {
              LOGGER.debug("old engine can be connected");
              // 已有的数据库仍可连接
              if (currentStorageEngine.contains(storageEngine)) {
                // 已有数据库能够覆盖新注册的数据库，拒绝注册
                storageEnginesToBeRemoved.add(storageEngine);
                partialFailAndLog(
                    status,
                    String.format(
                        "engine:%s would not be registered: duplicate data coverage detected. Please check existing engines.",
                        storageEngine));
              }
            } else {
              LOGGER.debug("old engine cannot be connected");
              // 已有的数据库无法连接了，若是只读，直接删除
              if (currentStorageEngine.isReadOnly() && currentStorageEngine.isHasData()) {
                metaManager.removeDummyStorageEngine(currentStorageEngine.getId(), true, true);
                LOGGER.warn(
                    "Existing dummy Storage engine {} cannot be connected and will be removed.",
                    currentStorageEngine);
              } else {
                // 并非只读，需要手动操作，拒绝注册同地址引擎
                storageEnginesToBeRemoved.add(storageEngine);
                partialFailAndLog(
                    status,
                    String.format(
                        "Existing Storage engine %s cannot be connected. New engine %s will not be registered.",
                        currentStorageEngine, storageEngine));
              }
            }
          }
        }
      }
      if (!storageEnginesToBeRemoved.isEmpty()) {
        storageEngineMetas.removeAll(storageEnginesToBeRemoved);
        if (storageEngineMetas.isEmpty()) {
          status
              .setCode(RpcUtils.FAILURE.code)
              .setMessage("No valid engine can be registered. Detailed information:\n");
          appendFullMsg(status);
          return;
        }
      }
    }
    if (!storageEngineMetas.isEmpty()
        && storageEngineMetas.stream().anyMatch(e -> !e.isReadOnly())) {
      storageEngineMetas
          .get(storageEngineMetas.size() - 1)
          .setNeedReAllocate(true); // 如果这批节点不是只读的话，每一批最后一个是 true，表示需要进行扩容
    }

    Iterator<StorageEngineMeta> iterator = storageEngineMetas.iterator();
    while (iterator.hasNext()) {
      // 首先去掉ip不合要求的本地引擎（本地引擎必须在同地址的IGinX节点注册）
      StorageEngineMeta meta = iterator.next();
      if (isEmbeddedStorageEngine(meta.getStorageEngine())) {
        if (!isLocal(meta)) {
          partialFailAndLog(status, String.format("storage engine %s needs to be local.", meta));
          iterator.remove();
          continue;
        }
      }
      // 然后设置dummy信息
      if (meta.isHasData()) {
        boolean success = setDummyInfo(meta, meta.getId());
        if (!success) {
          partialFailAndLog(
              status,
              String.format(
                  "Failed to read data in dummy storage engine %s. Please check params:%s;%s.",
                  meta.getStorageEngine(), meta, meta.getExtraParams()));
          iterator.remove();
        }
      }
    }

    iterator = storageEngineMetas.iterator();
    StorageManager storageManager = PhysicalEngineImpl.getInstance().getStorageManager();
    while (iterator.hasNext()) {
      StorageEngineMeta meta = iterator.next();
      // 为什么本地文件系统必须先init instance，再加入meta，storageManager：当数据源信息被加入meta，集群内其他节点都会立刻去尝试连接本地文件引擎的服务
      // 因此必须先init开启服务，然后在加入meta时获取唯一数据源id，再将id和引擎送入storageManager进行登记
      // 其他类型的引擎也需要先init初始化，以在修改元数据前确保引擎可用
      boolean existing = storageEnginesExistInMeta.contains(meta);
      if (existing) {
        if (storageManager.addStorage(meta)) {
          metaManager.addStorageConnection(Collections.singletonList(meta));
          continue;
        }
      } else {
        IStorage storage = StorageManager.initStorageInstance(meta);
        if (storage == null) {
          partialFailAndLog(status, String.format("init storage engine %s failed", meta));
          iterator.remove();
          continue;
        }
        if (!metaManager.addStorageEngines(Collections.singletonList(meta))) {
          StorageManager.releaseUnregisteredStorage(storage);
        } else if (storageManager.addStorage(meta, storage)) {
          metaManager.updateStorageConnection(Collections.singletonList(meta));
          continue;
        }
      }
      partialFailAndLog(status, String.format("add storage engine %s failed.", meta));
      iterator.remove();
    }
    if (status.isSetSubStatus()) {
      if (storageEngineMetas.isEmpty()) {
        // 所有请求均失败
        status
            .setCode(RpcUtils.FAILURE.code)
            .setMessage("No valid engine can be registered. Detailed information:\n");
        appendFullMsg(status);
      } else {
        // 部分请求失败
        status
            .setCode(RpcUtils.PARTIAL_SUCCESS.code)
            .setMessage("Some of the engines cannot be registered. Detailed information:\n");
        appendFullMsg(status);
      }
    }
  }

  private static boolean setDummyInfo(StorageEngineMeta meta, long id) {
    if (meta.getDummyFragment() != null && meta.getDummyStorageUnit() != null) {
      return true;
    }
    String dataPrefix = meta.getDataPrefix();
    return setDummyBoundary(meta, id, StorageManager.getBoundaryOfStorage(meta, dataPrefix));
  }

  private static boolean setDummyBoundary(
      StorageEngineMeta meta, long id, Pair<ColumnsInterval, KeyInterval> boundary) {
    String dataPrefix = meta.getDataPrefix();
    String schemaPrefix = meta.getSchemaPrefix();
    StorageUnitMeta dummyStorageUnit = new StorageUnitMeta(generateDummyStorageUnitId(id), id);
    dummyStorageUnit.setMasterId(dummyStorageUnit.getId());
    if (boundary == null) {
      return false;
    }
    LOGGER.info("boundary for {}: {}", meta, boundary);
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
    meta.setDummyStorageUnit(dummyStorageUnit);
    meta.setDummyFragment(dummyFragment);
    return true;
  }

  /** add failed sub status and log the message */
  private static void partialFailAndLog(Status status, String errMsg) {
    LOGGER.error(errMsg);
    status.addToSubStatus(
        new Status(StatusCode.STATEMENT_EXECUTION_ERROR.getStatusCode()).setMessage(errMsg));
  }

  /** append messages of sub status to the message of main status */
  private static void appendFullMsg(Status status) {
    StringBuilder msg = new StringBuilder(status.getMessage());
    for (Status subStatus : status.getSubStatus()) {
      msg.append("* ").append(subStatus.getMessage()).append("\n");
    }
    status.setMessage(String.valueOf(msg));
  }

  /** This function is only for read-only dummy, temporarily */
  @Override
  public Status alterStorageEngine(AlterStorageEngineReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "alterStorageEngine")) {
      return RpcUtils.ACCESS_DENY;
    }
    Status status = new Status(RpcUtils.SUCCESS.code);
    long targetId = req.getEngineId();
    Map<String, String> newParams = req.getNewParams();
    StorageEngineMeta targetMeta = metaManager.getStorageEngine(targetId);
    if (targetMeta == null) {
      status.setCode(RpcUtils.FAILURE.code);
      status.setMessage("No engine found with id:" + targetId);
      return status;
    }
    if (!targetMeta.isHasData() || !targetMeta.isReadOnly()) {
      status.setCode(RpcUtils.FAILURE.code);
      status.setMessage(
          "Only read-only & dummy engines' params can be altered. Engine with id("
              + targetId
              + ") cannot be altered.");
      return status;
    }

    // update meta info: reject immutable params (single source of truth from Constants)
    boolean filesystem = isEmbeddedStorageEngine(targetMeta.getStorageEngine());
    List<String> disallowed =
        newParams.keySet().stream()
            .filter(
                k -> Constants.ALTER_ENGINE_IMMUTABLE_PARAMS.contains(k.toLowerCase(Locale.ROOT)))
            .sorted()
            .collect(Collectors.toList());
    if (!disallowed.isEmpty()) {
      status.setCode(RpcUtils.FAILURE.code);
      status.setMessage(
          "The following options cannot be altered: "
              + String.join(", ", disallowed)
              + ". Removing and adding a new engine is recommended.");
      return status;
    }
    Map<String, String> options = new HashMap<>(targetMeta.getExtraParams());
    options.putAll(newParams);
    if (filesystem) {
      // A changed root gets its own default prefix unless the caller set a custom prefix.
      if (newParams.containsKey(Constants.DUMMY_DIR)
          && !newParams.containsKey(Constants.EMBEDDED_PREFIX)
          && Objects.equals(
              options.get(Constants.EMBEDDED_PREFIX),
              StorageEngineMeta.extractEmbeddedPrefix(
                  targetMeta.getExtraParams().get(Constants.DUMMY_DIR)))) {
        options.remove(Constants.EMBEDDED_PREFIX);
      }
      options.put(Constants.HAS_DATA, "true");
      options.put(Constants.IS_READ_ONLY, "true");
      if (!checkEmbeddedStorageExtraParams(targetMeta.getStorageEngine(), options)) {
        return new Status(RpcUtils.FAILURE.code)
            .setMessage(
                "Invalid filesystem directories or permissions. The original mount is unchanged.");
      }
      StorageEngineMeta candidate = targetMeta.newMount(options);
      try {
        if (!isLocal(targetMeta) || !isLocal(candidate)) {
          return new Status(RpcUtils.FAILURE.code)
              .setMessage(
                  "Reload the filesystem mount on its serving IGinX node with its local iginx_port.");
        }
        Pair<IStorage, ?> local =
            PhysicalEngineImpl.getInstance().getStorageManager().getStorage(targetId);
        if (local != null
            && local.k.reloadReadOnly(
                candidate,
                boundary ->
                    setDummyBoundary(candidate, targetId, boundary)
                        && DefaultMetaManager.getInstance().replaceReadOnlyStorage(candidate))) {
          return status;
        }
        return new Status(RpcUtils.FAILURE.code)
            .setMessage("Mount unavailable or changed concurrently. Refresh SHOW CLUSTER INFO.");
      } catch (Exception ex) {
        LOGGER.warn(
            "Cannot reload filesystem mount {} ({})", targetId, ex.getClass().getSimpleName());
        return new Status(RpcUtils.FAILURE.code)
            .setMessage(
                "Invalid filesystem options or unavailable data. The original mount is unchanged.");
      }
    }
    StorageEngineMeta updated = targetMeta.newMount(options);

    // remove, then add
    if (!metaManager.removeDummyStorageEngine(targetId, true, true)) {
      LOGGER.error("unexpected error during removing dummy storage engine {}.", targetMeta);
      status.setCode(RpcUtils.FAILURE.code);
      status.setMessage("unexpected error occurred. Please check server log.");
      return status;
    }

    addStorageEngineMetas(new ArrayList<>(Collections.singletonList(updated)), status, true);
    return status;
  }

  @Override
  public AggregateQueryResp aggregateQuery(AggregateQueryReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "aggregateQuery")) {
      return new AggregateQueryResp(RpcUtils.ACCESS_DENY);
    }
    RequestContext ctx = contextBuilder.build(req);
    executor.execute(ctx);
    return ctx.getResult().getAggregateQueryResp();
  }

  @Override
  public DownsampleQueryResp downsampleQuery(DownsampleQueryReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "downsampleQuery")) {
      return new DownsampleQueryResp(RpcUtils.ACCESS_DENY);
    }
    RequestContext ctx;
    try {
      ctx = contextBuilder.build(req);
    } catch (UncheckedExecutionException e) {
      return new DownsampleQueryResp(RpcUtils.ErrorStatus(e.getMessage()));
    }
    executor.execute(ctx);
    return ctx.getResult().getDownSampleQueryResp();
  }

  @Override
  public ShowColumnsResp showColumns(ShowColumnsReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "showColumns")) {
      return new ShowColumnsResp(RpcUtils.ACCESS_DENY);
    }
    RequestContext ctx = contextBuilder.build(req);
    executor.execute(ctx);
    return ctx.getResult().getShowColumnsResp();
  }

  @Override
  public GetReplicaNumResp getReplicaNum(GetReplicaNumReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "getReplicaNum")) {
      return new GetReplicaNumResp(RpcUtils.ACCESS_DENY);
    }
    GetReplicaNumResp resp = new GetReplicaNumResp(RpcUtils.SUCCESS);
    resp.setReplicaNum(config.getReplicaNum() + 1);
    return resp;
  }

  @Override
  public ExecuteSqlResp executeSql(ExecuteSqlReq req) {
    if (SecurityConfig.getInstance().isEnabled()
        && !sessionManager.isValidSession(req.getSessionId())) {
      return new ExecuteSqlResp(RpcUtils.ACCESS_DENY, SqlType.Unknown);
    }
    StatementExecutor executor = StatementExecutor.getInstance();
    RequestContext ctx = contextBuilder.build(req);
    if (req.isSetRemoteSession()) {
      ctx.setRemoteSession(req.isRemoteSession());
    }
    executor.execute(ctx);
    return ctx.getResult().getExecuteSqlResp();
  }

  private static boolean sqlSucceeded(Status status) {
    return status.code == RpcUtils.SUCCESS.code || status.code == RpcUtils.PARTIAL_SUCCESS.code;
  }

  @Override
  public LastQueryResp lastQuery(LastQueryReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "lastQuery")) {
      return new LastQueryResp(RpcUtils.ACCESS_DENY);
    }

    RequestContext ctx = contextBuilder.build(req);
    executor.execute(ctx);
    return ctx.getResult().getLastQueryResp();
  }

  @Override
  public Status updateUser(UpdateUserReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "updateUser")) {
      return RpcUtils.ACCESS_DENY;
    }
    if (userManager.updateUser(req.username, req.password, req.auths)) {
      return RpcUtils.SUCCESS;
    }
    return RpcUtils.FAILURE;
  }

  @Override
  public Status addUser(AddUserReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "addUser")) {
      return RpcUtils.ACCESS_DENY;
    }
    if (userManager.addUser(req.username, req.password, req.auths)) {
      return RpcUtils.SUCCESS;
    }
    return RpcUtils.FAILURE;
  }

  @Override
  public Status deleteUser(DeleteUserReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "deleteUser")) {
      return RpcUtils.ACCESS_DENY;
    }
    if (userManager.deleteUser(req.username)) {
      return RpcUtils.SUCCESS;
    }
    return RpcUtils.FAILURE;
  }

  @Override
  public GetUserResp getUser(GetUserReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "getUser")) {
      return new GetUserResp(RpcUtils.ACCESS_DENY);
    }
    GetUserResp resp = new GetUserResp(RpcUtils.SUCCESS);
    List<UserMeta> users;
    if (req.usernames == null) {
      users = userManager.getUsers();
    } else {
      users = userManager.getUsers(req.getUsernames());
    }
    List<String> usernames = users.stream().map(UserMeta::getUsername).collect(Collectors.toList());
    List<UserType> userTypes =
        users.stream().map(UserMeta::getUserType).collect(Collectors.toList());
    List<Set<AuthType>> auths = users.stream().map(UserMeta::getAuths).collect(Collectors.toList());
    resp.setUsernames(usernames);
    resp.setUserTypes(userTypes);
    resp.setAuths(auths);
    return resp;
  }

  @Override
  public GetClusterInfoResp getClusterInfo(GetClusterInfoReq req) {
    if (!cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
        req.getSessionId(), "getClusterInfo")) {
      return new GetClusterInfoResp(RpcUtils.ACCESS_DENY);
    }

    GetClusterInfoResp resp = new GetClusterInfoResp();

    // IginX 信息
    List<IginxInfo> iginxInfos = new ArrayList<>();
    // if starts in Docker, host_iginx_port will be given as env, representing host port to access
    // IGinX service
    String iginxPort = System.getenv("host_iginx_port");
    IginxMeta currentIginx = metaManager.getIginxMeta();
    Set<Long> connectableIginxIds =
        metaManager
            .getIginxConnectivity()
            .getOrDefault(currentIginx.getId(), Collections.emptySet());
    for (IginxMeta iginxMeta : metaManager.getIginxList()) {
      String connectable;
      if (iginxMeta.getId() == currentIginx.getId()) {
        connectable = "self";
      } else if (connectableIginxIds.contains(iginxMeta.getId())) {
        connectable = "true";
      } else {
        connectable = "false";
      }
      int thisIginxPort = iginxPort != null ? Integer.parseInt(iginxPort) : iginxMeta.getPort();
      iginxInfos.add(
          new IginxInfo(iginxMeta.getId(), iginxMeta.getIp(), thisIginxPort, connectable));
    }
    iginxInfos.sort(Comparator.comparingLong(IginxInfo::getId));
    resp.setIginxInfos(iginxInfos);

    // 数据库信息
    List<StorageEngineInfo> storageEngineInfos = new ArrayList<>();
    Set<Long> connectableStorages =
        metaManager
            .getStorageConnections()
            .getOrDefault(currentIginx.getId(), Collections.emptySet());
    for (StorageEngineMeta storageEngineMeta : metaManager.getStorageEngineList()) {
      String connectable;
      if (connectableStorages.contains(storageEngineMeta.getId())) {
        connectable = "true";
      } else {
        connectable = "false";
      }
      StorageEngineInfo info =
          new StorageEngineInfo(
              storageEngineMeta.getId(),
              storageEngineMeta.getIp().equals("host.docker.internal")
                  ? System.getenv("ip")
                  : storageEngineMeta.getIp(),
              storageEngineMeta.getPort(),
              storageEngineMeta.getStorageEngine(),
              connectable);
      info.setSchemaPrefix(
          storageEngineMeta.getSchemaPrefix() == null
              ? "null"
              : storageEngineMeta.getSchemaPrefix());
      info.setDataPrefix(
          storageEngineMeta.getDataPrefix() == null ? "null" : storageEngineMeta.getDataPrefix());
      storageEngineInfos.add(info);
    }
    storageEngineInfos.sort(Comparator.comparingLong(StorageEngineInfo::getId));
    resp.setStorageEngineInfos(storageEngineInfos);

    List<MetaStorageInfo> metaStorageInfos = null;
    LocalMetaStorageInfo localMetaStorageInfo = null;

    switch (config.getMetaStorage()) {
      case Constants.ETCD_META:
        metaStorageInfos = new ArrayList<>();
        String[] endPoints = config.getEtcdEndpoints().split(",");
        for (String endPoint : endPoints) {
          if (endPoint.startsWith("http://")) {
            endPoint = endPoint.substring(7);
          } else if (endPoint.startsWith("https://")) {
            endPoint = endPoint.substring(8);
          }
          String[] ipAndPort = endPoint.split(":", 2);
          MetaStorageInfo metaStorageInfo =
              new MetaStorageInfo(
                  ipAndPort[0].equals("host.docker.internal") ? System.getenv("ip") : ipAndPort[0],
                  Integer.parseInt(ipAndPort[1]),
                  Constants.ETCD_META);
          metaStorageInfos.add(metaStorageInfo);
        }
        break;
      case Constants.ZOOKEEPER_META:
        metaStorageInfos = new ArrayList<>();
        String[] zookeepers = config.getZookeeperConnectionString().split(",");
        for (String zookeeper : zookeepers) {
          String[] ipAndPort = zookeeper.split(":", 2);
          MetaStorageInfo metaStorageInfo =
              new MetaStorageInfo(
                  ipAndPort[0].equals("host.docker.internal") ? System.getenv("ip") : ipAndPort[0],
                  Integer.parseInt(ipAndPort[1]),
                  Constants.ZOOKEEPER_META);
          metaStorageInfos.add(metaStorageInfo);
        }
        break;
      default:
        LOGGER.error("unexpected meta storage: {}", config.getMetaStorage());
    }

    if (metaStorageInfos != null && !metaStorageInfos.isEmpty()) {
      resp.setMetaStorageInfos(metaStorageInfos);
    }
    resp.setLocalMetaStorageInfo(localMetaStorageInfo);
    resp.setStatus(RpcUtils.SUCCESS);
    return resp;
  }

  @Override
  public ExecuteStatementResp executeStatement(ExecuteStatementReq req) {
    boolean sessionBound = sessionManager.isValidSession(req.getSessionId());
    if (SecurityConfig.getInstance().isEnabled() && !sessionBound) {
      return new ExecuteStatementResp(RpcUtils.ACCESS_DENY, SqlType.Unknown);
    }
    // Validate before execution: executeStatement may also have write side effects.
    int fetchSize = Result.resolveFetchSize(req.isSetFetchSize(), req.getFetchSize());
    if (fetchSize <= 0) {
      return new ExecuteStatementResp(Result.invalidFetchSize(), SqlType.Unknown);
    }
    RequestContext ctx = contextBuilder.build(req);
    boolean closeStream = true;
    try {
      executor.execute(ctx);
      if (sessionBound && !sessionManager.isValidSession(req.getSessionId())) {
        return new ExecuteStatementResp(RpcUtils.ACCESS_DENY, SqlType.Unknown);
      }
      // Do not publish a cursor until its layout is accepted and the first page is ready.
      Result result = ctx.getResult();
      ExecuteStatementResp resp = result.getExecuteStatementResp(fetchSize);
      if (!resp.isSetQueryId()) {
        return resp;
      }
      if (!sqlSucceeded(resp.getStatus())) {
        // Layout rejection closes the stream and fails the Result. A read error fails only resp.
        closeStream = sqlSucceeded(result.getStatus());
        resp.unsetQueryId();
        return resp;
      }
      queryManager.registerQuery(ctx.getId(), ctx);
      closeStream = false;
      // Session close or revocation may have raced with first-page preparation.
      if (sessionBound && !sessionManager.isValidSession(req.getSessionId())) {
        queryManager.releaseQuery(ctx.getId());
        return new ExecuteStatementResp(RpcUtils.ACCESS_DENY, SqlType.Unknown);
      }
      return resp;
    } finally {
      if (closeStream && ctx.getResult() != null && ctx.getResult().getResultStream() != null) {
        try {
          ctx.getResult().getResultStream().close();
        } catch (PhysicalException e) {
          LOGGER.warn("Could not close query result", e);
        }
      }
    }
  }

  @Override
  public FetchResultsResp fetchResults(FetchResultsReq req) {
    if (SecurityConfig.getInstance().isEnabled()
        && (!sessionManager.isValidSession(req.getSessionId())
            || !queryManager.ownsQuery(req.getSessionId(), req.getQueryId()))) {
      return new FetchResultsResp(RpcUtils.ACCESS_DENY, false);
    }
    int fetchSize = Result.resolveFetchSize(req.isSetFetchSize(), req.getFetchSize());
    if (fetchSize <= 0) {
      // A malformed request must not advance or discard the caller's cursor.
      return new FetchResultsResp(Result.invalidFetchSize(), false);
    }
    RequestContext context = queryManager.getQuery(req.queryId);
    if (context == null) {
      return new FetchResultsResp(RpcUtils.SUCCESS, false);
    }
    FetchResultsResp resp = null;
    try {
      resp = context.getResult().fetch(fetchSize);
      return resp;
    } finally {
      if (resp == null || !sqlSucceeded(resp.getStatus())) {
        queryManager.releaseQuery(req.queryId);
      }
    }
  }

  @Override
  public LoadCSVResp loadCSV(LoadCSVReq req) {
    if (SecurityConfig.getInstance().isEnabled()
        && !sessionManager.isValidSession(req.getSessionId())) {
      return new LoadCSVResp().setStatus(RpcUtils.ACCESS_DENY);
    }
    StatementExecutor executor = StatementExecutor.getInstance();
    RequestContext ctx = contextBuilder.build(req);
    if (SecurityConfig.getInstance().isEnabled()
        && !UploadRegistry.getInstance().owns(req.getSessionId(), req.csvFileName)) {
      return new LoadCSVResp(RpcUtils.ACCESS_DENY);
    }
    ctx.setLoadCSVFileName(req.csvFileName);
    executor.execute(ctx);
    return ctx.getResult().getLoadCSVResp();
  }

  @Override
  public LoadUDFResp loadUDF(LoadUDFReq req) {
    if (SecurityConfig.getInstance().isEnabled()
        && !sessionManager.isValidSession(req.getSessionId())) {
      return new LoadUDFResp().setStatus(RpcUtils.ACCESS_DENY);
    }
    StatementExecutor executor = StatementExecutor.getInstance();
    RequestContext ctx = contextBuilder.build(req);
    ctx.setUDFModuleByteBuffer(req.udfFile);
    ctx.setRemoteSession(req.isRemote);
    executor.execute(ctx);
    return ctx.getResult().getLoadUDFResp();
  }

  @Override
  public Status closeStatement(CloseStatementReq req) {
    if (SecurityConfig.getInstance().isEnabled()
        && (!sessionManager.isValidSession(req.getSessionId())
            || !queryManager.ownsQuery(req.getSessionId(), req.getQueryId()))) {
      return RpcUtils.ACCESS_DENY;
    }
    queryManager.releaseQuery(req.queryId);
    return RpcUtils.SUCCESS;
  }

  @Override
  public CommitTransformJobResp commitTransformJob(CommitTransformJobReq req) {
    if (SecurityConfig.getInstance().isEnabled()
        && !cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
            req.getSessionId(), "commitTransformJob")) {
      return new CommitTransformJobResp(RpcUtils.ACCESS_DENY, 0);
    }
    TransformJobManager manager = TransformJobManager.getInstance();
    CommitTransformJobResp resp = new CommitTransformJobResp();
    try {
      long jobId = manager.commit(req);

      if (jobId < 0) {
        resp.setStatus(RpcUtils.FAILURE);
      } else {
        resp.setStatus(RpcUtils.SUCCESS);
        resp.setJobId(jobId);
      }
    } catch (SecurityException e) {
      resp.setStatus(RpcUtils.ACCESS_DENY);
    }
    return resp;
  }

  @Override
  public QueryTransformJobStatusResp queryTransformJobStatus(QueryTransformJobStatusReq req) {
    if (SecurityConfig.getInstance().isEnabled()
        && !cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
            req.getSessionId(), "queryTransformJobStatus")) {
      return new QueryTransformJobStatusResp(RpcUtils.ACCESS_DENY, JobState.JOB_UNKNOWN);
    }
    TransformJobManager manager = TransformJobManager.getInstance();
    JobState jobState = manager.queryJobState(req.getJobId());
    if (jobState != null) {
      return new QueryTransformJobStatusResp(RpcUtils.SUCCESS, jobState);
    } else {
      return new QueryTransformJobStatusResp(RpcUtils.FAILURE, JobState.JOB_UNKNOWN);
    }
  }

  @Override
  public ShowEligibleJobResp showEligibleJob(ShowEligibleJobReq req) {
    if (SecurityConfig.getInstance().isEnabled()
        && !cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
            req.getSessionId(), "showEligibleJob")) {
      return new ShowEligibleJobResp(RpcUtils.ACCESS_DENY, Collections.emptyMap());
    }
    TransformJobManager manager = TransformJobManager.getInstance();
    Map<JobState, List<Long>> jobStateMap = manager.showEligibleJob(req.getJobState());
    return new ShowEligibleJobResp(RpcUtils.SUCCESS, jobStateMap);
  }

  @Override
  public Status cancelTransformJob(CancelTransformJobReq req) {
    if (SecurityConfig.getInstance().isEnabled()
        && !cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
            req.getSessionId(), "cancelTransformJob")) {
      return RpcUtils.ACCESS_DENY;
    }
    TransformJobManager manager = TransformJobManager.getInstance();
    try {
      boolean success = manager.cancel(req.getJobId());
      return success ? RpcUtils.SUCCESS : RpcUtils.FAILURE;
    } catch (TransformException e) {
      return new Status(RpcUtils.FAILURE).setMessage(e.getMessage());
    }
  }

  @Override
  public Status registerTask(RegisterTaskReq req) {
    return registerTask(req, null);
  }

  /** Server-side statement dispatch; the context is never accepted from the wire. */
  public Status registerTask(RegisterTaskReq req, RequestContext context) {
    boolean internal =
        context != null && context.isInternal() && context.getSessionId() == req.getSessionId();
    if (SecurityConfig.getInstance().isEnabled()
        && !internal
        && !cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
            req.getSessionId(), "registerTask")) {
      return RpcUtils.ACCESS_DENY;
    }
    List<UDFClassPair> pairs = req.getUDFClassPairs();
    String filePath = req.getFilePath();
    String errorMsg;
    Status status;

    boolean singleType = req.getTypesSize() == 1;

    Predicate<String> ruleNameFilter = FilePermissionRuleNameFilters.transformerRulesWithDefault();

    FilePermissionManager.Checker sourceChecker =
        FilePermissionManager.getInstance()
            .getChecker(null, ruleNameFilter, FileAccessType.EXECUTE);

    Optional<Path> sourceCheckedPath = sourceChecker.normalize(filePath);

    if (!sourceCheckedPath.isPresent()) {
      errorMsg = String.format("Register file %s has no execute permission", filePath);
      LOGGER.error(errorMsg);
      return new Status(RpcUtils.FAILURE).setMessage(errorMsg);
    }

    File sourceFile = sourceCheckedPath.get().toFile();
    if (!sourceFile.exists()) {
      if (!req.isRemote) {
        errorMsg = String.format("Register file not exist in declared path, path=%s", filePath);
        LOGGER.error(errorMsg);
        return new Status(RpcUtils.FAILURE).setMessage(errorMsg);
      }
    } else if (!req.isRemote) {
      // python file
      if (sourceFile.isFile() && !sourceFile.getName().endsWith(".py")) {
        errorMsg = "Register file must be a python file.";
        LOGGER.error(errorMsg);
        return new Status(RpcUtils.FAILURE).setMessage(errorMsg);
      }

      // python module dir, class name must contains '.'
      if (sourceFile.isDirectory()) {
        String className;
        for (UDFClassPair p : pairs) {
          className = p.classPath;
          if (!className.contains(".")) {
            errorMsg =
                "Class name must refer to a class in module if you are registering a python module directory. e.g.'module_name.file_name.class_name'.\n"
                    + className
                    + " is an invalid class name.";
            LOGGER.error(errorMsg);
            return new Status(RpcUtils.FAILURE).setMessage(errorMsg);
          }
        }
      }
    } else if (req.getModuleFile() == null || req.getModuleFile().length == 0) {
      errorMsg = "Read remote python module failed with no data.";
      LOGGER.error(errorMsg);
      return new Status(RpcUtils.FAILURE).setMessage(errorMsg);
    }

    List<PyFunctionMeta> pyFunctionMetas = new ArrayList<>();
    for (UDFClassPair p : pairs) {
      PyFunctionMeta pyFunctionMeta = metaManager.getPyFunction(p.name.trim());
      if (pyFunctionMeta != null
          && pyFunctionMeta.containsIpPort(config.getIp(), config.getPort())) {
        errorMsg = String.format("Function %s already exist", pyFunctionMeta);
        LOGGER.error(errorMsg);
        return new Status(RpcUtils.FAILURE).setMessage(errorMsg);
      }
      pyFunctionMetas.add(pyFunctionMeta);
    }

    String fileName = sourceFile.getName();
    String destPath =
        String.join(File.separator, config.getDefaultUDFDir(), "python_scripts", fileName);

    FilePermissionManager.Checker destChecker =
        FilePermissionManager.getInstance().getChecker(null, ruleNameFilter, FileAccessType.WRITE);

    Optional<Path> destCheckedPath = destChecker.normalize(destPath);
    if (!destCheckedPath.isPresent()) {
      errorMsg = String.format("Register file %s has no write permission", destPath);
      LOGGER.error(errorMsg);
      return new Status(RpcUtils.FAILURE).setMessage(errorMsg);
    }

    File destFile = destCheckedPath.get().toFile();

    if (destFile.exists()) {
      errorMsg = String.format("Register file(s) already exist, name=%s", fileName);
      LOGGER.error(errorMsg);
      return new Status(RpcUtils.FAILURE).setMessage(errorMsg);
    }

    FunctionManager fm = FunctionManager.getInstance();
    try {
      if (req.isRemote) {
        status = loadRemoteUDFModule(req.moduleFile, destFile);
      } else {
        status = loadLocalUDFModule(sourceFile, destFile);
      }
      if (status.code != RpcUtils.SUCCESS.code) {
        return status;
      }
      if (sourceFile.isDirectory()) {
        // try to install module dependencies
        fm.installReqsByPip(sourceFile.getName());
      }
    } catch (IOException e) {
      errorMsg =
          String.format(
              "Fail to %s register file(s), path=%s", req.isRemote ? "load" : "copy", sourceFile);
      LOGGER.error(errorMsg);
      return new Status(RpcUtils.FAILURE).setMessage(errorMsg);
    } catch (Exception e) {
      errorMsg =
          String.format(
              "Fail to install dependencies for %s. Please check if the requirements.txt in module is written correctly.",
              sourceFile.getName());
      LOGGER.error(errorMsg, e);
      LOGGER.debug("deleting {} due to failure in installing dependencies.", destFile.getPath());
      try {
        FileUtils.deleteFolder(destFile);
      } catch (IOException ee) {
        LOGGER.error("fail to delete udf module {}.", destFile.getPath(), ee);
      }
      return new Status(RpcUtils.FAILURE).setMessage(errorMsg);
    }

    // safety check
    try {
      Set<String> banModules = fm.checkScript(destFile);
      if (!banModules.isEmpty()) {
        errorMsg =
            String.format(
                "Fail to register file(s) %s, dangerous module(s) %s should be avoided",
                sourceFile, banModules);
        LOGGER.error(errorMsg);
        safeDeleteUDF(destFile);
        return new Status(RpcUtils.FAILURE).setMessage(errorMsg);
      }
    } catch (Exception e) {
      errorMsg =
          String.format(
              "Fail to perform safety check for %s. Please check the server log.",
              sourceFile.getName());
      LOGGER.error(errorMsg, e);
      safeDeleteUDF(destFile);
      return new Status(RpcUtils.FAILURE).setMessage(errorMsg);
    }

    UDFType type;
    PyFunctionMeta pyFunctionMeta;
    for (int i = 0; i < pyFunctionMetas.size(); i++) {
      type = singleType ? req.getTypes().get(0) : req.getTypes().get(i);
      pyFunctionMeta = pyFunctionMetas.get(i);
      if (pyFunctionMeta != null) {
        pyFunctionMeta.addIpPort(config.getIp(), config.getPort());
        metaManager.updatePyFunction(pyFunctionMeta);
      } else {
        LOGGER.debug(
            "Registering {} task: {} as {} in {}; iginx: {}:{}",
            type,
            pairs.get(i).classPath,
            pairs.get(i).name,
            fileName,
            config.getIp(),
            config.getPort());
        metaManager.addPyFunction(
            new PyFunctionMeta(
                pairs.get(i).name,
                pairs.get(i).classPath,
                fileName,
                config.getIp(),
                config.getPort(),
                type));
      }
    }
    return RpcUtils.SUCCESS;
  }

  private void safeDeleteUDF(File file) {
    try {
      FileUtils.deleteFileOrDir(file);
    } catch (IOException ee) {
      LOGGER.error("fail to delete udf scripts {}.", file.getPath(), ee);
    }
  }

  private Status loadLocalUDFModule(File sourceFile, File destFile) throws IOException {
    FileUtils.copyFileOrDir(sourceFile, destFile);
    return RpcUtils.SUCCESS;
  }

  private Status loadRemoteUDFModule(ByteBuffer moduleBuffer, File destFile) throws IOException {
    CompressionUtils.unzipFromByteBuffer(moduleBuffer, destFile.getParentFile());
    return RpcUtils.SUCCESS;
  }

  @Override
  public Status dropTask(DropTaskReq req) {
    return dropTask(req, null);
  }

  /** Server-side statement dispatch; the context is never accepted from the wire. */
  public Status dropTask(DropTaskReq req, RequestContext context) {
    boolean internal =
        context != null && context.isInternal() && context.getSessionId() == req.getSessionId();
    if (SecurityConfig.getInstance().isEnabled()
        && !internal
        && !cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
            req.getSessionId(), "dropTask")) {
      return RpcUtils.ACCESS_DENY;
    }
    String name = req.getName().trim();
    PyFunctionMeta pyFunctionMeta = metaManager.getPyFunction(name);
    String errorMsg = "";
    if (pyFunctionMeta == null) {
      errorMsg = "Function does not exist";
      LOGGER.error(errorMsg);
      return new Status(RpcUtils.FAILURE).setMessage(errorMsg);
    }

    TransformJobManager manager = TransformJobManager.getInstance();
    if (manager.isRegisterTaskRunning(name)) {
      errorMsg = String.format("Function %s is running.", name);
      LOGGER.error(errorMsg);
      return new Status(RpcUtils.FAILURE).setMessage(errorMsg);
    }

    if (!pyFunctionMeta.containsIpPort(config.getIp(), config.getPort())) {
      errorMsg = String.format("Function exists in node: %s", config.getIp());
      LOGGER.error(errorMsg);
      return new Status(RpcUtils.FAILURE).setMessage(errorMsg);
    }

    String filePath =
        config.getDefaultUDFDir()
            + File.separator
            + "python_scripts"
            + File.separator
            + pyFunctionMeta.getFileName();

    Predicate<String> ruleNameFilter = FilePermissionRuleNameFilters.transformerRulesWithDefault();
    FilePermissionManager.Checker destChecker =
        FilePermissionManager.getInstance().getChecker(null, ruleNameFilter, FileAccessType.WRITE);
    Optional<Path> normalizedFile = destChecker.normalize(filePath);

    if (!normalizedFile.isPresent()) {
      errorMsg =
          String.format(
              "User has no write permission in target directory, task %s cannot be dropped.", name);
      LOGGER.error(errorMsg);
      return new Status(RpcUtils.FAILURE).setMessage(errorMsg);
    }

    File file = normalizedFile.get().toFile();

    if (!file.exists()) {
      metaManager.dropPyFunction(name);
      errorMsg = String.format("Register file not exist, path=%s", filePath);
      LOGGER.error(errorMsg);
      return new Status(RpcUtils.FAILURE).setMessage(errorMsg);
    }

    try {
      // if module/file only used by this task, delete its file(s)
      if (metaManager.getPyFunctionsByModule(pyFunctionMeta.getFileName()).size() == 1) {
        FileUtils.deleteFileOrDir(file);
      }
      metaManager.dropPyFunction(name);
      FunctionManager.getInstance().removeFunction(name);
      LOGGER.info("Register file has been dropped, path={}", filePath);
      return RpcUtils.SUCCESS;
    } catch (IOException e) {
      LOGGER.error("Fail to delete register file, path={}", filePath);
      return RpcUtils.FAILURE;
    }
  }

  @Override
  public GetRegisterTaskInfoResp getRegisterTaskInfo(GetRegisterTaskInfoReq req) {
    if (SecurityConfig.getInstance().isEnabled()
        && !cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
            req.getSessionId(), "getRegisterTaskInfo")) {
      return new GetRegisterTaskInfoResp().setStatus(RpcUtils.ACCESS_DENY);
    }
    List<PyFunctionMeta> taskMetaList = metaManager.getPyFunctions();
    List<RegisterTaskInfo> taskInfoList = new ArrayList<>();
    List<IpPortPair> ipPortPairs;
    for (PyFunctionMeta taskMeta : taskMetaList) {
      ipPortPairs =
          taskMeta.getIpPortSet().stream()
              .map(p -> new IpPortPair(p.getK(), p.getV()))
              .collect(Collectors.toList());
      RegisterTaskInfo taskInfo =
          new RegisterTaskInfo(
              taskMeta.getName(),
              taskMeta.getClassName(),
              taskMeta.getFileName(),
              ipPortPairs,
              taskMeta.getType());
      taskInfoList.add(taskInfo);
    }
    GetRegisterTaskInfoResp resp = new GetRegisterTaskInfoResp(RpcUtils.SUCCESS);
    resp.setRegisterTaskInfoList(taskInfoList);
    return resp;
  }

  @Override
  public CurveMatchResp curveMatch(CurveMatchReq req) throws TException {
    if (SecurityConfig.getInstance().isEnabled()
        && !cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
            req.getSessionId(), "curveMatch")) {
      return new CurveMatchResp().setStatus(RpcUtils.ACCESS_DENY);
    }
    QueryDataReq queryDataReq =
        new QueryDataReq(req.getSessionId(), req.getPaths(), req.getStartKey(), req.getEndKey());
    RequestContext ctx = contextBuilder.build(queryDataReq);
    executor.execute(ctx);
    QueryDataResp queryDataResp = ctx.getResult().getQueryDataResp();
    if (queryDataResp.getStatus().getCode() != RpcUtils.SUCCESS.getCode()) {
      return new CurveMatchResp(queryDataResp.getStatus());
    }

    for (DataType type : queryDataResp.getDataTypeList()) {
      if (type.equals(DataType.BINARY) || type.equals(DataType.BOOLEAN)) {
        LOGGER.error("Unsupported data type: {}", type);
        return new CurveMatchResp(RpcUtils.FAILURE);
      }
    }

    List<Double> queryList =
        CurveMatchUtils.norm(
            CurveMatchUtils.calcShapePattern(req.getCurveQuery(), true, true, true, 0.1, 0.05));
    int maxWarpingWindow = (int) Math.ceil(queryList.size() / 4.0);
    List<Double> upper = CurveMatchUtils.getWindow(queryList, maxWarpingWindow, true);
    List<Double> lower = CurveMatchUtils.getWindow(queryList, maxWarpingWindow, false);

    List<String> paths = queryDataResp.getPaths();
    long[] queryTimestamps = getLongArrayFromByteBuffer(queryDataResp.getQueryDataSet().keys);
    List<List<Object>> values =
        ByteUtils.getValuesFromBufferAndBitmaps(
            queryDataResp.getDataTypeList(),
            queryDataResp.getQueryDataSet().getValuesList(),
            queryDataResp.getQueryDataSet().getBitmapList());

    double globalBestResult = Double.MAX_VALUE;
    long globalMatchedKey = 0L;
    String globalMatchedPath = "";

    for (int i = 0; i < paths.size(); i++) {
      List<Long> timestamps = new ArrayList<>();
      List<Double> value = new ArrayList<>();
      List<Integer> timestampsIndex = new ArrayList<>();
      int cnt = 0;
      for (int j = 0; j < queryTimestamps.length; j++) {
        if (values.get(j).get(i) != null) {
          timestamps.add(queryTimestamps[j]);
          value.add(ValueUtils.transformToDouble(values.get(j).get(i)));
          timestampsIndex.add(cnt);
          cnt++;
        }
      }
      List<Double> bestResultList = new CopyOnWriteArrayList<>();
      List<Long> matchedTimestampList = new CopyOnWriteArrayList<>();
      Collections.synchronizedList(timestampsIndex).stream()
          .parallel()
          .forEach(
              item -> {
                List<Double> fetchedValueList =
                    CurveMatchUtils.fetch(
                        timestamps, value, item, req.getCurveUnit(), req.getCurveQuerySize());
                if (fetchedValueList.size() == req.getCurveQuerySize()) {
                  List<Double> valueList =
                      CurveMatchUtils.calcShapePattern(
                          fetchedValueList, true, true, true, 0.1, 0.05);
                  double result =
                      CurveMatchUtils.calcDTW(
                          queryList, valueList, maxWarpingWindow, Double.MAX_VALUE, upper, lower);
                  bestResultList.add(result);
                  matchedTimestampList.add(timestamps.get(item));
                }
              });
      for (int j = 0; j < bestResultList.size(); j++) {
        if (bestResultList.get(j) < globalBestResult) {
          globalBestResult = bestResultList.get(j);
          globalMatchedKey = matchedTimestampList.get(j);
          globalMatchedPath = paths.get(i);
        }
      }
    }

    CurveMatchResp resp = new CurveMatchResp(RpcUtils.SUCCESS);
    resp.setMatchedKey(globalMatchedKey);
    resp.setMatchedPath(globalMatchedPath);
    return resp;
  }

  @Override
  public DebugInfoResp debugInfo(DebugInfoReq req) {
    if (SecurityConfig.getInstance().isEnabled()) return new DebugInfoResp(RpcUtils.ACCESS_DENY);
    byte[] payload = null;
    boolean parseFailure = false;
    switch (req.payloadType) {
      case GET_META:
        GetMetaReq getMetaReq;
        try {
          getMetaReq = JsonUtils.fromJson(req.getPayload(), GetMetaReq.class);
        } catch (RuntimeException e) {
          LOGGER.error("parse request failure: ", e);
          parseFailure = true;
          break;
        }
        payload = JsonUtils.toJson(getMeta(getMetaReq));
        break;
      default:
        Status status = new Status(RpcUtils.FAILURE.code);
        status.message = "unknown debug info type";
        return new DebugInfoResp(status);
    }
    if (parseFailure) {
      Status status = new Status(RpcUtils.FAILURE.code);
      status.message = "unknown payload for type " + req.payloadType;
      return new DebugInfoResp(status);
    }
    DebugInfoResp resp = new DebugInfoResp(RpcUtils.SUCCESS);
    resp.setPayload(payload);
    return resp;
  }

  public GetMetaResp getMeta(GetMetaReq req) {
    List<Storage> storages =
        metaManager.getStorageEngineList().stream()
            .map(e -> new Storage(e.getId(), e.getIp(), e.getPort(), e.getStorageEngine()))
            .collect(Collectors.toList());
    List<StorageUnit> units =
        metaManager.getStorageUnits().stream()
            .map(u -> new StorageUnit(u.getId(), u.getMasterId(), u.getStorageEngineId()))
            .collect(Collectors.toList());
    List<Fragment> fragments =
        metaManager.getFragments().stream()
            .map(
                f ->
                    new Fragment(
                        f.getMasterStorageUnitId(),
                        f.getKeyInterval().getStartKey(),
                        f.getKeyInterval().getEndKey(),
                        f.getColumnsInterval().getStartColumn(),
                        f.getColumnsInterval().getEndColumn()))
            .collect(Collectors.toList());
    return new GetMetaResp(fragments, storages, units);
  }

  @Override
  public ShowSessionIDResp showSessionID(ShowSessionIDReq req) {
    if (SecurityConfig.getInstance().isEnabled()
        && !cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
            req.getSessionId(), "showSessionID")) {
      return new ShowSessionIDResp(RpcUtils.ACCESS_DENY, Collections.emptyList());
    }
    List<Long> sessionIDs = new ArrayList<>(SessionManager.getInstance().getSessionIds());
    return new ShowSessionIDResp(RpcUtils.SUCCESS, sessionIDs);
  }

  @Override
  public ShowRulesResp showRules(ShowRulesReq req) {
    if (SecurityConfig.getInstance().isEnabled()
        && !cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
            req.getSessionId(), "showRules")) {
      return new ShowRulesResp(RpcUtils.ACCESS_DENY, Collections.emptyMap());
    }
    try {
      IRuleCollection ruleCollection = getRuleCollection();
      return new ShowRulesResp(RpcUtils.SUCCESS, ruleCollection.getRulesInfo());
    } catch (Exception e) {
      LOGGER.error("show rules failed: ", e);
      return new ShowRulesResp(RpcUtils.FAILURE, null);
    }
  }

  @Override
  public Status setRules(SetRulesReq req) {
    if (SecurityConfig.getInstance().isEnabled()
        && !cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
            req.getSessionId(), "setRules")) {
      return RpcUtils.ACCESS_DENY;
    }
    Map<String, Boolean> rulesChange = req.getRulesChange();
    try {
      getRuleCollection().setRules(rulesChange);
      return RpcUtils.SUCCESS;
    } catch (Exception e) {
      LOGGER.error("set rules failed: ", e);
      return RpcUtils.FAILURE;
    }
  }

  private IRuleCollection getRuleCollection()
      throws ClassNotFoundException, NoSuchFieldException, IllegalAccessException {
    // 获取接口的类加载器
    ClassLoader classLoader = IRuleCollection.class.getClassLoader();
    // 加载枚举类
    Class<?> ruleCollectionClass =
        classLoader.loadClass("cn.edu.tsinghua.iginx.logical.optimizer.rules.RuleCollection");
    // get INSTANCE static field
    Object enumInstance = ruleCollectionClass.getField("INSTANCE").get(null);

    // 强制转换为接口类型
    return (IRuleCollection) enumInstance;
  }

  @Override
  public Status uploadFileChunk(UploadFileReq req) {
    if (SecurityConfig.getInstance().isEnabled()
        && !cn.edu.tsinghua.iginx.auth.StatementPermissions.permitsRpc(
            req.getSessionId(), "uploadFileChunk")) {
      return RpcUtils.ACCESS_DENY;
    }
    FileChunk chunk = req.getFileChunk();
    if (SecurityConfig.getInstance().isEnabled()) {
      return UploadRegistry.getInstance().write(req.getSessionId(), chunk);
    }

    String filename = chunk.fileName;
    if (filename.contains("..") || filename.contains("/") || filename.contains("\\")) {
      Status status = RpcUtils.FAILURE;
      status.setMessage("Invalid filename");
      return status;
    }

    String filepath = String.join(File.separator, System.getProperty("java.io.tmpdir"), filename);
    try {
      File file = new File(filepath);
      try (RandomAccessFile raf = new RandomAccessFile(file, "rw")) {
        raf.seek(chunk.offset);
        raf.write(chunk.data.array());
        LOGGER.debug(
            "write {} bytes to file {} at offset {}",
            chunk.data.array().length,
            file,
            chunk.offset);
      }
      return RpcUtils.SUCCESS;
    } catch (IOException e) {
      Status status = RpcUtils.FAILURE;
      status.setMessage("File chunk upload failed. Caused by: " + e.getMessage());
      return status;
    }
  }
}
