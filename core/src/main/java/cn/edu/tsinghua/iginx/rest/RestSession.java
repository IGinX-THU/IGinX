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
package cn.edu.tsinghua.iginx.rest;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.CLEAR_DUMMY_DATA_CAUTION;
import static cn.edu.tsinghua.iginx.exception.StatusCode.STATEMENT_EXECUTION_ERROR;
import static cn.edu.tsinghua.iginx.utils.ByteUtils.getByteArrayFromLongArray;

import cn.edu.tsinghua.iginx.IginxWorker;
import cn.edu.tsinghua.iginx.conf.Config;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.conf.Constants;
import cn.edu.tsinghua.iginx.exception.SessionException;
import cn.edu.tsinghua.iginx.session.SessionAggregateQueryDataSet;
import cn.edu.tsinghua.iginx.session.SessionQueryDataSet;
import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.utils.*;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.thrift.TException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RestSession {
  private static final Logger LOGGER = LoggerFactory.getLogger(RestSession.class);
  private static final Config config = ConfigDescriptor.getInstance().getConfig();
  private static final int UPLOAD_CHUNK_SIZE = 1024 * 1024;
  private final ReadWriteLock lock;
  private IginxWorker client;
  private long sessionId;
  private boolean isClosed;
  private int redirectTimes;
  private final String username;
  private final String password;

  private final RestRequest request;

  public RestSession() {
    this(null);
  }

  public RestSession(RestRequest request) {
    if (cn.edu.tsinghua.iginx.security.SecurityConfig.getInstance().isEnabled()
        && request == null) {
      throw new SecurityException("Authenticated REST caller required");
    }
    this.request = request;
    this.isClosed = true;
    this.redirectTimes = 0;
    this.lock = new ReentrantReadWriteLock();
    this.username = request == null ? config.getUsername() : null;
    this.password = request == null ? config.getPassword() : null;
  }

  private OpenSessionResp tryOpenSession() {
    client = IginxWorker.getInstance();
    OpenSessionReq req = new OpenSessionReq();
    req.username = this.username;
    req.password = this.password;
    return client.openSession(req);
  }

  private void tryCloseSession() {
    CloseSessionReq req = new CloseSessionReq(sessionId);
    client.closeSession(req);
  }

  public synchronized void openSession() throws SessionException {
    if (!isClosed) {
      return;
    }

    if (request != null) {
      client = IginxWorker.getInstance();
      sessionId = request.sessionId();
      isClosed = false;
      return;
    }
    do {
      OpenSessionResp resp = tryOpenSession();

      if (StatusUtils.verifyNoRedirect(resp.status)) {
        sessionId = resp.getSessionId();
        break;
      }

      String[] targetAddress = resp.status.getMessage().split(":");
      if (targetAddress.length != 2) {
        throw new SessionException("unexpected redirect address " + resp.status.getMessage());
      }
      LOGGER.info("当前请求将被重定向到：{}", resp.status.getMessage());
      redirectTimes += 1;

    } while (redirectTimes <= Constants.MAX_REDIRECT_TIME);

    if (redirectTimes > Constants.MAX_REDIRECT_TIME) {
      throw new SessionException("重定向次数过多！");
    }
    redirectTimes = 0;

    isClosed = false;
  }

  public synchronized void closeSession() {
    if (isClosed) {
      return;
    }
    try {
      if (request == null) tryCloseSession();
    } finally {
      isClosed = true;
    }
  }

  public RestRequest getRequest() {
    return request;
  }

  private synchronized boolean checkRedirect(Status status) {
    if (request != null) {
      // Revocation can happen while the worker is executing. Never turn a failed
      // query response into an empty successful HTTP response.
      request.sessionId();
      if (status.getCode() == RpcUtils.ACCESS_DENY.getCode()) request.reject();
      try {
        StatusUtils.verifySuccess(status);
      } catch (SessionException error) {
        throw new IllegalStateException("REST operation failed", error);
      }
    }
    return false;
  }

  public void addStorageEngine(
      String ip, int port, StorageEngineType type, Map<String, String> extraParams)
      throws SessionException {
    StorageEngine storageEngine = new StorageEngine(ip, port, type, extraParams);
    AddStorageEnginesReq req =
        new AddStorageEnginesReq(sessionId, Collections.singletonList(storageEngine));

    Status status;
    do {
      lock.readLock().lock();
      try {
        status = client.addStorageEngines(req);
      } finally {
        lock.readLock().unlock();
      }
    } while (checkRedirect(status));
    StatusUtils.verifySuccess(status);
  }

  public void deleteColumn(String path, List<Map<String, List<String>>> tagList)
      throws SessionException {
    deleteColumns(Collections.singletonList(path), tagList);
  }

  public void deleteColumns(List<String> paths, List<Map<String, List<String>>> tagList)
      throws SessionException {
    DeleteColumnsReq req = new DeleteColumnsReq(sessionId, paths);
    if (!tagList.isEmpty()) {
      req.setTagsList(tagList);
      req.setFilterType(TagFilterType.Precise);
    }

    Status status;
    do {
      lock.readLock().lock();
      try {
        status = client.deleteColumns(req);
      } finally {
        lock.readLock().unlock();
      }
    } while (checkRedirect(status));
    if (status.code == STATEMENT_EXECUTION_ERROR.getStatusCode()) {
      if (status.message.contains(CLEAR_DUMMY_DATA_CAUTION)) {
        LOGGER.warn(status.message);
        return;
      }
    }
    StatusUtils.verifySuccess(status);
  }

  public void insertNonAlignedColumnRecords(
      List<String> paths,
      long[] timestamps,
      Object[] valuesList,
      List<DataType> dataTypeList,
      List<Map<String, String>> tagsList)
      throws SessionException {
    insertNonAlignedColumnRecords(
        paths,
        timestamps,
        valuesList,
        dataTypeList,
        tagsList,
        TimeUtils.DEFAULT_TIMESTAMP_PRECISION);
  }

  public void insertNonAlignedColumnRecords(
      List<String> paths,
      long[] timestamps,
      Object[] valuesList,
      List<DataType> dataTypeList,
      List<Map<String, String>> tagsList,
      TimePrecision timePrecision)
      throws SessionException {
    if (paths.isEmpty()
        || timestamps.length == 0
        || valuesList.length == 0
        || dataTypeList.isEmpty()) {
      LOGGER.error("Invalid insert request!");
      return;
    }
    if (paths.size() != valuesList.length || paths.size() != dataTypeList.size()) {
      LOGGER.error("The sizes of paths, valuesList and dataTypeList should be equal.");
      return;
    }
    if (tagsList != null && paths.size() != tagsList.size()) {
      LOGGER.error("The sizes of paths, valuesList, dataTypeList and tagsList should be equal.");
      return;
    }

    Integer[] index = new Integer[timestamps.length];
    for (int i = 0; i < timestamps.length; i++) {
      index[i] = i;
    }
    Arrays.sort(
        index, Comparator.comparingLong(Arrays.asList(ArrayUtils.toObject(timestamps))::get));
    Arrays.sort(timestamps);
    for (int i = 0; i < valuesList.length; i++) {
      Object[] values = new Object[index.length];
      for (int j = 0; j < index.length; j++) {
        values[j] = ((Object[]) valuesList[i])[index[j]];
      }
      valuesList[i] = values;
    }

    List<ByteBuffer> valueBufferList = new ArrayList<>();
    List<ByteBuffer> bitmapBufferList = new ArrayList<>();
    for (int i = 0; i < valuesList.length; i++) {
      Object[] values = (Object[]) valuesList[i];
      if (values.length != timestamps.length) {
        LOGGER.error("The sizes of timestamps and the element of valuesList should be equal.");
        return;
      }
      valueBufferList.add(ByteUtils.getColumnByteBuffer(values, dataTypeList.get(i)));
      Bitmap bitmap = new Bitmap(timestamps.length);
      for (int j = 0; j < timestamps.length; j++) {
        if (values[j] != null) {
          bitmap.mark(j);
        }
      }
      bitmapBufferList.add(ByteBuffer.wrap(bitmap.getBytes()));
    }

    InsertNonAlignedColumnRecordsReq req = new InsertNonAlignedColumnRecordsReq();
    req.setSessionId(sessionId);
    req.setPaths(paths);
    req.setKeys(getByteArrayFromLongArray(timestamps));
    req.setValuesList(valueBufferList);
    req.setBitmapList(bitmapBufferList);
    req.setDataTypeList(dataTypeList);
    req.setTagsList(tagsList);
    req.setTimePrecision(timePrecision);

    Status status;
    do {
      lock.readLock().lock();
      try {
        status = client.insertNonAlignedColumnRecords(req);
      } finally {
        lock.readLock().unlock();
      }
    } while (checkRedirect(status));
    StatusUtils.verifySuccess(status);
  }

  public void insertNonAlignedRowRecords(
      List<String> paths,
      long[] timestamps,
      Object[] valuesList,
      List<DataType> dataTypeList,
      List<Map<String, String>> tagsList,
      TimePrecision timePrecision)
      throws SessionException {
    if (paths.isEmpty()
        || timestamps.length == 0
        || valuesList.length == 0
        || dataTypeList.isEmpty()) {
      LOGGER.error("Invalid insert request!");
      return;
    }
    if (paths.size() != dataTypeList.size()) {
      LOGGER.error("The sizes of paths and dataTypeList should be equal.");
      return;
    }
    if (timestamps.length != valuesList.length) {
      LOGGER.error("The sizes of timestamps and valuesList should be equal.");
      return;
    }
    if (tagsList != null && paths.size() != tagsList.size()) {
      LOGGER.error("The sizes of paths, valuesList, dataTypeList and tagsList should be equal.");
      return;
    }

    Integer[] index = new Integer[timestamps.length];
    for (int i = 0; i < timestamps.length; i++) {
      index[i] = i;
    }
    Arrays.sort(
        index, Comparator.comparingLong(Arrays.asList(ArrayUtils.toObject(timestamps))::get));
    Arrays.sort(timestamps);
    Object[] sortedValuesList = new Object[valuesList.length];
    for (int i = 0; i < valuesList.length; i++) {
      sortedValuesList[i] = valuesList[index[i]];
    }

    index = new Integer[paths.size()];
    for (int i = 0; i < paths.size(); i++) {
      index[i] = i;
    }
    Arrays.sort(index, Comparator.comparing(paths::get));
    Collections.sort(paths);
    List<DataType> sortedDataTypeList = new ArrayList<>();
    List<Map<String, String>> sortedAttributesList = new ArrayList<>();
    for (int i = 0; i < sortedValuesList.length; i++) {
      Object[] values = new Object[index.length];
      for (int j = 0; j < index.length; j++) {
        values[j] = ((Object[]) sortedValuesList[i])[index[j]];
      }
      sortedValuesList[i] = values;
    }
    for (Integer i : index) {
      sortedDataTypeList.add(dataTypeList.get(i));
    }
    if (tagsList != null) {
      for (Integer i : index) {
        sortedAttributesList.add(tagsList.get(i));
      }
    }

    List<ByteBuffer> valueBufferList = new ArrayList<>();
    List<ByteBuffer> bitmapBufferList = new ArrayList<>();
    for (int i = 0; i < timestamps.length; i++) {
      Object[] values = (Object[]) sortedValuesList[i];
      if (values.length != paths.size()) {
        LOGGER.error("The sizes of paths and the element of valuesList should be equal.");
        return;
      }
      valueBufferList.add(ByteUtils.getRowByteBuffer(values, sortedDataTypeList));
      Bitmap bitmap = new Bitmap(values.length);
      for (int j = 0; j < values.length; j++) {
        if (values[j] != null) {
          bitmap.mark(j);
        }
      }
      bitmapBufferList.add(ByteBuffer.wrap(bitmap.getBytes()));
    }

    InsertNonAlignedRowRecordsReq req = new InsertNonAlignedRowRecordsReq();
    req.setSessionId(sessionId);
    req.setPaths(paths);
    req.setKeys(getByteArrayFromLongArray(timestamps));
    req.setValuesList(valueBufferList);
    req.setBitmapList(bitmapBufferList);
    req.setDataTypeList(sortedDataTypeList);
    req.setTagsList(sortedAttributesList);
    req.setTimePrecision(timePrecision);

    Status status;
    do {
      lock.readLock().lock();
      try {
        status = client.insertNonAlignedRowRecords(req);
      } finally {
        lock.readLock().unlock();
      }
    } while (checkRedirect(status));
    StatusUtils.verifySuccess(status);
  }

  public void deleteDataInColumn(
      String path, List<Map<String, List<String>>> tagList, long startKey, long endKey)
      throws SessionException {
    List<String> paths = new ArrayList<>();
    paths.add(path);
    deleteDataInColumns(paths, tagList, startKey, endKey);
  }

  public void deleteDataInColumns(
      List<String> paths, List<Map<String, List<String>>> tagList, long startKey, long endKey)
      throws SessionException {
    deleteDataInColumns(paths, tagList, startKey, endKey, TimeUtils.DEFAULT_TIMESTAMP_PRECISION);
  }

  public void deleteDataInColumns(
      List<String> paths,
      List<Map<String, List<String>>> tagList,
      long startKey,
      long endKey,
      TimePrecision timePrecision)
      throws SessionException {
    DeleteDataInColumnsReq req = new DeleteDataInColumnsReq(sessionId, paths, startKey, endKey);
    if (!tagList.isEmpty()) {
      req.setTagsList(tagList);
      req.setFilterType(TagFilterType.Or);
    }
    req.setTimePrecision(timePrecision);

    Status status;
    do {
      lock.readLock().lock();
      try {
        status = client.deleteDataInColumns(req);
      } finally {
        lock.readLock().unlock();
      }
    } while (checkRedirect(status));
    if (status.code == STATEMENT_EXECUTION_ERROR.getStatusCode()) {
      if (status.message.contains(CLEAR_DUMMY_DATA_CAUTION)) {
        LOGGER.warn(status.message);
        return;
      }
    }
    StatusUtils.verifySuccess(status);
  }

  public SessionQueryDataSet queryData(
      List<String> paths, long startKey, long endKey, List<Map<String, List<String>>> tagList) {
    return queryData(paths, startKey, endKey, tagList, TimeUtils.DEFAULT_TIMESTAMP_PRECISION);
  }

  public SessionQueryDataSet queryData(
      List<String> paths,
      long startKey,
      long endKey,
      List<Map<String, List<String>>> tagList,
      TimePrecision timePrecision) {
    if (paths.isEmpty() || startKey > endKey) {
      LOGGER.error("Invalid query request!");
      return null;
    }
    QueryDataReq req = new QueryDataReq(sessionId, paths, startKey, endKey);
    if (!tagList.isEmpty()) {
      req.setTagsList(tagList);
      req.setFilterType(TagFilterType.And);
    }
    req.setTimePrecision(timePrecision);

    QueryDataResp resp;

    do {
      lock.readLock().lock();
      try {
        resp = client.queryData(req);
      } finally {
        lock.readLock().unlock();
      }
    } while (checkRedirect(resp.status));

    return new SessionQueryDataSet(resp);
  }

  public SessionAggregateQueryDataSet aggregateQuery(
      List<String> paths,
      long startKey,
      long endKey,
      List<Map<String, List<String>>> tagList,
      AggregateType aggregateType,
      TimePrecision timePrecision) {
    AggregateQueryReq req =
        new AggregateQueryReq(sessionId, paths, startKey, endKey, aggregateType);
    req.setTagsList(tagList);
    req.setFilterType(TagFilterType.And);
    req.setTimePrecision(timePrecision);

    AggregateQueryResp resp;
    do {
      lock.readLock().lock();
      try {
        resp = client.aggregateQuery(req);
      } finally {
        lock.readLock().unlock();
      }
    } while (checkRedirect(resp.status));

    return new SessionAggregateQueryDataSet(resp, aggregateType);
  }

  public SessionQueryDataSet downsampleQuery(
      List<String> paths,
      List<Map<String, List<String>>> tagList,
      long startKey,
      long endKey,
      AggregateType aggregateType,
      long precision,
      TimePrecision timePrecision) {
    DownsampleQueryReq req =
        new DownsampleQueryReq(sessionId, paths, startKey, endKey, aggregateType, precision);
    req.setTagsList(tagList);
    req.setFilterType(TagFilterType.And);
    req.setTimePrecision(timePrecision);

    DownsampleQueryResp resp;

    do {
      lock.readLock().lock();
      try {
        resp = client.downsampleQuery(req);
      } finally {
        lock.readLock().unlock();
      }
    } while (checkRedirect(resp.status));

    return new SessionQueryDataSet(resp);
  }

  /** Runs one RPC for an authenticated caller and turns every failed status into an exception. */
  private <T> T call(Function<IginxWorker, T> rpc, Function<T, Status> statusOf)
      throws SessionException {
    if (request == null) throw new IllegalStateException("Authenticated REST caller required");
    request.sessionId();
    T response = rpc.apply(client);
    Status status = statusOf.apply(response);
    if (status.getCode() == RpcUtils.ACCESS_DENY.getCode()) request.reject();
    // The account may have been revoked while the worker was executing.
    request.sessionId();
    StatusUtils.verifySuccess(status);
    return response;
  }

  /** Same as above, for RPCs that report expected failures without any explanation. */
  private Status call(Function<IginxWorker, Status> rpc, String failure) throws SessionException {
    try {
      return call(rpc, Function.identity());
    } catch (SessionException e) {
      if (e.getErrorCode() != RpcUtils.FAILURE.getCode()
          || (e.getMessage() != null && !e.getMessage().equals(RpcUtils.FAILURE.getMessage())))
        throw e;
      throw new SessionException(RpcUtils.status(STATEMENT_EXECUTION_ERROR, failure));
    }
  }

  public ExecuteSqlResp executeSql(String statement) throws SessionException {
    ExecuteSqlReq req = new ExecuteSqlReq(sessionId, statement);
    return call(worker -> worker.executeSql(req), ExecuteSqlResp::getStatus);
  }

  public ExecuteStatementResp executeStatement(String statement, int fetchSize)
      throws SessionException {
    ExecuteStatementReq req = new ExecuteStatementReq(sessionId, statement);
    req.setFetchSize(fetchSize);
    return call(worker -> worker.executeStatement(req), ExecuteStatementResp::getStatus);
  }

  public FetchResultsResp fetchResults(long queryId, int fetchSize) throws SessionException {
    FetchResultsReq req = new FetchResultsReq(sessionId, queryId);
    req.setFetchSize(fetchSize);
    return call(worker -> worker.fetchResults(req), FetchResultsResp::getStatus);
  }

  /** Best effort: closing an already revoked session has released its queries as well. */
  public void closeStatement(long queryId) {
    client.closeStatement(new CloseStatementReq(sessionId, queryId));
  }

  public ShowColumnsResp listColumns() throws SessionException {
    ShowColumnsReq req = new ShowColumnsReq(sessionId);
    return call(worker -> worker.showColumns(req), ShowColumnsResp::getStatus);
  }

  public Status deleteColumns(
      List<String> paths, List<Map<String, List<String>>> tagsList, TagFilterType filterType)
      throws SessionException {
    DeleteColumnsReq req = new DeleteColumnsReq(sessionId, paths);
    if (tagsList != null && !tagsList.isEmpty()) {
      req.setTagsList(tagsList);
      if (filterType != null) req.setFilterType(filterType);
    }
    return call(worker -> worker.deleteColumns(req), Function.identity());
  }

  /**
   * Inserts typed records.
   *
   * @param byRow whether values is indexed by key first, instead of by path first
   * @param aligned whether every path has a value for every key
   */
  public Status insertRecords(
      boolean byRow,
      boolean aligned,
      List<String> paths,
      long[] keys,
      Object[][] values,
      List<DataType> dataTypeList,
      List<Map<String, String>> tagsList,
      TimePrecision timePrecision)
      throws SessionException {
    // The engine expects both paths and keys to be sorted.
    Integer[] pathOrder = order(paths.size(), Comparator.comparing(paths::get));
    Integer[] keyOrder = order(keys.length, Comparator.comparingLong(i -> keys[i]));

    List<String> sortedPaths = new ArrayList<>();
    List<DataType> sortedTypes = new ArrayList<>();
    List<Map<String, String>> sortedTags = new ArrayList<>();
    for (int i : pathOrder) {
      sortedPaths.add(paths.get(i));
      sortedTypes.add(dataTypeList.get(i));
      if (tagsList != null && !tagsList.isEmpty()) sortedTags.add(tagsList.get(i));
    }
    long[] sortedKeys = new long[keys.length];
    for (int i = 0; i < keys.length; i++) sortedKeys[i] = keys[keyOrder[i]];

    Integer[] outer = byRow ? keyOrder : pathOrder;
    Integer[] inner = byRow ? pathOrder : keyOrder;
    List<ByteBuffer> valueBuffers = new ArrayList<>();
    List<ByteBuffer> bitmapBuffers = new ArrayList<>();
    for (int i = 0; i < outer.length; i++) {
      Object[] line = new Object[inner.length];
      Bitmap bitmap = new Bitmap(inner.length);
      for (int j = 0; j < inner.length; j++) {
        line[j] = values[outer[i]][inner[j]];
        if (line[j] != null) bitmap.mark(j);
      }
      valueBuffers.add(
          byRow
              ? ByteUtils.getRowByteBuffer(line, sortedTypes)
              : ByteUtils.getColumnByteBuffer(line, sortedTypes.get(i)));
      bitmapBuffers.add(ByteBuffer.wrap(bitmap.getBytes()));
    }

    ByteBuffer keyBuffer = ByteBuffer.wrap(getByteArrayFromLongArray(sortedKeys));
    return call(
        worker -> {
          if (byRow && aligned)
            return worker.insertRowRecords(
                new InsertRowRecordsReq(
                        sessionId, sortedPaths, keyBuffer, valueBuffers, bitmapBuffers, sortedTypes)
                    .setTagsList(sortedTags)
                    .setTimePrecision(timePrecision));
          if (byRow)
            return worker.insertNonAlignedRowRecords(
                new InsertNonAlignedRowRecordsReq(
                        sessionId, sortedPaths, keyBuffer, valueBuffers, bitmapBuffers, sortedTypes)
                    .setTagsList(sortedTags)
                    .setTimePrecision(timePrecision));
          if (aligned)
            return worker.insertColumnRecords(
                new InsertColumnRecordsReq(
                        sessionId, sortedPaths, keyBuffer, valueBuffers, bitmapBuffers, sortedTypes)
                    .setTagsList(sortedTags)
                    .setTimePrecision(timePrecision));
          return worker.insertNonAlignedColumnRecords(
              new InsertNonAlignedColumnRecordsReq(
                      sessionId, sortedPaths, keyBuffer, valueBuffers, bitmapBuffers, sortedTypes)
                  .setTagsList(sortedTags)
                  .setTimePrecision(timePrecision));
        },
        Function.identity());
  }

  private static Integer[] order(int size, Comparator<Integer> comparator) {
    Integer[] order = new Integer[size];
    for (int i = 0; i < size; i++) order[i] = i;
    Arrays.sort(order, comparator);
    return order;
  }

  public LastQueryResp queryLast(
      List<String> paths,
      long startKey,
      List<Map<String, List<String>>> tagsList,
      TagFilterType filterType,
      TimePrecision timePrecision)
      throws SessionException {
    LastQueryReq req = new LastQueryReq(sessionId, paths, startKey);
    if (tagsList != null && !tagsList.isEmpty()) {
      req.setTagsList(tagsList);
      if (filterType != null) req.setFilterType(filterType);
    }
    req.setTimePrecision(timePrecision);
    return call(worker -> worker.lastQuery(req), LastQueryResp::getStatus);
  }

  public CurveMatchResp curveMatch(
      List<String> paths, long startKey, long endKey, List<Double> curveQuery, long curveUnit)
      throws SessionException {
    CurveMatchReq req =
        new CurveMatchReq(sessionId, paths, startKey, endKey, curveQuery, curveUnit);
    return call(
        worker -> {
          try {
            return worker.curveMatch(req);
          } catch (TException e) {
            throw new IllegalStateException(e);
          }
        },
        CurveMatchResp::getStatus);
  }

  public int getReplicaNum() throws SessionException {
    GetReplicaNumReq req = new GetReplicaNumReq(sessionId);
    return call(worker -> worker.getReplicaNum(req), GetReplicaNumResp::getStatus).getReplicaNum();
  }

  public GetClusterInfoResp getClusterInfo() throws SessionException {
    GetClusterInfoReq req = new GetClusterInfoReq(sessionId);
    return call(worker -> worker.getClusterInfo(req), GetClusterInfoResp::getStatus);
  }

  public Status addStorageEngines(List<StorageEngine> storageEngines) throws SessionException {
    AddStorageEnginesReq req = new AddStorageEnginesReq(sessionId, storageEngines);
    return call(worker -> worker.addStorageEngines(req), Function.identity());
  }

  public Status removeStorageEngines(
      List<RemovedStorageEngineInfo> storageEngines, boolean forAllIginx) throws SessionException {
    RemoveStorageEngineReq req = new RemoveStorageEngineReq(sessionId, storageEngines, forAllIginx);
    return call(worker -> worker.removeStorageEngine(req), Function.identity());
  }

  public Status addUser(String username, String password, Set<AuthType> auths)
      throws SessionException {
    AddUserReq req = new AddUserReq(sessionId, username, password, auths);
    return call(worker -> worker.addUser(req), "Cannot add user " + username);
  }

  public Status updateUser(String username, String password, Set<AuthType> auths)
      throws SessionException {
    UpdateUserReq req = new UpdateUserReq(sessionId, username);
    if (password != null) req.setPassword(password);
    if (auths != null) req.setAuths(auths);
    return call(
        worker -> worker.updateUser(req), "Cannot update user " + username + "; does it exist?");
  }

  public Status deleteUser(String username) throws SessionException {
    DeleteUserReq req = new DeleteUserReq(sessionId, username);
    return call(
        worker -> worker.deleteUser(req),
        "Cannot delete user " + username + ": it does not exist or is the administrator");
  }

  /**
   * Uploads a CSV file and loads it in one go. Uploads belong to a session and a REST session ends
   * with its request, so the two steps of the RPC protocol cannot be separate HTTP requests.
   */
  public LoadCSVResp loadCsv(String statement, InputStream csv)
      throws SessionException, IOException {
    String fileName = "rest-" + UUID.randomUUID() + ".csv";
    try {
      byte[] buffer = new byte[UPLOAD_CHUNK_SIZE];
      long offset = 0;
      int length;
      while ((length = csv.read(buffer)) != -1) {
        if (length == 0) continue;
        FileChunk chunk =
            new FileChunk(fileName, offset, ByteBuffer.wrap(Arrays.copyOf(buffer, length)), length);
        call(
            worker -> worker.uploadFileChunk(new UploadFileReq(sessionId, chunk)),
            Function.identity());
        offset += length;
      }
      if (offset == 0) throw new IllegalArgumentException("The CSV body must not be empty");
      LoadCSVReq req = new LoadCSVReq(sessionId, statement, fileName);
      return call(worker -> worker.loadCSV(req), LoadCSVResp::getStatus);
    } finally {
      // In security mode the upload registry removes the file together with the session.
      if (!cn.edu.tsinghua.iginx.security.SecurityConfig.getInstance().isEnabled())
        Files.deleteIfExists(Paths.get(System.getProperty("java.io.tmpdir"), fileName));
    }
  }

  public LoadUDFResp loadUdf(String statement, byte[] zippedModule) throws SessionException {
    LoadUDFReq req = new LoadUDFReq(sessionId, statement, true);
    req.setUdfFile(zippedModule);
    return call(worker -> worker.loadUDF(req), LoadUDFResp::getStatus);
  }

  public long commitTransformJob(JobFromYAML job) throws SessionException {
    CommitTransformJobReq req = job.toCommitTransformJobReq(sessionId);
    CommitTransformJobResp[] resp = new CommitTransformJobResp[1];
    call(
        worker -> (resp[0] = worker.commitTransformJob(req)).getStatus(),
        "The transform job is illegal");
    return resp[0].getJobId();
  }

  public JobState queryTransformJobStatus(long jobId) throws SessionException {
    QueryTransformJobStatusReq req = new QueryTransformJobStatusReq(sessionId, jobId);
    return call(
            worker -> worker.queryTransformJobStatus(req), QueryTransformJobStatusResp::getStatus)
        .getJobState();
  }

  public Map<JobState, List<Long>> showEligibleJob(JobState jobState) throws SessionException {
    ShowEligibleJobReq req = new ShowEligibleJobReq(sessionId);
    req.setJobState(jobState);
    return call(worker -> worker.showEligibleJob(req), ShowEligibleJobResp::getStatus)
        .getJobStateMap();
  }

  public Status cancelTransformJob(long jobId) throws SessionException {
    CancelTransformJobReq req = new CancelTransformJobReq(sessionId, jobId);
    return call(worker -> worker.cancelTransformJob(req), "Cannot cancel transform job " + jobId);
  }

  public SessionQueryDataSet showColumns() {
    ShowColumnsReq req = new ShowColumnsReq(sessionId);

    ShowColumnsResp resp;

    do {
      lock.readLock().lock();
      try {
        resp = client.showColumns(req);
      } finally {
        lock.readLock().unlock();
      }
    } while (checkRedirect(resp.status));

    return new SessionQueryDataSet(resp); // 这个初始化方法没有定义LHZ
  }
}
