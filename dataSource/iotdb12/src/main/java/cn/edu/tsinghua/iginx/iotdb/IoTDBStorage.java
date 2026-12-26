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
package cn.edu.tsinghua.iginx.iotdb;

import static cn.edu.tsinghua.iginx.iotdb.tools.DataTypeTransformer.toIoTDB;
import static cn.edu.tsinghua.iginx.thrift.DataType.BINARY;

import cn.edu.tsinghua.iginx.engine.logical.utils.LogicalFilterUtils;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.exception.StorageInitializationException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream.EmptyRowStream;
import cn.edu.tsinghua.iginx.engine.physical.storage.IStorage;
import cn.edu.tsinghua.iginx.engine.physical.storage.domain.Column;
import cn.edu.tsinghua.iginx.engine.physical.storage.domain.DataArea;
import cn.edu.tsinghua.iginx.engine.physical.task.TaskExecuteResult;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.read.ClearEmptyRowStreamWrapper;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.write.BitmapView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.ColumnDataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RowDataView;
import cn.edu.tsinghua.iginx.engine.shared.operator.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.iotdb.exception.IoTDBException;
import cn.edu.tsinghua.iginx.iotdb.exception.IoTDBTaskExecuteFailureException;
import cn.edu.tsinghua.iginx.iotdb.query.entity.IoTDBQueryRowStream;
import cn.edu.tsinghua.iginx.iotdb.tools.DataViewWrapper;
import cn.edu.tsinghua.iginx.iotdb.tools.FilterTransformer;
import cn.edu.tsinghua.iginx.iotdb.tools.TagKVUtils;
import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import io.reactivex.rxjava3.core.Flowable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.session.Session;
import org.apache.iotdb.session.pool.SessionDataSetWrapper;
import org.apache.iotdb.session.pool.SessionPool;
import org.apache.iotdb.tsfile.read.common.RowRecord;
import org.apache.iotdb.tsfile.utils.Binary;
import org.apache.iotdb.tsfile.write.record.Tablet;
import org.apache.iotdb.tsfile.write.schema.MeasurementSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class IoTDBStorage implements IStorage {

  private static final int BATCH_SIZE = 10000;

  private static final String USERNAME = "username";

  private static final String PASSWORD = "password";

  private static final String SESSION_POOL_SIZE = "sessionPoolSize";

  private static final String DEFAULT_USERNAME = "root";

  private static final String DEFAULT_PASSWORD = "root";

  private static final String DEFAULT_SESSION_POOL_SIZE = "100";

  private static final String PREFIX = "root.";

  private static final String QUERY_DATA = "SELECT %s FROM " + PREFIX + "%s";

  private static final String QUERY_HISTORY_DATA = "SELECT %s FROM root";

  private static final String QUERY_WHERE = " WHERE %s";

  private static final String DELETE_STORAGE_GROUP_CLAUSE = "DELETE STORAGE GROUP " + PREFIX + "%s";

  private static final String DELETE_TIMESERIES_CLAUSE = "DELETE TIMESERIES %s";

  private static final String SHOW_TIMESERIES_DUMMY = "SHOW TIMESERIES root.%s";

  private static final String SHOW_TIMESERIES = "SHOW TIMESERIES root.*.%s";

  private static final String SHOW_TIMESERIES_ALL = "SHOW TIMESERIES";

  private static final String DOES_NOT_EXISTED = "does not exist";

  private static final String HAS_NOT_EXECUTED_QUERY = "Has not executed query";

  private final SessionPool sessionPool;

  private final StorageEngineMeta meta;

  private static final Logger LOGGER = LoggerFactory.getLogger(IoTDBStorage.class);

  private static final Pattern ILLEGAL_CHARS = Pattern.compile("[\\\\\"',]");

  public static boolean containsIllegalChar(String path) {
    if (path == null) return false;
    Matcher matcher = ILLEGAL_CHARS.matcher(path);
    return matcher.find();
  }

  public IoTDBStorage(StorageEngineMeta meta) throws StorageInitializationException {
    this.meta = meta;
    if (!meta.getStorageEngine().equals(StorageEngineType.iotdb12)) {
      throw new StorageInitializationException("unexpected database: " + meta.getStorageEngine());
    }
    if (!testConnection(this.meta)) {
      throw new StorageInitializationException("cannot connect to " + meta);
    }
    sessionPool = createSessionPool();
  }

  @Override
  public boolean testConnection(StorageEngineMeta meta) {
    Map<String, String> extraParams = meta.getExtraParams();
    String username = extraParams.getOrDefault(USERNAME, DEFAULT_USERNAME);
    String password = extraParams.getOrDefault(PASSWORD, DEFAULT_PASSWORD);

    Session session = new Session(meta.getIp(), meta.getPort(), username, password);
    try {
      session.open(false);
      session.close();
    } catch (IoTDBConnectionException e) {
      LOGGER.error("test connection error: ", e);
      return false;
    }
    return true;
  }

  private SessionPool createSessionPool() {
    Map<String, String> extraParams = meta.getExtraParams();
    String username = extraParams.getOrDefault(USERNAME, DEFAULT_USERNAME);
    String password = extraParams.getOrDefault(PASSWORD, DEFAULT_PASSWORD);
    int sessionPoolSize =
        Integer.parseInt(extraParams.getOrDefault(SESSION_POOL_SIZE, DEFAULT_SESSION_POOL_SIZE));
    return new SessionPool(meta.getIp(), meta.getPort(), username, password, sessionPoolSize);
  }

  @Override
  public Pair<ColumnsInterval, KeyInterval> getBoundaryOfStorage(String dataPrefix)
      throws PhysicalException {
    SessionDataSetWrapper dataSet;
    RowRecord record;

    // 获取序列范围
    List<String> paths = new ArrayList<>();
    ColumnsInterval columnsInterval;
    try {
      if (dataPrefix == null || dataPrefix.isEmpty()) {
        dataSet = sessionPool.executeQueryStatement(SHOW_TIMESERIES_ALL);
        while (dataSet.hasNext()) {
          record = dataSet.next();
          if (record == null || record.getFields().size() < 4) {
            continue;
          }
          String path = record.getFields().get(0).getStringValue();
          path = path.substring(5);
          path = TagKVUtils.splitFullName(path).k;
          paths.add(path);
        }
        dataSet.close();
        paths.sort(String::compareTo);
        if (paths.isEmpty()) {
          throw new IoTDBTaskExecuteFailureException("no data!");
        }
        columnsInterval =
            new ColumnsInterval(paths.get(0), StringUtils.nextString(paths.get(paths.size() - 1)));
      } else {
        columnsInterval = new ColumnsInterval(dataPrefix);
      }
    } catch (IoTDBConnectionException | StatementExecutionException e) {
      throw new IoTDBTaskExecuteFailureException("get time series failure: ", e);
    }

    // 获取 key 范围
    KeyInterval keyInterval = KeyInterval.getDefaultKeyInterval();

    return new Pair<>(columnsInterval, keyInterval);
  }

  @Override
  public void release() {
    sessionPool.close();
  }

  @Override
  public Flowable<Column> getColumns(Set<String> patterns, TagFilter tagFilter)
      throws PhysicalException {
    List<Column> columns = new ArrayList<>();
    getColumns2StorageUnit(columns, null, patterns, tagFilter);
    return Flowable.fromIterable(columns);
  }

  private void getColumnsFromDataSet(
      List<Column> columns,
      Map<String, String> columns2StorageUnit,
      TagFilter tagFilter,
      SessionDataSetWrapper dataSet)
      throws PhysicalException {
    try {
      while (dataSet.hasNext()) {
        RowRecord record = dataSet.next();
        if (record == null || record.getFields().size() < 4) {
          continue;
        }
        String path = record.getFields().get(0).getStringValue();
        path = path.substring(5); // remove root.
        boolean isDummy = true;
        if (path.startsWith("unit")) {
          path = path.substring(path.indexOf('.') + 1);
          isDummy = false;
        }
        Pair<String, Map<String, String>> pair = TagKVUtils.splitFullName(path);
        String dataTypeName = record.getFields().get(3).getStringValue();

        String fragment = isDummy ? "" : record.getFields().get(2).getStringValue().substring(5);
        if (columns2StorageUnit != null) {
          columns2StorageUnit.put(pair.k, fragment);
        }
        // get columns by tag filter
        if (tagFilter != null && !TagKVUtils.match(pair.v, tagFilter)) {
          continue;
        }

        switch (dataTypeName) {
          case "BOOLEAN":
            columns.add(new Column(pair.k, DataType.BOOLEAN, pair.v, isDummy));
            break;
          case "FLOAT":
            columns.add(new Column(pair.k, DataType.FLOAT, pair.v, isDummy));
            break;
          case "TEXT":
            columns.add(new Column(pair.k, DataType.BINARY, pair.v, isDummy));
            break;
          case "DOUBLE":
            columns.add(new Column(pair.k, DataType.DOUBLE, pair.v, isDummy));
            break;
          case "INT32":
            columns.add(new Column(pair.k, DataType.INTEGER, pair.v, isDummy));
            break;
          case "INT64":
            columns.add(new Column(pair.k, DataType.LONG, pair.v, isDummy));
            break;
        }
      }
    } catch (IoTDBConnectionException | StatementExecutionException e) {
      throw new IoTDBTaskExecuteFailureException("get time series failure: ", e);
    }
  }

  private void getColumns2StorageUnit(
      List<Column> columns,
      Map<String, String> columns2StorageUnit,
      Set<String> patterns,
      TagFilter tagFilter)
      throws PhysicalException {
    try {
      Iterator<String> iterator = patterns.iterator();
      do {
        String pattern = iterator.hasNext() ? iterator.next() : null;
        SessionDataSetWrapper dataSet;
        LOGGER.debug("get time series: {}", pattern);
        if (pattern != null) {
          LOGGER.debug("do show timeseries: {}", pattern);
          dataSet = sessionPool.executeQueryStatement(String.format(SHOW_TIMESERIES, pattern));
          getColumnsFromDataSet(columns, columns2StorageUnit, tagFilter, dataSet);
          dataSet.close();

          dataSet =
              sessionPool.executeQueryStatement(String.format(SHOW_TIMESERIES_DUMMY, pattern));
          getColumnsFromDataSet(columns, columns2StorageUnit, tagFilter, dataSet);
          dataSet.close();
        } else {
          LOGGER.debug("do show all timeseries");
          dataSet = sessionPool.executeQueryStatement(SHOW_TIMESERIES_ALL);
          getColumnsFromDataSet(columns, columns2StorageUnit, tagFilter, dataSet);
          dataSet.close();
        }
      } while (iterator.hasNext());
    } catch (IoTDBConnectionException | StatementExecutionException e) {
      throw new IoTDBTaskExecuteFailureException("get time series failure: ", e);
    }
  }

  static final class ScanFilters {
    final Filter pushDown;
    final Filter rowFilter;

    ScanFilters(KeyInterval interval, Filter predicate) {
      List<Filter> terms = new ArrayList<>(3);
      terms.add(new KeyFilter(Op.GE, interval.getStartKey()));
      terms.add(new KeyFilter(Op.L, interval.getEndKey()));
      if (predicate != null) {
        terms.add(predicate.copy());
      }
      rowFilter = new AndFilter(terms);
      // IoTDB 0.12 pays for time predicates even when they cannot prune any valid key.
      // Keep both bounds on readback to reject reserved timestamps in historical data.
      pushDown = interval.equals(KeyInterval.getDefaultKeyInterval()) ? predicate : rowFilter;
    }
  }

  @Override
  public TaskExecuteResult executeProject(Project project, DataArea dataArea) {
    return executeProjectWithFilter(project, null, dataArea);
  }

  @Override
  public boolean isSupportProjectWithSelect() {
    return true;
  }

  @Override
  public TaskExecuteResult executeProjectWithSelect(
      Project project, Select select, DataArea dataArea) {
    return executeProjectWithFilter(project, select.getFilter(), dataArea);
  }

  private boolean isContainWildcard(List<String> paths) {
    for (String path : paths) {
      if (path.contains("*")) {
        return true;
      }
    }
    return false;
  }

  private TaskExecuteResult executeProjectWithFilter(
      Project project, Filter predicate, DataArea dataArea) {
    String storageUnit = dataArea.getStorageUnit();
    ScanFilters filters = new ScanFilters(dataArea.getKeyInterval(), predicate);
    try {
      StringBuilder builder = new StringBuilder();
      boolean containWildcard = isContainWildcard(project.getPatterns());
      List<String> paths = project.getPatterns();
      if (containWildcard) {
        paths = determinePathList(storageUnit, project.getPatterns());
      }
      for (String path : paths) {
        // TODO 暂时屏蔽含有\的pattern
        if (containsIllegalChar(path)) {
          return new TaskExecuteResult(new EmptyRowStream());
        }
        builder.append(path);
        builder.append(',');
      }
      String statement =
          String.format(QUERY_DATA, builder.deleteCharAt(builder.length() - 1), storageUnit);

      String filterStr = getFilterString(filters.pushDown, storageUnit);
      if (!filterStr.isEmpty()) {
        statement += String.format(QUERY_WHERE, filterStr);
      }

      LOGGER.info("[Query] execute query: {}", statement);
      RowStream rowStream =
          new ClearEmptyRowStreamWrapper(
              new IoTDBQueryRowStream(
                  sessionPool.executeQueryStatement(statement), true, project, filters.rowFilter));
      // Empty historical fragments must not hold a session until all JOIN inputs are open.
      // The wrapper caches the first visible row, so nonempty inputs remain streaming.
      boolean handedOff = false;
      try {
        if (!rowStream.hasNext()) {
          return new TaskExecuteResult(new EmptyRowStream(rowStream.getHeader()));
        }
        handedOff = true;
        return new TaskExecuteResult(rowStream);
      } finally {
        if (!handedOff) rowStream.close();
      }
    } catch (IoTDBConnectionException | StatementExecutionException | PhysicalException e) {
      return new TaskExecuteResult(
          new IoTDBTaskExecuteFailureException("execute project task in iotdb12 failure", e));
    }
  }

  @Override
  public TaskExecuteResult executeProjectDummy(Project project, DataArea dataArea) {
    return executeProjectDummyWithFilter(project, null, dataArea);
  }

  @Override
  public TaskExecuteResult executeProjectDummyWithSelect(
      Project project, Select select, DataArea dataArea) {
    return executeProjectDummyWithFilter(project, select.getFilter(), dataArea);
  }

  @Override
  public TaskExecuteResult executeProjectWithAggSelect(
      Project project, Select select, Operator agg, DataArea dataArea) {
    return null;
  }

  @Override
  public TaskExecuteResult executeProjectDummyWithAggSelect(
      Project project, Select select, Operator agg, DataArea dataArea) {
    return null;
  }

  @Override
  public TaskExecuteResult executeProjectWithAgg(Project project, Operator agg, DataArea dataArea) {
    return null;
  }

  @Override
  public TaskExecuteResult executeProjectDummyWithAgg(
      Project project, Operator agg, DataArea dataArea) {
    return null;
  }

  private TaskExecuteResult executeProjectDummyWithFilter(
      Project project, Filter predicate, DataArea dataArea) {
    ScanFilters filters = new ScanFilters(dataArea.getKeyInterval(), predicate);
    try {
      StringBuilder builder = new StringBuilder();
      boolean containWildcard = isContainWildcard(project.getPatterns());
      List<String> paths = project.getPatterns();
      if (containWildcard) {
        paths = determinePathList(null, project.getPatterns());
      }
      for (String path : paths) {
        // TODO 暂时屏蔽含有\的pattern
        if (containsIllegalChar(path)) {
          return new TaskExecuteResult(new EmptyRowStream());
        }
        if (path.startsWith("*") && path.indexOf("*.", 1) != 2) {
          path = "*." + path;
        }
        builder.append(path);
        builder.append(',');
      }
      String statement =
          String.format(QUERY_HISTORY_DATA, builder.deleteCharAt(builder.length() - 1));

      String filterStr = getFilterString(filters.pushDown, "");
      if (!filterStr.isEmpty()) {
        statement += String.format(QUERY_WHERE, filterStr);
      }

      LOGGER.info("[Query] execute query: {}", statement);
      RowStream rowStream =
          new ClearEmptyRowStreamWrapper(
              new IoTDBQueryRowStream(
                  sessionPool.executeQueryStatement(statement), false, project, filters.rowFilter));
      return new TaskExecuteResult(rowStream);
    } catch (IoTDBConnectionException | StatementExecutionException | PhysicalException e) {
      return new TaskExecuteResult(
          new IoTDBTaskExecuteFailureException("execute project task in iotdb12 failure", e));
    }
  }

  @Override
  public TaskExecuteResult executeInsert(Insert insert, DataArea dataArea) {
    DataView dataView = insert.getData();
    String storageUnit = dataArea.getStorageUnit();
    Exception e = null;
    switch (dataView.getRawDataType()) {
      case Row:
        e = insertRowRecords((RowDataView) dataView, storageUnit);
        break;
      case Column:
        e = insertColumnRecords((ColumnDataView) dataView, storageUnit);
        break;
      case NonAlignedRow:
        e = insertNonAlignedRowRecords((RowDataView) dataView, storageUnit);
        break;
      case NonAlignedColumn:
        e = insertNonAlignedColumnRecords((ColumnDataView) dataView, storageUnit);
        break;
    }
    if (e != null) {
      return new TaskExecuteResult(
          null, new IoTDBException("execute insert task in iotdb12 failure", e));
    }
    return new TaskExecuteResult(null, null);
  }

  private Exception insertRowRecords(RowDataView dataView, String storageUnit) {
    DataViewWrapper data = new DataViewWrapper(dataView);
    Map<String, Tablet> tablets = new HashMap<>();
    Map<String, List<MeasurementSchema>> schemasMap = new HashMap<>();
    Map<String, List<Integer>> deviceIdToPathIndexes = new HashMap<>();
    int batchSize = Math.min(data.getTimeSize(), BATCH_SIZE);

    // 创建 tablets
    for (int i = 0; i < data.getPathNum(); i++) {
      String path = data.getPath(i);
      String deviceId = PREFIX + storageUnit + "." + path.substring(0, path.lastIndexOf('.'));
      String measurement = path.substring(path.lastIndexOf('.') + 1);
      List<MeasurementSchema> schemaList;
      List<Integer> pathIndexes;
      if (schemasMap.containsKey(deviceId)) {
        schemaList = schemasMap.get(deviceId);
        pathIndexes = deviceIdToPathIndexes.get(deviceId);
      } else {
        schemaList = new ArrayList<>();
        pathIndexes = new ArrayList<>();
      }
      schemaList.add(new MeasurementSchema(measurement, toIoTDB(data.getDataType(i))));
      schemasMap.put(deviceId, schemaList);
      pathIndexes.add(i);
      deviceIdToPathIndexes.put(deviceId, pathIndexes);
    }

    for (Map.Entry<String, List<MeasurementSchema>> entry : schemasMap.entrySet()) {
      tablets.put(entry.getKey(), new Tablet(entry.getKey(), entry.getValue(), batchSize));
    }

    int cnt = 0;
    do {
      int size = Math.min(data.getTimeSize() - cnt, batchSize);
      // 对于每个时间戳，需要记录每个 deviceId 对应的 tablet 的 row 的变化
      Map<String, Integer> deviceIdToRow = new HashMap<>();

      // 插入 timestamps 和 values
      for (int i = cnt; i < cnt + size; i++) {
        int index = 0;
        deviceIdToRow.clear();
        BitmapView bitmapView = data.getBitmapView(i);
        for (int j = 0; j < data.getPathNum(); j++) {
          if (bitmapView.get(j)) {
            String path = data.getPath(j);
            String deviceId = PREFIX + storageUnit + "." + path.substring(0, path.lastIndexOf('.'));
            String measurement = path.substring(path.lastIndexOf('.') + 1);
            Tablet tablet = tablets.get(deviceId);
            if (!deviceIdToRow.containsKey(deviceId)) {
              int row = tablet.rowSize++;
              tablet.addTimestamp(row, data.getTimestamp(i));
              deviceIdToRow.put(deviceId, row);
            }
            if (data.getDataType(j) == BINARY) {
              tablet.addValue(
                  measurement,
                  deviceIdToRow.get(deviceId),
                  new Binary((byte[]) data.getValue(i, index)));
            } else {
              tablet.addValue(measurement, deviceIdToRow.get(deviceId), data.getValue(i, index));
            }
            index++;
          }
        }
      }

      try {
        sessionPool.insertTablets(tablets);
      } catch (IoTDBConnectionException | StatementExecutionException e) {
        return e;
      }

      for (Tablet tablet : tablets.values()) {
        tablet.reset();
      }
      cnt += size;
    } while (cnt < data.getTimeSize());

    return null;
  }

  private Exception insertNonAlignedRowRecords(RowDataView dataView, String storageUnit) {
    DataViewWrapper data = new DataViewWrapper(dataView);
    Map<Integer, Map<String, Tablet>> tabletsMap = new HashMap<>();
    Map<Integer, Integer> pathIndexToTabletIndex = new HashMap<>();
    Map<String, Integer> deviceIdToCnt = new HashMap<>();
    int batchSize = Math.min(data.getTimeSize(), BATCH_SIZE);

    // 创建 tablets
    for (int i = 0; i < data.getPathNum(); i++) {
      String path = data.getPath(i);
      String deviceId = PREFIX + storageUnit + "." + path.substring(0, path.lastIndexOf('.'));
      String measurement = path.substring(path.lastIndexOf('.') + 1);
      int measurementNum;
      Map<String, Tablet> tablets;

      measurementNum = deviceIdToCnt.computeIfAbsent(deviceId, x -> -1);
      deviceIdToCnt.put(deviceId, measurementNum + 1);
      pathIndexToTabletIndex.put(i, measurementNum + 1);
      tablets = tabletsMap.computeIfAbsent(measurementNum + 1, x -> new HashMap<>());
      tablets.put(
          deviceId,
          new Tablet(
              deviceId,
              Collections.singletonList(
                  new MeasurementSchema(measurement, toIoTDB(data.getDataType(i)))),
              batchSize));
      tabletsMap.put(measurementNum + 1, tablets);
    }

    int cnt = 0;
    do {
      int size = Math.min(data.getTimeSize() - cnt, batchSize);
      boolean[] needToInsert = new boolean[tabletsMap.size()];
      Arrays.fill(needToInsert, false);

      // 插入 timestamps 和 values
      for (int i = cnt; i < cnt + size; i++) {
        int index = 0;
        BitmapView bitmapView = data.getBitmapView(i);
        for (int j = 0; j < data.getPathNum(); j++) {
          if (bitmapView.get(j)) {
            String path = data.getPath(j);
            String deviceId = PREFIX + storageUnit + "." + path.substring(0, path.lastIndexOf('.'));
            String measurement = path.substring(path.lastIndexOf('.') + 1);
            Tablet tablet = tabletsMap.get(pathIndexToTabletIndex.get(j)).get(deviceId);
            int row = tablet.rowSize++;
            tablet.addTimestamp(row, data.getTimestamp(i));
            if (data.getDataType(j) == BINARY) {
              tablet.addValue(measurement, row, new Binary((byte[]) data.getValue(i, index)));
            } else {
              tablet.addValue(measurement, row, data.getValue(i, index));
            }
            needToInsert[pathIndexToTabletIndex.get(j)] = true;
            index++;
          }
        }
      }

      // 插入 tablets
      try {
        for (int i = 0; i < needToInsert.length; i++) {
          if (needToInsert[i]) {
            sessionPool.insertTablets(tabletsMap.get(i));
          }
        }
      } catch (IoTDBConnectionException | StatementExecutionException e) {
        return e;
      }

      // 重置 tablets
      for (int i = 0; i < needToInsert.length; i++) {
        if (needToInsert[i]) {
          for (Tablet tablet : tabletsMap.get(i).values()) {
            tablet.reset();
          }
          needToInsert[i] = false;
        }
      }
      cnt += size;
    } while (cnt < data.getTimeSize());

    return null;
  }

  private Exception insertColumnRecords(ColumnDataView dataView, String storageUnit) {
    DataViewWrapper data = new DataViewWrapper(dataView);
    Map<String, Tablet> tablets = new HashMap<>();
    Map<String, List<MeasurementSchema>> schemasMap = new HashMap<>();
    Map<String, List<Integer>> deviceIdToPathIndexes = new HashMap<>();
    int batchSize = Math.min(data.getTimeSize(), BATCH_SIZE);

    // 创建 tablets
    for (int i = 0; i < data.getPathNum(); i++) {
      String path = data.getPath(i);
      String deviceId = PREFIX + storageUnit + "." + path.substring(0, path.lastIndexOf('.'));
      String measurement = path.substring(path.lastIndexOf('.') + 1);
      List<MeasurementSchema> schemaList;
      List<Integer> pathIndexes;
      if (schemasMap.containsKey(deviceId)) {
        schemaList = schemasMap.get(deviceId);
        pathIndexes = deviceIdToPathIndexes.get(deviceId);
      } else {
        schemaList = new ArrayList<>();
        pathIndexes = new ArrayList<>();
      }
      schemaList.add(new MeasurementSchema(measurement, toIoTDB(data.getDataType(i))));
      schemasMap.put(deviceId, schemaList);
      pathIndexes.add(i);
      deviceIdToPathIndexes.put(deviceId, pathIndexes);
    }

    for (Map.Entry<String, List<MeasurementSchema>> entry : schemasMap.entrySet()) {
      tablets.put(entry.getKey(), new Tablet(entry.getKey(), entry.getValue(), batchSize));
    }

    int cnt = 0;
    int[] indexes = new int[data.getPathNum()];
    do {
      int size = Math.min(data.getTimeSize() - cnt, batchSize);

      // 插入 timestamps 和 values
      for (Map.Entry<String, List<Integer>> entry : deviceIdToPathIndexes.entrySet()) {
        String deviceId = entry.getKey();
        Tablet tablet = tablets.get(deviceId);
        for (int i = cnt; i < cnt + size; i++) {
          BitmapView bitmapView = data.getBitmapView(entry.getValue().get(0));
          if (bitmapView.get(i)) {
            int row = tablet.rowSize++;
            tablet.addTimestamp(row, data.getTimestamp(i));
            for (Integer j : entry.getValue()) {
              String path = data.getPath(j);
              String measurement = path.substring(path.lastIndexOf('.') + 1);
              if (data.getDataType(j) == BINARY) {
                tablet.addValue(
                    measurement, row, new Binary((byte[]) data.getValue(j, indexes[j])));
              } else {
                tablet.addValue(measurement, row, data.getValue(j, indexes[j]));
              }
              indexes[j]++;
            }
          }
        }
      }

      try {
        sessionPool.insertTablets(tablets);
      } catch (IoTDBConnectionException | StatementExecutionException e) {
        return e;
      }

      for (Tablet tablet : tablets.values()) {
        tablet.reset();
      }
      cnt += size;
    } while (cnt < data.getTimeSize());

    return null;
  }

  private Exception insertNonAlignedColumnRecords(ColumnDataView dataView, String storageUnit) {
    DataViewWrapper data = new DataViewWrapper(dataView);
    Map<Integer, Map<String, Tablet>> tabletsMap = new HashMap<>();
    Map<Integer, List<Integer>> tabletIndexToPathIndexes = new HashMap<>();
    Map<String, Integer> deviceIdToCnt = new HashMap<>();
    int batchSize = Math.min(data.getTimeSize(), BATCH_SIZE);

    // 创建 tablets
    for (int i = 0; i < data.getPathNum(); i++) {
      String path = data.getPath(i);
      String deviceId = PREFIX + storageUnit + "." + path.substring(0, path.lastIndexOf('.'));
      String measurement = path.substring(path.lastIndexOf('.') + 1);
      int measurementNum;
      List<Integer> pathIndexes;
      Map<String, Tablet> tablets;

      measurementNum = deviceIdToCnt.computeIfAbsent(deviceId, x -> -1);
      deviceIdToCnt.put(deviceId, measurementNum + 1);
      pathIndexes =
          tabletIndexToPathIndexes.computeIfAbsent(measurementNum + 1, x -> new ArrayList<>());
      pathIndexes.add(i);
      tabletIndexToPathIndexes.put(measurementNum + 1, pathIndexes);
      tablets = tabletsMap.computeIfAbsent(measurementNum + 1, x -> new HashMap<>());
      tablets.put(
          deviceId,
          new Tablet(
              deviceId,
              Collections.singletonList(
                  new MeasurementSchema(measurement, toIoTDB(data.getDataType(i)))),
              batchSize));
      tabletsMap.put(measurementNum + 1, tablets);
    }

    for (Map.Entry<Integer, List<Integer>> entry : tabletIndexToPathIndexes.entrySet()) {
      int cnt = 0;
      int[] indexesOfBitmap = new int[entry.getValue().size()];
      do {
        int size = Math.min(data.getTimeSize() - cnt, batchSize);

        // 插入 timestamps 和 values
        for (int i = 0; i < entry.getValue().size(); i++) {
          int index = entry.getValue().get(i);
          String path = data.getPath(index);
          String deviceId = PREFIX + storageUnit + "." + path.substring(0, path.lastIndexOf('.'));
          String measurement = path.substring(path.lastIndexOf('.') + 1);
          Tablet tablet = tabletsMap.get(entry.getKey()).get(deviceId);
          BitmapView bitmapView = data.getBitmapView(index);
          for (int j = cnt; j < cnt + size; j++) {
            if (bitmapView.get(j)) {
              int row = tablet.rowSize++;
              tablet.addTimestamp(row, data.getTimestamp(j));
              if (data.getDataType(index) == BINARY) {
                tablet.addValue(
                    measurement,
                    row,
                    new Binary((byte[]) data.getValue(index, indexesOfBitmap[i])));
              } else {
                tablet.addValue(measurement, row, data.getValue(index, indexesOfBitmap[i]));
              }
              indexesOfBitmap[i]++;
            }
          }
        }

        try {
          sessionPool.insertTablets(tabletsMap.get(entry.getKey()));
        } catch (IoTDBConnectionException | StatementExecutionException e) {
          return e;
        }

        for (Tablet tablet : tabletsMap.get(entry.getKey()).values()) {
          tablet.reset();
        }
        cnt += size;
      } while (cnt < data.getTimeSize());
    }
    return null;
  }

  @Override
  public TaskExecuteResult executeDelete(Delete delete, DataArea dataArea) {
    String storageUnit = dataArea.getStorageUnit();
    if (delete.isDropColumns()) {
      List<String> paths = delete.getPatterns();
      if (paths.size() == 1 && paths.get(0).equals("*") && delete.getTagFilter() == null) {
        try {
          sessionPool.executeNonQueryStatement(
              String.format(DELETE_STORAGE_GROUP_CLAUSE, storageUnit));
        } catch (IoTDBConnectionException | StatementExecutionException e) {
          LOGGER.warn("encounter error when clear data: ", e);
          if (!e.getMessage().contains(DOES_NOT_EXISTED)) {
            return new TaskExecuteResult(
                new IoTDBTaskExecuteFailureException("execute clear data in iotdb12 failure", e));
          }
        }
      } else {
        List<String> deletedPaths;
        try {
          deletedPaths = determineDeletePathList(storageUnit, delete);
        } catch (PhysicalException e) {
          LOGGER.warn("encounter error when delete path: ", e);
          return new TaskExecuteResult(
              new IoTDBTaskExecuteFailureException(
                  "execute delete path task in iotdb11 failure", e));
        }
        for (String path : deletedPaths) {
          try {
            sessionPool.executeNonQueryStatement(String.format(DELETE_TIMESERIES_CLAUSE, path));
          } catch (IoTDBConnectionException | StatementExecutionException e) {
            LOGGER.warn("encounter error when delete path: ", e);
            if (!e.getMessage().contains(DOES_NOT_EXISTED)) {
              return new TaskExecuteResult(
                  new IoTDBTaskExecuteFailureException(
                      "execute delete path task in iotdb12 failure", e));
            }
          }
        }
      }
    } else {
      try {
        List<String> paths = determineDeletePathList(storageUnit, delete);
        if (paths.size() != 0) {
          for (KeyRange keyRange : delete.getKeyRanges()) {
            sessionPool.deleteData(paths, keyRange.getActualBeginKey(), keyRange.getActualEndKey());
          }
        }
      } catch (IoTDBConnectionException | StatementExecutionException | PhysicalException e) {
        LOGGER.warn("encounter error when delete data: ", e);
        if (!e.getMessage().contains(DOES_NOT_EXISTED)) {
          return new TaskExecuteResult(
              new IoTDBTaskExecuteFailureException(
                  "execute delete data task in iotdb12 failure", e));
        }
      }
    }
    return new TaskExecuteResult(null, null);
  }

  private List<String> determineDeletePathList(String storageUnit, Delete delete)
      throws PhysicalException {
    if (delete.getTagFilter() == null) {
      return delete.getPatterns().stream()
          .map(x -> PREFIX + storageUnit + "." + x)
          .collect(Collectors.toList());
    } else {
      List<String> patterns = delete.getPatterns();
      TagFilter tagFilter = delete.getTagFilter();
      List<Column> timeSeries = getColumns(new HashSet<>(), null).toList().blockingGet();

      List<String> pathList = new ArrayList<>();
      for (Column ts : timeSeries) {
        for (String pattern : patterns) {
          if (Pattern.matches(StringUtils.reformatPath(pattern), ts.getPath())
              && TagKVUtils.match(ts.getTags(), tagFilter)) {
            pathList.add(PREFIX + storageUnit + "." + ts.getPhysicalPath());
            break;
          }
        }
      }
      return pathList;
    }
  }

  private List<String> determinePathList(String storageUnit, List<String> patterns)
      throws IoTDBConnectionException, StatementExecutionException {
    Set<String> pathSet = new HashSet<>();
    String showColumns = SHOW_TIMESERIES_ALL;
    showColumns = storageUnit == null ? showColumns : showColumns + " " + PREFIX + storageUnit;
    SessionDataSetWrapper dataSet = sessionPool.executeQueryStatement(showColumns);
    while (dataSet.hasNext()) {
      RowRecord record = dataSet.next();
      if (record == null || record.getFields().size() < 4) {
        continue;
      }
      String path = record.getFields().get(0).getStringValue();
      path = path.substring(5); // remove root.
      boolean isDummy = true;
      if (path.startsWith("unit")) {
        path = path.substring(path.indexOf('.') + 1);
        isDummy = false;
      }
      if (!isDummy && storageUnit == null) {
        continue;
      }
      Pair<String, Map<String, String>> pair = TagKVUtils.splitFullName(path);
      if (patterns == null || patterns.isEmpty()) {
        pathSet.add(pair.k);
      } else {
        for (String pattern : patterns) {
          if (match(pair.k, pattern)) {
            pathSet.add(pair.k);
            break;
          }
        }
      }
    }
    dataSet.close();
    return pathSet.isEmpty() ? patterns : new ArrayList<>(pathSet);
  }

  private boolean match(String s, String p) {
    // 将输入的字符串p转换为正则表达式
    String regex = p.replace(".", "\\.").replace("*", ".*");

    // 使用正则表达式匹配字符串s
    Pattern pattern = Pattern.compile(regex);
    Matcher matcher = pattern.matcher(s);

    return matcher.matches();
  }

  private String getFilterString(Filter filter, String storageUnit) throws PhysicalException {
    if (filter == null) {
      return "";
    }
    List<Column> columns = new ArrayList<>();
    Map<String, String> columns2Fragment = new HashMap<>();
    getColumns2StorageUnit(columns, columns2Fragment, new HashSet<>(), null);
    Filter fullFilter = expandFilter(filter.copy(), columns, columns2Fragment, storageUnit);
    fullFilter =
        LogicalFilterUtils.superSetPushDownIfMatch(fullFilter, IoTDBStorage::isUnsupportedFilter);
    return FilterTransformer.toString(fullFilter);
  }

  /**
   * 判断一个原子条件能否直接下推给 IoTDB，返回 true 表示不能，下推时换成 true，由 IGinX 在内存中过滤：
   *
   * <ul>
   *   <li>常量是二进制（不能当作字符串）：IoTDB 的 SQL 查询里 TEXT 常量只能写成字符串字面量，没法无损写出这样的二进制常量；
   *   <li>BINARY 的范围比较（{@code <}、{@code >} 等）：IoTDB 0.12 的 TEXT 只支持等值比较。
   * </ul>
   */
  private static boolean isUnsupportedFilter(Filter filter) {
    if (LogicalFilterUtils.hasNonTextBinaryConstant(filter)) {
      return true;
    }
    if (filter.getType() != FilterType.Value) {
      return false;
    }
    ValueFilter valueFilter = (ValueFilter) filter;
    if (valueFilter.getValue().getDataType() != BINARY) {
      return false;
    }
    switch (valueFilter.getOp()) {
      case G:
      case GE:
      case L:
      case LE:
      case G_AND:
      case GE_AND:
      case L_AND:
      case LE_AND:
        return true;
      default:
        return false;
    }
  }

  private Filter expandFilter(
      Filter filter,
      List<Column> columns,
      Map<String, String> columns2Fragment,
      String storageUnit) {
    switch (filter.getType()) {
      case And:
        AndFilter andFilter = (AndFilter) filter;
        List<Filter> children = andFilter.getChildren();
        List<Filter> newAndFilters = new ArrayList<>();
        for (Filter f : children) {
          Filter newFilter = expandFilter(f, columns, columns2Fragment, storageUnit);
          if (newFilter != null) {
            newAndFilters.add(expandFilter(f, columns, columns2Fragment, storageUnit));
          }
        }
        return new AndFilter(newAndFilters);
      case Or:
        OrFilter orFilter = (OrFilter) filter;
        List<Filter> orChildren = orFilter.getChildren();
        List<Filter> newOrFilters = new ArrayList<>();
        for (Filter f : orChildren) {
          Filter newFilter = expandFilter(f, columns, columns2Fragment, storageUnit);
          if (newFilter != null) {
            newOrFilters.add(expandFilter(f, columns, columns2Fragment, storageUnit));
          }
        }
        return new OrFilter(newOrFilters);
      case Not:
        NotFilter notFilter = (NotFilter) filter;
        Filter notChild = notFilter.getChild();
        Filter newNotFilter = expandFilter(notChild, columns, columns2Fragment, storageUnit);
        if (newNotFilter != null) return new NotFilter(newNotFilter);
        else return null;
      case Key:
        return filter;
      case Value:
        ValueFilter valueFilter = (ValueFilter) filter;
        DataType valueType = valueFilter.getValue().getDataType();
        String path = valueFilter.getPath();
        List<String> matchedPaths =
            getMatchPath(path, valueType, columns, columns2Fragment, storageUnit);
        if (matchedPaths.size() == 1) {
          return new ValueFilter(matchedPaths.get(0), valueFilter.getOp(), valueFilter.getValue());
        } else if (matchedPaths.isEmpty()) {
          return null;
        } else {
          List<Filter> newFilters = new ArrayList<>();
          for (String p : matchedPaths) {
            newFilters.add(new ValueFilter(p, valueFilter.getOp(), valueFilter.getValue()));
          }
          if (Op.isOrOp(valueFilter.getOp())) {
            return new OrFilter(newFilters);
          } else {
            return new AndFilter(newFilters);
          }
        }
      case In:
        InFilter inFilter = (InFilter) filter;
        DataType inType = inFilter.getValues().stream().findFirst().get().getDataType();
        String inPath = inFilter.getPath();

        List<String> inMatchedPaths =
            getMatchPath(inPath, inType, columns, columns2Fragment, storageUnit);
        if (inMatchedPaths.size() == 1) {
          return new InFilter(inMatchedPaths.get(0), inFilter.getInOp(), inFilter.getValues());
        } else if (inMatchedPaths.isEmpty()) {
          return null;
        } else {
          List<Filter> newFilters = new ArrayList<>();
          for (String p : inMatchedPaths) {
            newFilters.add(new InFilter(p, inFilter.getInOp(), inFilter.getValues()));
          }
          if (inFilter.getInOp().isOrOp()) {
            return new OrFilter(newFilters);
          } else {
            return new AndFilter(newFilters);
          }
        }
      default:
        return null;
    }
  }

  private List<String> getMatchPath(
      String path,
      DataType dataType,
      List<Column> columns,
      Map<String, String> columns2Fragment,
      String storageUnit) {
    List<String> matchedPath = new ArrayList<>();
    path = StringUtils.reformatPath(path);
    Pattern pattern = Pattern.compile("^" + path + "$");

    for (Column col : columns) {
      String columnName = col.getPath();
      DataType columnType = col.getDataType();

      List<DataType> numberType =
          Arrays.asList(DataType.DOUBLE, DataType.FLOAT, DataType.LONG, DataType.INTEGER);
      boolean canCompare =
          (numberType.contains(columnType) && numberType.contains(dataType))
              || columnType == dataType;

      if (!canCompare
          || columns2Fragment.get(columnName) == null
          || !columns2Fragment.get(columnName).equals(storageUnit)) {
        continue;
      }

      Matcher matcher = pattern.matcher(columnName);
      if (matcher.find()) {
        if (storageUnit.isEmpty()) {
          matchedPath.add(columnName);
        } else {
          matchedPath.add(TagKVUtils.toFullName(columnName, col.getTags()));
        }
      }
    }

    return matchedPath;
  }
}
