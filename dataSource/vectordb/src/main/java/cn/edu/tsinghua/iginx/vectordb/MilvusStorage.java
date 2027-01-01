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
package cn.edu.tsinghua.iginx.vectordb;

import static cn.edu.tsinghua.iginx.vectordb.tools.Constants.*;
import static cn.edu.tsinghua.iginx.vectordb.tools.MilvusClientUtils.*;
import static cn.edu.tsinghua.iginx.vectordb.tools.NameUtils.getPathAndVersion;
import static cn.edu.tsinghua.iginx.vectordb.tools.TagKVUtils.splitFullName;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalTaskExecuteFailureException;
import cn.edu.tsinghua.iginx.engine.physical.exception.StorageInitializationException;
import cn.edu.tsinghua.iginx.engine.physical.storage.IStorage;
import cn.edu.tsinghua.iginx.engine.physical.storage.domain.Column;
import cn.edu.tsinghua.iginx.engine.physical.storage.domain.DataArea;
import cn.edu.tsinghua.iginx.engine.physical.storage.utils.TagKVUtils;
import cn.edu.tsinghua.iginx.engine.physical.task.TaskExecuteResult;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RowDataView;
import cn.edu.tsinghua.iginx.engine.shared.operator.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import cn.edu.tsinghua.iginx.vectordb.entity.VectorDBQueryRowStream;
import cn.edu.tsinghua.iginx.vectordb.pool.MilvusConnectPool;
import cn.edu.tsinghua.iginx.vectordb.pool.MilvusConnectPoolConfig;
import cn.edu.tsinghua.iginx.vectordb.support.PathSystem;
import cn.edu.tsinghua.iginx.vectordb.support.impl.MilvusPathSystem;
import cn.edu.tsinghua.iginx.vectordb.tools.*;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import io.milvus.v2.client.MilvusClientV2;
import io.milvus.v2.service.vector.request.UpsertReq;
import io.milvus.v2.service.vector.response.UpsertResp;
import io.reactivex.rxjava3.core.Flowable;
import java.io.UnsupportedEncodingException;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Predicate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MilvusStorage implements IStorage {

  private MilvusConnectPool milvusConnectPool;

  private static final Logger LOGGER = LoggerFactory.getLogger(MilvusStorage.class);

  Map<String, PathSystem> pathSystemMap = new ConcurrentHashMap<>();

  public Map<String, PathSystem> getPathSystemMap() {
    return pathSystemMap;
  }

  private int topK = 1;

  /** 创建新列时最多额外借用多少个客户端。在限制为 4 个 CPU 的 Milvus 2.5.0 上，借用 7 个和 3 个没有明显差别。 */
  private static final int MAX_CREATE_HELPERS = 3;

  /** 同时进行的写入共用的名额，借用客户端帮忙创建新列前要先取得，见 {@link #createCollections}。 */
  private final Semaphore createHelpers;

  /**
   * 构造函数，用于初始化 MilvusStorage 实例。
   *
   * @param meta 存储引擎的元数据。
   * @throws StorageInitializationException 如果存储引擎类型不匹配或初始化过程中发生错误。
   */
  public MilvusStorage(StorageEngineMeta meta) throws StorageInitializationException {
    LOGGER.info("init milvus storage {} : {}", meta.getIp(), meta.getPort());
    if (!meta.getStorageEngine().equals(StorageEngineType.vectordb)) {
      throw new StorageInitializationException("unexpected database: " + meta.getStorageEngine());
    }
    Map<String, String> params = meta.getExtraParams();
    String protocol = params.getOrDefault(DB_PROTOCOL, DEFAULT_DB_PROTOCOL);
    int maxTotal =
        Integer.parseInt(params.getOrDefault(MAX_TOTAL, String.valueOf(DEFAULT_MAX_TOTAL)));
    int maxIdle = Integer.parseInt(params.getOrDefault(MAX_IDLE, String.valueOf(DEFAULT_MAX_IDLE)));
    int minIdle = Integer.parseInt(params.getOrDefault(MIN_IDLE, String.valueOf(DEFAULT_MIN_IDLE)));
    topK = Integer.parseInt(params.getOrDefault(TOP_K, String.valueOf(DEFAULT_TOP_K)));

    MilvusConnectPoolConfig config =
        new MilvusConnectPoolConfig(
            meta.getIp(),
            meta.getPort(),
            protocol,
            params.get("username"),
            params.get("password"),
            maxIdle,
            minIdle,
            maxTotal);
    this.milvusConnectPool = config.milvusConnectPool();
    // A helper keeps its client until the last column is created. That can take much longer than
    // the 3 s that other tasks wait for a client, so most of the pool has to stay free.
    this.createHelpers = new Semaphore(Math.max(0, Math.min(MAX_CREATE_HELPERS, maxTotal / 4)));
  }

  /**
   * 创建一次写入缺少的列。调用线程用自己的客户端创建，同时最多有 {@link #MAX_CREATE_HELPERS} 个任务各借一个客户端帮忙；名额被其他写入占用时就少用或不用。
   *
   * <p>任何一列创建失败时不再开始创建其他列，等正在创建的列结束后抛出异常。
   */
  private void createCollections(
      MilvusClientV2 client,
      String databaseName,
      Map<String, DataType> missing,
      PathSystem pathSystem)
      throws Exception {
    Queue<Map.Entry<String, DataType>> remaining = new ConcurrentLinkedQueue<>(missing.entrySet());
    List<Future<?>> helpers = new ArrayList<>();
    while (helpers.size() < remaining.size() - 1 && createHelpers.tryAcquire()) {
      Callable<Void> helper =
          () -> {
            try (MilvusPoolClient milvusPoolClient = new MilvusPoolClient(this.milvusConnectPool)) {
              if (!remaining.isEmpty()) {
                MilvusClientV2 c = milvusPoolClient.getClient();
                MilvusClientUtils.switchDatabase(c, databaseName);
                createRemaining(c, databaseName, remaining, pathSystem);
              }
              return null;
            } catch (Exception e) {
              remaining.clear();
              throw e;
            } finally {
              createHelpers.release();
            }
          };
      helpers.add(TaskExecutor.getExecutorService().submit(helper));
    }

    Exception failure = null;
    try {
      createRemaining(client, databaseName, remaining, pathSystem);
    } catch (Exception e) {
      remaining.clear();
      failure = e;
    }
    for (Future<?> helper : helpers) {
      try {
        helper.get();
      } catch (ExecutionException e) {
        if (failure == null) failure = e;
      }
    }
    if (failure != null) throw failure;
  }

  private static void createRemaining(
      MilvusClientV2 client,
      String databaseName,
      Queue<Map.Entry<String, DataType>> remaining,
      PathSystem pathSystem)
      throws UnsupportedEncodingException {
    Map.Entry<String, DataType> column;
    while ((column = remaining.poll()) != null) {
      MilvusClientUtils.createCollection(
          client, databaseName, column.getKey(), DataType.LONG, column.getValue(), pathSystem);
    }
  }

  private Exception insertRecords(MilvusClientV2 client, String databaseName, DataView data) {
    try {
      Set<String> collections = new HashSet<>();
      collections.addAll(client.listCollections().getCollectionNames());

      PathSystem pathSystem =
          pathSystemMap.computeIfAbsent(databaseName, s -> new MilvusPathSystem(databaseName));

      String[] collectionNames = new String[data.getPathNum()];
      Map<String, DataType> missing = new LinkedHashMap<>();
      for (int j = 0; j < data.getPathNum(); j++) {
        String path = data.getPaths().get(j);
        Map<String, String> tags = new HashMap<>();
        if (data.getTagsList() != null && !data.getTagsList().isEmpty()) {
          tags = data.getTagsList().get(j);
        }
        Pair<String, String> collectionAndField =
            PathUtils.getCollectionAndFieldByPath(path, tags, false);
        DataType dataType = data.getDataType(j);
        collectionNames[j] =
            collectionAndField.getK() + "." + collectionAndField.getV() + "[[" + dataType + "]]";
        if (!collections.contains(NameUtils.escape(collectionNames[j]))) {
          missing.put(collectionNames[j], dataType);
        } else if (pathSystem.getColumn(collectionNames[j]) == null) {
          // Created by another node, or by an insert that did not get the reply. Without its path
          // the column would be missing from every result.
          pathSystem.addPath(collectionNames[j], false, dataType);
        }
      }
      createCollections(client, databaseName, missing, pathSystem);

      int colIndex[] = new int[data.getKeySize()];
      ExecutorCompletionService<UpsertResp> completionService =
          new ExecutorCompletionService<>(TaskExecutor.getExecutorService());
      int taskCount = 0;
      for (int j = 0; j < data.getPathNum(); j++) {
        DataType dataType = data.getDataType(j);
        String collectionNameEscaped = NameUtils.escape(collectionNames[j]);
        boolean withBinaryField =
            dataType == DataType.BINARY
                && BinaryFieldUtils.hasBinaryField(client, databaseName, collectionNameEscaped);
        int batchSize = (int) Math.min(data.getKeySize(), MILVUS_BATCH_SIZE);

        int cnt = 0;
        int rowIndex = 0;
        while (cnt < data.getKeySize()) {
          int size = Math.min(data.getKeySize() - cnt, batchSize);
          List<JsonObject> rowData = new ArrayList<>();
          long rowDataBytes = 0;
          int i = cnt;
          for (; i < cnt + size && rowDataBytes < MILVUS_BINARY_UPSERT_MAX_BYTES; i++) {
            JsonObject row = new JsonObject();
            Object obj;
            if (data instanceof RowDataView) {
              if (data.getBitmapView(i).get(j)) {
                obj = data.getValue(i, colIndex[i]++);
              } else {
                obj = null;
              }
            } else {
              if (data.getBitmapView(j).get(i)) {
                obj = data.getValue(j, rowIndex++);
              } else {
                obj = null;
              }
            }

            if (obj == null) {
              continue;
            }
            if (withBinaryField) {
              rowDataBytes += BinaryFieldUtils.addBinaryValue(row, (byte[]) obj);
            }
            if (withBinaryField
                || MilvusClientUtils.addProperty(row, MILVUS_DATA_FIELD_NAME, obj, dataType)) {
              row.addProperty(MILVUS_PRIMARY_FIELD_NAME, data.getKey(i));
              row.add(
                  MILVUS_VECTOR_FIELD_NAME,
                  new Gson().toJsonTree(CommonUtils.generateFloatVector(DEFAULT_DIMENSION)));
              rowData.add(row);
            }
          }

          if (rowData.size() > 0) {
            Callable<UpsertResp> task =
                () -> {
                  try (MilvusPoolClient milvusPoolClient =
                      new MilvusPoolClient(this.milvusConnectPool)) {
                    MilvusClientV2 c = milvusPoolClient.getClient();
                    MilvusClientUtils.switchDatabase(c, databaseName);
                    return c.upsert(
                        UpsertReq.builder()
                            .collectionName(collectionNameEscaped)
                            .data(rowData)
                            .build());
                  } catch (Exception e) {
                    BinaryFieldUtils.invalidate(databaseName, collectionNameEscaped);
                    throw e;
                  }
                };
            completionService.submit(task);
            taskCount++;
          }
          cnt = i;
        }
      }

      for (int i = 0; i < taskCount; i++) {
        try {
          Future<UpsertResp> resp = completionService.take();
          if (resp != null && resp.get() != null) {
            LOGGER.info("upsert result: " + resp.get());
          } else {
            LOGGER.error("upsert error");
          }
        } catch (Exception e) {
          LOGGER.error("unexpected error: ", e);
          return e;
        }
      }
    } catch (Exception e) {
      LOGGER.error("unexpected error: ", e);
      return e;
    }
    return null;
  }

  @Override
  public boolean testConnection(StorageEngineMeta meta) {
    try (MilvusClient client = new MilvusClient(meta)) {
      LOGGER.info("milvus test connection is successful.");
      return true;
    } catch (Exception e) {
      this.pathSystemMap = new ConcurrentHashMap<>();
      LOGGER.error("milvus test connection error : ", e);
    }
    return false;
  }

  @Override
  public TaskExecuteResult executeProject(Project project, DataArea dataArea) {
    return executeProjectWithFilter(project, dataArea.restrict(null), dataArea);
  }

  static <T> List<T> collectColumns(CompletionService<List<T>> tasks, int count)
      throws ExecutionException, InterruptedException {
    List<T> result = new ArrayList<>();
    // A missing collection would silently change the result schema, especially for joins.
    for (int i = 0; i < count; i++) result.addAll(tasks.take().get());
    return result;
  }

  private TaskExecuteResult executeProjectWithFilter(
      Project project, Filter filter, DataArea dataArea) {
    String databaseName = dataArea.getStorageUnit();
    try (MilvusPoolClient milvusClient = new MilvusPoolClient(this.milvusConnectPool)) {
      MilvusClientV2 client = milvusClient.getClient();
      if (client == null) {
        return new TaskExecuteResult(
            new PhysicalTaskExecuteFailureException(
                String.format("cannot connect to database %s", databaseName)));
      }
      List<String> patterns = project.getPatterns();
      if (patterns == null) {
        patterns = Arrays.asList("*");
      }
      PathSystem pathSystem =
          pathSystemMap.computeIfAbsent(databaseName, s -> new MilvusPathSystem(databaseName));
      Map<String, Set<String>> collectionToFields =
          MilvusClientUtils.determinePaths(
              client, patterns, project.getTagFilter(), false, pathSystem);
      ExecutorCompletionService<List<cn.edu.tsinghua.iginx.vectordb.entity.Column>>
          completionService = new ExecutorCompletionService<>(TaskExecutor.getExecutorService());
      for (Map.Entry<String, Set<String>> entry : collectionToFields.entrySet()) {
        String collectionName = entry.getKey();
        Set<String> fields = entry.getValue();
        Callable<List<cn.edu.tsinghua.iginx.vectordb.entity.Column>> task =
            () -> {
              try (MilvusPoolClient c = new MilvusPoolClient(this.milvusConnectPool)) {
                return MilvusClientUtils.query(
                    c.getClient(),
                    databaseName,
                    collectionName,
                    new ArrayList<>(fields),
                    filter,
                    null,
                    pathSystem,
                    topK);
              }
            };
        completionService.submit(task);
      }

      return new TaskExecuteResult(
          new VectorDBQueryRowStream(
              collectColumns(completionService, collectionToFields.size()), filter),
          null);
    } catch (Exception e) {
      if (e instanceof InterruptedException) Thread.currentThread().interrupt();
      LOGGER.error("Execute project task in milvus failure", e);
      return new TaskExecuteResult(
          new PhysicalTaskExecuteFailureException(
              "Execute project task in milvus failure: " + e, e));
    }
  }

  @Override
  public TaskExecuteResult executeProjectDummy(Project project, DataArea dataArea) {
    return executeProjectDummyWithFilter(project, dataArea.restrict(null));
  }

  private TaskExecuteResult executeProjectDummyWithFilter(Project project, Filter filter) {
    try (MilvusPoolClient milvusClient = new MilvusPoolClient(this.milvusConnectPool)) {
      MilvusClientV2 client = milvusClient.getClient();
      if (client == null) {
        return new TaskExecuteResult(
            new PhysicalTaskExecuteFailureException(String.format("cannot connect to milvus")));
      }
      List<String> patterns = project.getPatterns();
      if (patterns == null) {
        patterns = Arrays.asList("*");
      }
      PathSystem pathSystem = pathSystemMap.computeIfAbsent("", s -> new MilvusPathSystem(""));
      Map<String, Set<String>> collectionToFields =
          MilvusClientUtils.determinePaths(
              client, patterns, project.getTagFilter(), true, pathSystem);
      ExecutorCompletionService<List<cn.edu.tsinghua.iginx.vectordb.entity.Column>>
          completionService = new ExecutorCompletionService<>(TaskExecutor.getExecutorService());
      for (Map.Entry<String, Set<String>> entry : collectionToFields.entrySet()) {
        String collectionName = entry.getKey();
        String databaseName = collectionName.substring(0, collectionName.indexOf("."));
        collectionName = collectionName.substring(collectionName.indexOf(".") + 1);
        Set<String> fields = entry.getValue();

        String finalCollectionName = collectionName;
        List<String> finalPatterns = patterns;
        Callable<List<cn.edu.tsinghua.iginx.vectordb.entity.Column>> task =
            () -> {
              try (MilvusPoolClient c = new MilvusPoolClient(this.milvusConnectPool)) {
                return MilvusClientUtils.query(
                    c.getClient(),
                    databaseName,
                    finalCollectionName,
                    new ArrayList<>(fields),
                    filter,
                    finalPatterns,
                    pathSystem,
                    topK);
              }
            };
        completionService.submit(task);
      }

      return new TaskExecuteResult(
          new VectorDBQueryRowStream(
              collectColumns(completionService, collectionToFields.size()), filter),
          null);
    } catch (Exception e) {
      if (e instanceof InterruptedException) Thread.currentThread().interrupt();
      LOGGER.error("Execute project task in milvus failure", e);
      return new TaskExecuteResult(
          new PhysicalTaskExecuteFailureException(
              "Execute project task in milvus failure: " + e, e));
    }
  }

  @Override
  public boolean isSupportProjectWithSelect() {
    return true;
  }

  @Override
  public TaskExecuteResult executeProjectWithSelect(
      Project project, Select select, DataArea dataArea) {
    return executeProjectWithFilter(project, dataArea.restrict(select.getFilter()), dataArea);
  }

  @Override
  public TaskExecuteResult executeProjectDummyWithSelect(
      Project project, Select select, DataArea dataArea) {
    return executeProjectDummyWithFilter(project, dataArea.restrict(select.getFilter()));
  }

  @Override
  public TaskExecuteResult executeProjectWithAggSelect(
      Project project, Select select, Operator operator, DataArea dataArea) {
    return null;
  }

  @Override
  public TaskExecuteResult executeProjectDummyWithAggSelect(
      Project project, Select select, Operator operator, DataArea dataArea) {
    return null;
  }

  @Override
  public TaskExecuteResult executeProjectWithAgg(
      Project project, Operator operator, DataArea dataArea) {
    return null;
  }

  @Override
  public TaskExecuteResult executeProjectDummyWithAgg(
      Project project, Operator operator, DataArea dataArea) {
    return null;
  }

  // findPaths also returns descendants. Match the logical name, but delete the original
  // collection (including its tags and type version).
  static Set<String> selectDeleteCollections(
      PathSystem pathSystem, List<String> patterns, TagFilter tagFilter) {
    List<Predicate<String>> matchers = new ArrayList<>();
    patterns.forEach(pattern -> matchers.add(StringUtils.toColumnMatcher(pattern)));
    Set<String> result = new HashSet<>();
    for (String collection : pathSystem.getColumns().keySet()) {
      Pair<String, Map<String, String>> column =
          splitFullName(getPathAndVersion(collection).getK());
      if ((tagFilter == null || TagKVUtils.match(column.getV(), tagFilter))
          && matchers.stream().anyMatch(matcher -> matcher.test(column.getK()))) {
        result.add(collection);
      }
    }
    return result;
  }

  static void checkDeleteResults(List<Future<Boolean>> results)
      throws InterruptedException, ExecutionException, PhysicalException {
    for (Future<Boolean> result : results) {
      if (!Boolean.TRUE.equals(result.get())) {
        throw new PhysicalException("Milvus failed to delete a collection");
      }
    }
  }

  @Override
  public TaskExecuteResult executeDelete(Delete delete, DataArea dataArea) {
    String databaseName = dataArea.getStorageUnit();
    try {
      List<String> paths = delete.getPatterns();
      TagFilter tagFilter = delete.getTagFilter();
      PathSystem pathSystem;
      Set<String> collections;
      // Release the discovery client before waiting for workers from the same pool.
      try (MilvusPoolClient milvusClient = new MilvusPoolClient(this.milvusConnectPool)) {
        MilvusClientV2 client = milvusClient.getClient();
        if (delete.isDropColumns()
            && paths.size() == 1
            && paths.get(0).equals("*")
            && tagFilter == null) {
          dropDatabase(client, databaseName);
          pathSystemMap.remove(databaseName);
          return new TaskExecuteResult(null, null);
        }
        MilvusClientUtils.useDatabase(client, databaseName);
        pathSystem =
            pathSystemMap.computeIfAbsent(databaseName, s -> new MilvusPathSystem(databaseName));
        collections =
            selectDeleteCollections(PathUtils.getPathSystem(client, pathSystem), paths, tagFilter);
      }
      List<Callable<Boolean>> tasks = new ArrayList<>();
      for (String collectionName : collections) {
        tasks.add(
            () -> {
              try (MilvusPoolClient c = new MilvusPoolClient(this.milvusConnectPool)) {
                MilvusClientV2 client = c.getClient();
                if (delete.isDropColumns()) {
                  boolean dropped =
                      MilvusClientUtils.dropCollection(
                          client,
                          databaseName,
                          collectionName,
                          Collections.singleton(MILVUS_DATA_FIELD_NAME));
                  if (dropped) {
                    // Invalidate both the trie and column index only after a successful drop.
                    pathSystemMap.remove(databaseName);
                  }
                  return dropped;
                }
                for (KeyRange keyRange : delete.getKeyRanges()) {
                  deleteByRange(client, databaseName, collectionName, keyRange, pathSystem);
                }
                return true;
              }
            });
      }
      checkDeleteResults(TaskExecutor.getExecutorService().invokeAll(tasks));
      return new TaskExecuteResult(null, null);
    } catch (Exception e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      LOGGER.error("unexpected error: ", e);
      return new TaskExecuteResult(
          new PhysicalException("execute delete task in milvus failure: " + e, e));
    }
  }

  @Override
  public TaskExecuteResult executeInsert(Insert insert, DataArea dataArea) {
    String databaseName = dataArea.getStorageUnit();
    try (MilvusPoolClient milvusClient = new MilvusPoolClient(this.milvusConnectPool)) {
      MilvusClientV2 client = milvusClient.getClient();
      DataView dataView = insert.getData();
      if (client == null) {
        return new TaskExecuteResult(
            new PhysicalTaskExecuteFailureException(
                String.format("cannot connect to database %s", databaseName)));
      }

      MilvusClientUtils.useDatabase(client, databaseName);
      Exception e = null;
      switch (dataView.getRawDataType()) {
        case Row:
        case NonAlignedRow:
        case Column:
        case NonAlignedColumn:
          e = insertRecords(client, databaseName, dataView);
          break;
      }
      if (e != null) {
        return new TaskExecuteResult(
            null, new PhysicalException(String.format("execute insert task in milvus failure"), e));
      }
      return new TaskExecuteResult(null, null);
    } catch (Exception e) {
      LOGGER.error("unexpected error: ", e);
      return new TaskExecuteResult(
          null, new PhysicalException("execute insert task in milvus failure", e));
    }
  }

  @Override
  public Flowable<Column> getColumns(Set<String> patterns, TagFilter tagFilter)
      throws PhysicalException {
    try (MilvusPoolClient milvusClient = new MilvusPoolClient(this.milvusConnectPool)) {
      MilvusClientV2 client = milvusClient.getClient();
      if (patterns == null || patterns.size() == 0) {
        patterns = new HashSet<>();
      }
      if (patterns.size() == 0) {
        patterns.add("*");
      }

      PathUtils.initStorage(client, this);
      Set<Column> columns = new HashSet<>();
      for (String pattern : patterns) {
        for (PathSystem pathSystem : pathSystemMap.values()) {
          List<String> list = PathUtils.getPathSystem(client, pathSystem).findPaths(pattern, null);
          for (String p : list) {
            Pair<String, Map<String, String>> pair = splitFullName(getPathAndVersion(p).getK());
            if (tagFilter != null && !TagKVUtils.match(pair.getV(), tagFilter)) {
              continue;
            }
            Column c = PathUtils.getPathSystem(client, pathSystem).getColumn(p);
            Column column = new Column(c.getPath(), c.getDataType(), c.getTags(), c.isDummy());
            columns.add(column);
          }
        }
      }
      return Flowable.fromIterable(columns);
    } catch (Exception e) {
      throw new PhysicalException(String.format("execute query task in milvus failure"));
    }
  }

  @Override
  public Pair<ColumnsInterval, KeyInterval> getBoundaryOfStorage(String prefix)
      throws PhysicalException {
    try (MilvusPoolClient milvusClient = new MilvusPoolClient(this.milvusConnectPool)) {
      MilvusClientV2 client = milvusClient.getClient();
      ColumnsInterval columnsInterval;
      TreeSet<String> paths = new TreeSet<>();

      PathUtils.initStorage(client, this);
      for (PathSystem pathSystem : pathSystemMap.values()) {
        for (Column c : PathUtils.getPathSystem(client, pathSystem).getColumns().values()) {
          if (org.apache.commons.lang3.StringUtils.isNotEmpty(prefix)
              && org.apache.commons.lang3.StringUtils.isNotEmpty(c.getPath())
              && !c.getPath().startsWith(prefix)) {
            continue;
          }
          paths.add(c.getPath());
        }
      }

      if (paths.isEmpty()) {
        throw new PhysicalException("no data!");
      }

      if (prefix != null) {
        columnsInterval = new ColumnsInterval(prefix);
      } else {
        columnsInterval = new ColumnsInterval(paths.first(), StringUtils.nextString(paths.last()));
      }

      return new Pair<>(columnsInterval, KeyInterval.getDefaultKeyInterval());
    } catch (Exception e) {
      throw new PhysicalException(String.format("execute query task in milvus failure : %s", e));
    }
  }

  @Override
  public void release() throws PhysicalException {
    LOGGER.info("close milvus client pool ...");
    this.milvusConnectPool.close();
  }
}
