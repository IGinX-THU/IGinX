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
package cn.edu.tsinghua.iginx.vectordb.tools;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MIN_VAL;
import static cn.edu.tsinghua.iginx.vectordb.tools.Constants.*;
import static cn.edu.tsinghua.iginx.vectordb.tools.Constants.MILVUS_VECTOR_FIELD_NAME;
import static cn.edu.tsinghua.iginx.vectordb.tools.DataTransformer.objToDeterminedType;
import static cn.edu.tsinghua.iginx.vectordb.tools.NameUtils.getPathAndVersion;
import static cn.edu.tsinghua.iginx.vectordb.tools.TagKVUtils.splitFullName;

import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.BinaryValueUtils;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.vectordb.entity.Column;
import cn.edu.tsinghua.iginx.vectordb.pool.PooledMilvusClient;
import cn.edu.tsinghua.iginx.vectordb.support.PathSystem;
import com.google.gson.JsonObject;
import io.milvus.orm.iterator.QueryIterator;
import io.milvus.response.QueryResultsWrapper;
import io.milvus.v2.client.MilvusClientV2;
import io.milvus.v2.common.ConsistencyLevel;
import io.milvus.v2.common.IndexParam;
import io.milvus.v2.exception.ErrorCode;
import io.milvus.v2.exception.MilvusClientException;
import io.milvus.v2.service.collection.request.*;
import io.milvus.v2.service.collection.response.DescribeCollectionResp;
import io.milvus.v2.service.database.request.CreateDatabaseReq;
import io.milvus.v2.service.database.request.DropDatabaseReq;
import io.milvus.v2.service.index.request.CreateIndexReq;
import io.milvus.v2.service.vector.request.*;
import io.milvus.v2.service.vector.request.data.FloatVec;
import io.milvus.v2.service.vector.response.DeleteResp;
import io.milvus.v2.service.vector.response.QueryResp;
import io.milvus.v2.service.vector.response.SearchResp;
import io.milvus.v2.service.vector.response.UpsertResp;
import java.io.UnsupportedEncodingException;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 实现利用MilvusClient操作数据库的工具类 */
public class MilvusClientUtils {

  private static final Logger LOGGER = LoggerFactory.getLogger(MilvusClientUtils.class);
  private static final boolean isDummyEscape = true;

  public static List<String> listDatabase(MilvusClientV2 client) {
    List<String> list = client.listDatabases().getDatabaseNames();
    List<String> result = new ArrayList<>();
    list.forEach(
        s -> {
          if (isDummy(s) && !isDummyEscape) {
            result.add(s);
          } else {
            result.add(NameUtils.unescape(s));
          }
        });
    return result;
  }

  public static List<String> listCollections(MilvusClientV2 client, String databaseName) {
    try {
      useDatabase(client, databaseName);
    } catch (InterruptedException | UnsupportedEncodingException e) {
      return new ArrayList<>();
    }
    List<String> list = client.listCollections().getCollectionNames();
    List<String> result = new ArrayList<>();
    list.forEach(
        s -> {
          if (isDummy(databaseName) && !isDummyEscape) {
            result.add(s);
          } else {
            result.add(NameUtils.unescape(s));
          }
        });
    return result;
  }

  public static boolean isDummy(String dbName) {
    return !dbName.startsWith(DATABASE_PREFIX);
  }

  public static Map<String, DataType> getCollectionPaths(
      MilvusClientV2 client, String databaseName, String collectionName) {
    DescribeCollectionResp resp =
        client.describeCollection(
            DescribeCollectionReq.builder().collectionName(collectionName).build());
    Map<String, DataType> paths = new HashMap<>();
    Set<String> fields = new HashSet<>();
    if (isDummy(databaseName)) {
      resp.getCollectionSchema()
          .getFieldSchemaList()
          .forEach(
              fieldSchema -> {
                if (!fieldSchema.getIsPrimaryKey()
                    && !fieldSchema.getName().equals(MILVUS_VECTOR_FIELD_NAME)
                    && !BinaryFieldUtils.isInternalField(fieldSchema.getName())) {
                  paths.put(
                      PathUtils.getPathEscaped(databaseName, collectionName, fieldSchema.getName()),
                      DataTransformer.fromMilvusDataType(fieldSchema.getDataType()));
                  fields.add(fieldSchema.getName());
                }
              });

      // 处理动态字段
      if (resp.getEnableDynamicField()) {
        String filter;
        if (resp.getCollectionSchema().getField(resp.getPrimaryFieldName()).getDataType()
            == io.milvus.v2.common.DataType.VarChar) {
          filter = resp.getPrimaryFieldName() + ">=''";
        } else {
          filter = resp.getPrimaryFieldName() + ">=" + KEY_MIN_VAL;
        }
        QueryResp queryResp =
            client.query(
                QueryReq.builder()
                    .outputFields(Arrays.asList(MILVUS_DYNAMIC_FIELD_NAME))
                    .collectionName(collectionName)
                    .filter(filter)
                    .limit(MILVUS_DYNAMIC_TEST_SIZE)
                    .build());
        for (QueryResp.QueryResult result : queryResp.getQueryResults()) {
          Map<String, Object> entity = result.getEntity();
          for (String key : entity.keySet()) {
            if (!fields.contains(key) && !key.equals(resp.getPrimaryFieldName())) {
              fields.add(key);
              paths.put(
                  PathUtils.getPathEscaped(databaseName, collectionName, key),
                  DataTransformer.fromObject(entity.get(key)));
            }
          }
        }
      }

    } else {
      resp.getCollectionSchema()
          .getFieldSchemaList()
          .forEach(
              fieldSchema -> {
                if (fieldSchema.getName().equals(MILVUS_DATA_FIELD_NAME)) {
                  paths.put(
                      PathUtils.getPathEscaped(databaseName, collectionName, ""),
                      DataTransformer.fromMilvusDataType(fieldSchema.getDataType()));
                }
              });
    }
    return paths;
  }

  public static void doCreateDatabase(MilvusClientV2 client, String databaseName) {
    client.createDatabase(CreateDatabaseReq.builder().databaseName(databaseName).build());
  }

  public static void useDatabase(MilvusClientV2 client, String databaseName)
      throws InterruptedException, UnsupportedEncodingException {
    if (isDummy(databaseName) && !isDummyEscape) {
    } else {
      databaseName = NameUtils.escape(databaseName);
    }

    try {
      client.useDatabase(databaseName);
    } catch (InterruptedException e) {
      throw e;
    } catch (IllegalArgumentException e) {
      try {
        createDatabase(client, databaseName);
      } catch (MilvusClientException failure) {
        // Another insert created it in the meantime. Milvus has no error code of its own for this.
        if (!String.valueOf(failure.getMessage()).contains("database already exist")) throw failure;
      }
      client.useDatabase(databaseName);
    }
  }

  /**
   * 切换到已有的库。与 {@link #useDatabase} 不同：client 已经在该库上时不重建连接，库不存在时也不会创建。
   *
   * <p>用于一次操作中按列执行的任务。不检查库是否仍然存在，库已被删除时由后续请求报错；操作开始时仍要用 {@link #useDatabase}。
   */
  public static void switchDatabase(MilvusClientV2 client, String databaseName)
      throws InterruptedException, UnsupportedEncodingException {
    String escapedDatabaseName = NameUtils.escape(databaseName);
    if (client instanceof PooledMilvusClient
        && ((PooledMilvusClient) client).isUsing(escapedDatabaseName)) {
      return;
    }
    client.useDatabase(escapedDatabaseName);
  }

  public static void createDatabase(MilvusClientV2 client, String databaseName) {
    doCreateDatabase(client, databaseName);
  }

  public static void createCollection(
      MilvusClientV2 client,
      String databaseName,
      String collectionName,
      DataType idType,
      Set<String> fieldsToAdd,
      Map<String, DataType> fieldTypes,
      String vectorFieldName)
      throws InterruptedException, UnsupportedEncodingException {
    useDatabase(client, databaseName);
    io.milvus.v2.common.DataType milvusIdType = DataTransformer.toMilvusDataType(idType);
    CreateCollectionReq.CreateCollectionReqBuilder builder =
        CreateCollectionReq.builder()
            .idType(milvusIdType)
            .collectionName(NameUtils.escape(collectionName))
            .consistencyLevel(ConsistencyLevel.STRONG)
            .dimension(DEFAULT_DIMENSION);

    CreateCollectionReq.CollectionSchema schema =
        CreateCollectionReq.CollectionSchema.builder().enableDynamicField(true).build();
    schema.addField(
        AddFieldReq.builder()
            .fieldName(MILVUS_PRIMARY_FIELD_NAME)
            .isPrimaryKey(true)
            .dataType(milvusIdType)
            .build());
    schema.addField(
        AddFieldReq.builder()
            .fieldName(vectorFieldName)
            .dataType(io.milvus.v2.common.DataType.FloatVector)
            .dimension(DEFAULT_DIMENSION)
            .build());

    if (fieldsToAdd != null && !fieldsToAdd.isEmpty()) {
      for (String fieldName : fieldsToAdd) {
        schema.addField(
            AddFieldReq.builder()
                .fieldName(NameUtils.escape(fieldName))
                .dataType(DataTransformer.toMilvusDataType(fieldTypes.get(fieldName)))
                .build());
      }
    }

    List<IndexParam> indexes = new ArrayList<>();
    Map<String, Object> extraParams = new HashMap<>();
    extraParams.put("nlist", MILVUS_INDEX_PARAM_NLIST);
    indexes.add(
        IndexParam.builder()
            .fieldName(vectorFieldName)
            .indexType(DEFAULT_INDEX_TYPE)
            .metricType(DEFAULT_METRIC_TYPE)
            .extraParams(extraParams)
            .build());

    client.createCollection(
        builder
            .collectionSchema(schema)
            .primaryFieldName(MILVUS_PRIMARY_FIELD_NAME)
            .vectorFieldName(vectorFieldName)
            .indexParams(indexes)
            .build());
  }

  public static void createDynamicCollection(
      MilvusClientV2 client,
      String databaseName,
      String collectionName,
      DataType idType,
      Set<String> fieldsToAdd,
      Map<String, DataType> fieldTypes,
      String vectorFieldName)
      throws InterruptedException, UnsupportedEncodingException {
    useDatabase(client, databaseName);
    io.milvus.v2.common.DataType milvusIdType = DataTransformer.toMilvusDataType(idType);
    CreateCollectionReq.CreateCollectionReqBuilder builder =
        CreateCollectionReq.builder()
            .idType(milvusIdType)
            .collectionName(NameUtils.escape(collectionName))
            .consistencyLevel(ConsistencyLevel.STRONG)
            .enableDynamicField(true)
            .dimension(DEFAULT_DIMENSION);

    CreateCollectionReq.CollectionSchema schema =
        CreateCollectionReq.CollectionSchema.builder().enableDynamicField(true).build();
    schema.addField(
        AddFieldReq.builder()
            .fieldName(MILVUS_PRIMARY_FIELD_NAME)
            .isPrimaryKey(true)
            .dataType(milvusIdType)
            .build());
    schema.addField(
        AddFieldReq.builder()
            .fieldName(vectorFieldName)
            .dataType(io.milvus.v2.common.DataType.FloatVector)
            .dimension(DEFAULT_DIMENSION)
            .build());

    List<IndexParam> indexes = new ArrayList<>();
    Map<String, Object> extraParams = new HashMap<>();
    extraParams.put("nlist", MILVUS_INDEX_PARAM_NLIST);
    indexes.add(
        IndexParam.builder()
            .fieldName(vectorFieldName)
            .indexType(DEFAULT_INDEX_TYPE)
            .metricType(DEFAULT_METRIC_TYPE)
            .extraParams(extraParams)
            .build());

    client.createCollection(
        builder
            .collectionSchema(schema)
            .primaryFieldName(MILVUS_PRIMARY_FIELD_NAME)
            .vectorFieldName(vectorFieldName)
            .indexParams(indexes)
            .build());
  }

  public static void createCollection(
      MilvusClientV2 client,
      String databaseName,
      String collectionName,
      DataType idType,
      DataType fieldType,
      PathSystem pathSystem)
      throws UnsupportedEncodingException {
    doCreateCollection(client, databaseName, collectionName, idType, fieldType, pathSystem);
  }

  public static void doCreateCollection(
      MilvusClientV2 client,
      String databaseName,
      String collectionName,
      DataType idType,
      DataType fieldType,
      PathSystem pathSystem)
      throws UnsupportedEncodingException {
    String escapedCollectionName = NameUtils.escape(collectionName);
    CreateCollectionReq.CreateCollectionReqBuilder builder =
        CreateCollectionReq.builder()
            .idType(DataTransformer.toMilvusDataType(idType))
            .collectionName(escapedCollectionName)
            .consistencyLevel(ConsistencyLevel.STRONG)
            .dimension(DEFAULT_DIMENSION);

    CreateCollectionReq.CollectionSchema schema =
        CreateCollectionReq.CollectionSchema.builder().enableDynamicField(true).build();
    boolean withBinaryField = fieldType == DataType.BINARY;
    schema.addField(
        AddFieldReq.builder()
            .fieldName(MILVUS_PRIMARY_FIELD_NAME)
            .isPrimaryKey(true)
            .dataType(io.milvus.v2.common.DataType.Int64)
            .build());
    schema.addField(
        AddFieldReq.builder()
            .fieldName(MILVUS_VECTOR_FIELD_NAME)
            .dataType(io.milvus.v2.common.DataType.FloatVector)
            .dimension(DEFAULT_DIMENSION)
            .build());
    schema.addField(
        AddFieldReq.builder()
            .fieldName(MILVUS_DATA_FIELD_NAME)
            .dataType(DataTransformer.toMilvusDataType(fieldType))
            .build());
    if (withBinaryField) {
      schema.addField(
          AddFieldReq.builder()
              .fieldName(MILVUS_DATA_BIN_FIELD_NAME)
              .dataType(io.milvus.v2.common.DataType.Array)
              .elementType(io.milvus.v2.common.DataType.Int8)
              .maxCapacity(MILVUS_BINARY_MAX_BYTES)
              .build());
    }

    client.createCollection(
        builder
            .collectionSchema(schema)
            .primaryFieldName(MILVUS_PRIMARY_FIELD_NAME)
            .vectorFieldName(MILVUS_VECTOR_FIELD_NAME)
            .build());
    if (withBinaryField) {
      BinaryFieldUtils.markBinaryField(databaseName, escapedCollectionName);
    }

    PathUtils.getPathSystem(client, pathSystem)
        .addPath(PathUtils.getPathUnescaped(databaseName, collectionName, ""), false, fieldType);

    createIndex(client, escapedCollectionName);
    loadCollection(client, escapedCollectionName);
  }

  private static void createIndex(MilvusClientV2 client, String escapedCollectionName) {
    List<IndexParam> indexes = new ArrayList<>();
    Map<String, Object> extraParams = new HashMap<>();
    extraParams.put("nlist", MILVUS_INDEX_PARAM_NLIST);
    indexes.add(
        IndexParam.builder()
            .fieldName(MILVUS_VECTOR_FIELD_NAME)
            .indexType(DEFAULT_INDEX_TYPE)
            .metricType(DEFAULT_METRIC_TYPE)
            .extraParams(extraParams)
            .build());

    client.createIndex(
        CreateIndexReq.builder()
            .collectionName(escapedCollectionName)
            .indexParams(indexes)
            .build());
  }

  private static void loadCollection(MilvusClientV2 client, String escapedCollectionName) {
    client.loadCollection(
        LoadCollectionReq.builder().collectionName(escapedCollectionName).async(false).build());
  }

  /**
   * 为读取加载 collection，缺少索引时先补建。
   *
   * <p>创建新列时如果停在建索引之前，collection
   * 已经存在，再次写入会成功，但没有索引就不能加载。在这里补建，写入和正常的读取都不增加请求。重复建相同的索引不会报错，所以可以同时补建。
   *
   * <p>只补建 IGinX 自己的 collection，不修改用户已有的库。
   */
  private static void loadForQuery(
      MilvusClientV2 client, String databaseName, String escapedCollectionName) {
    try {
      loadCollection(client, escapedCollectionName);
    } catch (MilvusClientException e) {
      if (isDummy(databaseName) || e.getServerErrCode() != MILVUS_INDEX_NOT_FOUND) throw e;
      LOGGER.warn("Creating the missing index of {}.{}", databaseName, escapedCollectionName);
      createIndex(client, escapedCollectionName);
      loadCollection(client, escapedCollectionName);
    }
  }

  public static boolean addProperty(
      JsonObject row, String columnName, Object obj, DataType dataType)
      throws UnsupportedEncodingException {
    columnName = NameUtils.escape(columnName);
    boolean added = false;
    if (obj != null && dataType != null) {
      switch (dataType) {
        case BINARY:
          if (obj instanceof byte[]) {
            byte[] bytes = (byte[]) obj;
            if (!BinaryValueUtils.isText(bytes)) {
              throw new IllegalArgumentException(
                  "collection created before binary support can only store text,"
                      + " drop and recreate the column to store binary values");
            }
            row.addProperty(columnName, new String(bytes, StandardCharsets.UTF_8));
          } else {
            row.addProperty(columnName, (String) obj);
          }
          added = true;
          break;
        case BOOLEAN:
          row.addProperty(columnName, (boolean) obj);
          added = true;
          break;
        case LONG:
        case DOUBLE:
        case INTEGER:
        case FLOAT:
          row.addProperty(columnName, (Number) obj);
          added = true;
          break;
        default:
          break;
      }
    }
    return added;
  }

  public static void dropDatabase(MilvusClientV2 client, String databaseName) {
    try {
      useDatabase(client, databaseName);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted while selecting " + databaseName, e);
    } catch (UnsupportedEncodingException e) {
      throw new IllegalArgumentException("Cannot encode database name " + databaseName, e);
    }
    List<String> collections = client.listCollections().getCollectionNames();
    for (String collectionName : collections) {
      client.dropCollection(DropCollectionReq.builder().collectionName(collectionName).build());
    }
    client.dropDatabase(DropDatabaseReq.builder().databaseName(databaseName).build());
    BinaryFieldUtils.invalidateDatabase(databaseName);
  }

  public static boolean dropCollection(
      MilvusClientV2 client, String databaseName, String collectionName, Set<String> fields)
      throws UnsupportedEncodingException, InterruptedException {
    switchDatabase(client, databaseName);

    if (!client.hasCollection(
        HasCollectionReq.builder().collectionName(NameUtils.escape(collectionName)).build())) {
      return false;
    }

    client.dropCollection(
        DropCollectionReq.builder().collectionName(NameUtils.escape(collectionName)).build());
    BinaryFieldUtils.invalidate(databaseName, NameUtils.escape(collectionName));
    return true;
  }

  /**
   * 返回collection名称及与之对应的字段列表 key:collectionName, value:fieldName 未转义,带TagKV
   *
   * @param client
   * @param paths
   * @param tagFilter
   * @return
   */
  public static Map<String, Set<String>> determinePaths(
      MilvusClientV2 client,
      List<String> paths,
      TagFilter tagFilter,
      boolean isDummy,
      PathSystem pathSystem)
      throws UnsupportedEncodingException {
    Set<String> pathSet = new HashSet<>();
    List<String> patterns = paths;
    if (isDummy) {
      patterns = recreateDummyPattern(paths);
    }
    for (String path : patterns) {
      for (String p : PathUtils.getPathSystem(client, pathSystem).findPaths(path, null)) {
        Pair<String, Map<String, String>> columnToTags = splitFullName(getPathAndVersion(p).getK());
        if (tagFilter != null
            && !cn.edu.tsinghua.iginx.engine.physical.storage.utils.TagKVUtils.match(
                columnToTags.getV(), tagFilter)) {
          continue;
        }
        cn.edu.tsinghua.iginx.engine.physical.storage.domain.Column c =
            PathUtils.getPathSystem(client, pathSystem).getColumn(p);
        if (isDummy && c != null && c.isDummy()) {
          pathSet.add(p);
        } else {
          pathSet.add(p);
        }
      }
    }

    Map<String, Set<String>> collectionToFields = new HashMap<>();
    for (String path : pathSet) {
      if (isDummy) {
        String collectionName = path.substring(0, path.lastIndexOf("."));
        String fieldName = path.substring(path.lastIndexOf(".") + 1);
        collectionToFields.computeIfAbsent(collectionName, k -> new HashSet<>()).add(fieldName);
      } else {
        collectionToFields.computeIfAbsent(path, k -> new HashSet<>()).add(MILVUS_DATA_FIELD_NAME);
      }
    }
    return collectionToFields;
  }

  public static List<String> recreateDummyPattern(List<String> patterns) {
    List<String> newPatterns = new ArrayList<>();
    for (String pattern : patterns) {
      if (pattern.endsWith("*")) {
        newPatterns.add(pattern);
        continue;
      }
      String[] splits = pattern.split("\\.");
      if (splits.length > 2) {
        newPatterns.add(pattern.substring(0, pattern.lastIndexOf(".")) + ".*");
      } else {
        newPatterns.add(pattern);
      }
    }
    return newPatterns;
  }

  public static long deleteByRange(
      MilvusClientV2 client,
      String databaseName,
      String collectionName,
      KeyRange keyRange,
      PathSystem pathSystem)
      throws UnsupportedEncodingException, InterruptedException {
    switchDatabase(client, databaseName);
    if (!client.hasCollection(
        HasCollectionReq.builder().collectionName(NameUtils.escape(collectionName)).build())) {
      throw new IllegalStateException(
          "Missing Milvus deletion target " + databaseName + "." + collectionName);
    }
    DeleteResp delete =
        client.delete(
            DeleteReq.builder()
                .collectionName(NameUtils.escape(collectionName))
                .filter(
                    keyRange.getActualBeginKey()
                        + " <= "
                        + MILVUS_PRIMARY_FIELD_NAME
                        + " <= "
                        + keyRange.getActualEndKey())
                .build());

    return delete.getDeleteCnt();
  }

  static void ensureLoaded(
      String database, String collection, BooleanSupplier loaded, Runnable load) {
    if (loaded.getAsBoolean()) return;
    try {
      load.run();
    } catch (MilvusClientException e) {
      // SDK 2.4.7 reports its synchronous polling timeout as SERVER_ERROR. The server
      // may have finished loading in the meantime. Never retry arbitrary server errors.
      if (e.getErrorCode() != ErrorCode.TIMEOUT
          && !(e.getErrorCode() == ErrorCode.SERVER_ERROR
              && "Load collection timeout".equals(e.getMessage()))) throw e;
      if (loaded.getAsBoolean()) return;
      LOGGER.warn("Retrying timed-out Milvus collection load for {}.{}", database, collection);
      load.run();
    }
  }

  public static List<Column> query(
      MilvusClientV2 client,
      String databaseName,
      String collectionName,
      List<String> fields,
      Filter filter,
      List<String> patterns,
      PathSystem pathSystem,
      int topK)
      throws InterruptedException, UnsupportedEncodingException {
    String collectionNameEscaped;
    if (isDummy(databaseName) && !isDummyEscape) {
      collectionNameEscaped = collectionName;
    } else {
      collectionNameEscaped = NameUtils.escape(collectionName);
    }

    switchDatabase(client, databaseName);

    GetLoadStateReq state = GetLoadStateReq.builder().collectionName(collectionNameEscaped).build();
    try {
      ensureLoaded(
          databaseName,
          collectionName,
          () -> client.getLoadState(state),
          () -> loadForQuery(client, databaseName, collectionNameEscaped));
    } catch (RuntimeException e) {
      throw new IllegalStateException(
          "Cannot load Milvus collection "
              + databaseName
              + "."
              + collectionName
              + ": "
              + e.getMessage(),
          e);
    }

    String primaryFieldName = MILVUS_PRIMARY_FIELD_NAME;
    DescribeCollectionResp describeCollectionResp = null;
    Set<String> deletedFields = new HashSet<>();
    if (isDummy(databaseName)) {
      describeCollectionResp =
          client.describeCollection(
              DescribeCollectionReq.builder().collectionName(collectionNameEscaped).build());

      primaryFieldName = describeCollectionResp.getPrimaryFieldName();
    }

    List<String> fieldsEscaped = escapeList(fields, databaseName);
    if (isDummy(databaseName)
        && describeCollectionResp != null
        && describeCollectionResp.getEnableDynamicField()) {
      fieldsEscaped.add(MILVUS_DYNAMIC_FIELD_NAME);
    }
    boolean withBinaryField =
        !isDummy(databaseName)
            && collectionName.endsWith("[[" + DataType.BINARY + "]]")
            && BinaryFieldUtils.hasBinaryField(client, databaseName, collectionNameEscaped);
    if (withBinaryField) {
      fieldsEscaped.add(MILVUS_DATA_BIN_FIELD_NAME);
    }
    String expr;
    Map<String, DataType> pathToDataType = new HashMap<>();

    Map<String, Map<Long, Object>> pathToMap =
        vectorSearch(
            client,
            databaseName,
            collectionName,
            patterns,
            pathSystem,
            primaryFieldName,
            fieldsEscaped,
            deletedFields,
            describeCollectionResp,
            pathToDataType,
            filter,
            topK);

    if (pathToMap == null) {
      if (describeCollectionResp != null
          && describeCollectionResp.getCollectionSchema().getField(primaryFieldName).getDataType()
              == io.milvus.v2.common.DataType.VarChar) {
        // String IDs are hashed into row keys by the client.
        expr = primaryFieldName + ">=''";
      } else {
        expr = FilterUtils.numericKeyFilter(primaryFieldName, filter);
      }

      QueryIteratorReq.QueryIteratorReqBuilder queryIteratorReqBuilder =
          buildQueryIteratorReq(databaseName, collectionNameEscaped, expr, fieldsEscaped);
      pathToMap =
          iteratorQuery(
              client,
              databaseName,
              collectionName,
              patterns,
              pathSystem,
              primaryFieldName,
              fieldsEscaped,
              deletedFields,
              queryIteratorReqBuilder,
              pathToDataType,
              withBinaryField);
    }

    for (String field : fields) {
      String path = PathUtils.getPathUnescaped(databaseName, collectionName, field);
      if (!pathToMap.containsKey(path)) {
        pathToMap.put(path, new HashMap<>());
      }
    }

    List<Column> columns = new ArrayList<>();
    for (Map.Entry<String, Map<Long, Object>> entry : pathToMap.entrySet()) {
      DataType type = pathToDataType.get(entry.getKey());
      if (type == null) {
        if (PathUtils.getPathSystem(client, pathSystem).getColumn(entry.getKey()) != null) {
          type = pathSystem.getColumn(entry.getKey()).getDataType();
        } else {
          type = DataTransformer.fromObject(entry.getValue().values().iterator().next());
        }
      }

      Column column =
          new Column(
              entry.getKey().replaceAll("\\[\\[[a-zA-Z0-9]+\\]\\]", ""), type, entry.getValue());
      columns.add(column);
    }
    return columns;
  }

  public static Map<String, Map<Long, Object>> vectorSearch(
      MilvusClientV2 client,
      String databaseName,
      String collectionName,
      List<String> patterns,
      PathSystem pathSystem,
      String primaryFieldName,
      List<String> fieldsEscaped,
      Set<String> deletedFields,
      DescribeCollectionResp describeCollectionResp,
      Map<String, DataType> pathToDataType,
      Filter filter,
      int topK)
      throws UnsupportedEncodingException {
    String collectionNameEscaped;
    if (isDummy(databaseName) && !isDummyEscape) {
      collectionNameEscaped = collectionName;
    } else {
      collectionNameEscaped = NameUtils.escape(collectionName);
    }

    if (isDummy(databaseName) && describeCollectionResp != null && filter != null) {
      List<String> vectorFields = describeCollectionResp.getVectorFieldNames();
      Set<String> vectorFieldsSet = new HashSet<>();
      for (String field : vectorFields) {
        vectorFieldsSet.add(
            PathUtils.getPathUnescaped(databaseName, collectionName, NameUtils.unescape(field)));
      }
      if (filter.getType().equals(FilterType.And)) {
        List<Filter> andChildren = ((AndFilter) filter).getChildren();
        for (Filter child : andChildren) {
          if (child.getType().equals(FilterType.Value)) {
            ValueFilter valueFilter = (ValueFilter) child;
            if (vectorFieldsSet.contains(valueFilter.getPath())) {
              String value = valueFilter.getValue().getAsString();
              if (value == null) {
                continue;
              }
              FloatVec queryVector = new FloatVec(JsonUtils.stringToArray(value));
              String keyFilter =
                  describeCollectionResp
                              .getCollectionSchema()
                              .getField(primaryFieldName)
                              .getDataType()
                          == io.milvus.v2.common.DataType.VarChar
                      ? ""
                      : FilterUtils.numericKeyFilter(primaryFieldName, filter);
              SearchReq searchReq =
                  SearchReq.builder()
                      .collectionName(collectionNameEscaped)
                      .filter(keyFilter)
                      .data(Collections.singletonList(queryVector))
                      .outputFields(fieldsEscaped)
                      .topK(topK)
                      .build();
              SearchResp searchResp = client.search(searchReq);
              String vectorField =
                  valueFilter
                      .getPath()
                      .substring(
                          valueFilter.getPath().indexOf(collectionName)
                              + collectionName.length()
                              + 1);

              Map<String, Map<Long, Object>> pathToMap = new HashMap<>();
              if (searchResp != null
                  && searchResp.getSearchResults() != null
                  && searchResp.getSearchResults().size() > 0) {
                List<SearchResp.SearchResult> searchResults = searchResp.getSearchResults().get(0);

                Set<String> matchedKeys = new HashSet<>();
                Set<String> notMatchedKeys = new HashSet<>();

                for (SearchResp.SearchResult searchResult : searchResults) {
                  Map<String, Object> entity = searchResult.getEntity();
                  if (!value.equals(
                      objToDeterminedType(
                          entity.get(NameUtils.escape(vectorField)), DataType.BINARY))) {
                    break;
                  }
                  for (String key : entity.keySet()) {
                    if (key.equals(primaryFieldName) || key.equals(MILVUS_DYNAMIC_FIELD_NAME)) {
                      continue;
                    }
                    if (deletedFields.contains(NameUtils.unescape(key))) {
                      continue;
                    }

                    String path;
                    if (isDummy(databaseName) && !isDummyEscape) {
                      path = PathUtils.getPathUnescaped(databaseName, collectionName, key);
                    } else {
                      path =
                          PathUtils.getPathUnescaped(
                              databaseName, collectionName, NameUtils.unescape(key));
                    }

                    if (isDummy(databaseName) && patterns != null) {
                      if (matchedKeys.contains(key)) {
                      } else if (notMatchedKeys.contains(key)) {
                        continue;
                      } else {
                        if (PathUtils.match(path, patterns)) {
                          matchedKeys.add(key);
                        } else {
                          notMatchedKeys.add(key);
                          continue;
                        }
                      }
                    }

                    long keyValue;
                    if (searchResult.getId() instanceof String) {
                      keyValue = stringToKey((String) searchResult.getId());
                    } else {
                      keyValue = (Long) searchResult.getId();
                    }

                    DataType type = pathToDataType.get(path);
                    if (type == null) {
                      if (PathUtils.getPathSystem(client, pathSystem).getColumn(path) != null) {
                        type = pathSystem.getColumn(path).getDataType();
                      } else {
                        type = DataTransformer.fromObject(entity.get(key));
                      }
                      pathToDataType.put(path, type);
                    }
                    pathToMap
                        .computeIfAbsent(path, k -> new HashMap<>())
                        .put(keyValue, objToDeterminedType(entity.get(key), type));
                  }
                }
              }
              return pathToMap;
            }
          }
        }
      }
    }
    return null;
  }

  public static List<String> escapeList(List<String> list, String databaseName) {
    if (isDummy(databaseName) && !isDummyEscape) {
      return list;
    } else {
      List<String> result = new ArrayList<>();
      for (String s : list) {
        try {
          result.add(NameUtils.escape(s));
        } catch (UnsupportedEncodingException e) {
        }
      }
      return result;
    }
  }

  private static QueryIteratorReq.QueryIteratorReqBuilder buildQueryIteratorReq(
      String databaseName, String collectionNameEscaped, String expr, List<String> fieldsEscaped) {
    QueryIteratorReq.QueryIteratorReqBuilder queryIteratorReqBuilder =
        QueryIteratorReq.builder().collectionName(collectionNameEscaped);
    queryIteratorReqBuilder
        .expr(expr)
        .outputFields(fieldsEscaped)
        .consistencyLevel(ConsistencyLevel.STRONG)
        .batchSize(MILVUS_BATCH_SIZE);
    return queryIteratorReqBuilder;
  }

  public static QueryReq.QueryReqBuilder buildQueryReq(
      String databaseName, String collectionNameEscaped, String expr, List<String> fieldsEscaped) {
    QueryReq.QueryReqBuilder queryReqBuilder =
        QueryReq.builder().collectionName(collectionNameEscaped);
    queryReqBuilder.filter(expr);
    if (!isDummy(databaseName)) {
      queryReqBuilder.outputFields(fieldsEscaped);
    }
    queryReqBuilder.consistencyLevel(ConsistencyLevel.STRONG);
    return queryReqBuilder;
  }

  public static long stringToKey(String key) {
    int hashCode = key.hashCode();
    return Integer.toUnsignedLong(hashCode);
  }

  private static Map<String, Map<Long, Object>> iteratorQuery(
      MilvusClientV2 client,
      String databaseName,
      String collectionName,
      List<String> patterns,
      PathSystem pathSystem,
      String primaryFieldName,
      List<String> fieldsEscaped,
      Set<String> deletedFields,
      QueryIteratorReq.QueryIteratorReqBuilder queryIteratorReqBuilder,
      Map<String, DataType> pathToDataType,
      boolean withBinaryField)
      throws UnsupportedEncodingException {
    Map<String, Map<Long, Object>> pathToMap = new HashMap<>();
    QueryIterator iterator = client.queryIterator(queryIteratorReqBuilder.build());

    try {
      Set<String> matchedKeys = new HashSet<>();
      Set<String> notMatchedKeys = new HashSet<>();

      List<QueryResultsWrapper.RowRecord> list = iterator.next();
      Set<String> fieldSet = new HashSet<>();
      fieldSet.addAll(fieldsEscaped);

      while (list != null && list.size() > 0) {
        long l = System.currentTimeMillis();
        for (QueryResultsWrapper.RowRecord queryResult : list) {
          Map<String, Object> entity = queryResult.getFieldValues();

          for (String key : entity.keySet()) {
            if (key.equals(primaryFieldName)) {
              continue;
            }
            if (withBinaryField && BinaryFieldUtils.isInternalField(key)) {
              continue;
            }
            if (deletedFields.contains(NameUtils.unescape(key))) {
              continue;
            }

            String path;
            if (isDummy(databaseName) && !isDummyEscape) {
              path = PathUtils.getPathUnescaped(databaseName, collectionName, key);
            } else {
              path =
                  PathUtils.getPathUnescaped(databaseName, collectionName, NameUtils.unescape(key));
            }

            if (isDummy(databaseName) && patterns != null) {
              if (matchedKeys.contains(key)) {
              } else if (notMatchedKeys.contains(key)) {
                continue;
              } else {
                if (PathUtils.match(path, patterns)) {
                  matchedKeys.add(key);
                } else {
                  notMatchedKeys.add(key);
                  continue;
                }
              }
            }

            long keyValue;
            if (entity.get(primaryFieldName) instanceof String) {
              keyValue = stringToKey((String) entity.get(primaryFieldName));
            } else {
              keyValue = (Long) entity.get(primaryFieldName);
            }

            DataType type = pathToDataType.get(path);
            if (type == null) {
              if (PathUtils.getPathSystem(client, pathSystem).getColumn(path) != null) {
                type = pathSystem.getColumn(path).getDataType();
              } else {
                type = DataTransformer.fromObject(entity.get(key));
              }
              pathToDataType.put(path, type);
            }

            Object value =
                withBinaryField && key.equals(MILVUS_DATA_FIELD_NAME)
                    ? BinaryFieldUtils.readBinaryValue(entity)
                    : objToDeterminedType(entity.get(key), type);
            pathToMap.computeIfAbsent(path, k -> new HashMap<>()).put(keyValue, value);
          }
        }
        if (list.size() < MILVUS_BATCH_SIZE) {
          break;
        }
        list = iterator.next();
      }
    } finally {
      // Empty results, exact batch multiples and exceptions must also release
      // the SDK iterator cache; they do not pass through the short-batch branch.
      iterator.close();
    }
    return pathToMap;
  }

  public static long upsert(MilvusClientV2 client, String collectionName, List<JsonObject> data)
      throws UnsupportedEncodingException {
    UpsertResp resp =
        client.upsert(
            UpsertReq.builder()
                .collectionName(NameUtils.escape(collectionName))
                .data(data)
                .build());
    return resp.getUpsertCnt();
  }
}
