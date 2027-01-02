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
package cn.edu.tsinghua.iginx.integration.func;

import static cn.edu.tsinghua.iginx.vectordb.tools.Constants.*;
import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.exception.SessionException;
import cn.edu.tsinghua.iginx.integration.controller.Controller;
import cn.edu.tsinghua.iginx.integration.tool.ConfLoader;
import cn.edu.tsinghua.iginx.integration.tool.DBConf;
import cn.edu.tsinghua.iginx.session.Session;
import cn.edu.tsinghua.iginx.session.SessionExecuteSqlResult;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.vectordb.tools.NameUtils;
import cn.edu.tsinghua.iginx.vectordb.tools.PathUtils;
import io.milvus.v2.client.ConnectConfig;
import io.milvus.v2.client.MilvusClientV2;
import io.milvus.v2.common.ConsistencyLevel;
import io.milvus.v2.common.IndexParam;
import io.milvus.v2.service.collection.request.AddFieldReq;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import io.milvus.v2.service.collection.request.DropCollectionReq;
import io.milvus.v2.service.collection.request.LoadCollectionReq;
import io.milvus.v2.service.index.request.CreateIndexReq;
import io.milvus.v2.service.vector.request.QueryReq;
import io.milvus.v2.service.vector.response.QueryResp;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 同一个 BINARY 列里既有字符串又有任意字节（非 UTF-8）时，各数据源的写入、读取、过滤、聚合、查列信息和删除是否都正确。 */
public class BinaryMixedIT {

  private static final Logger LOGGER = LoggerFactory.getLogger(BinaryMixedIT.class);

  private static final List<String> RELATIONAL_ENGINES =
      Arrays.asList("PostgreSQL", "MySQL", "OceanBase", "Dameng", "Oracle");

  private static final String S = "binmix.d.s";

  private static final String T = "binmix.d.t";

  private static final String N = "binmix.d.n";

  private static final String G = "binmix.d.g";

  private static Session session;

  private final String engine;

  private final boolean isAbleToDelete;

  private final boolean isAbleToClearData;

  /** 按当前写入的数据，查询 s、t 两列应该得到的结果 */
  private final Map<Long, byte[]> expectedS = new TreeMap<>();

  private final Map<Long, byte[]> expectedT = new TreeMap<>();

  public BinaryMixedIT() {
    ConfLoader conf = new ConfLoader(Controller.CONFIG_FILE);
    engine = conf.getStorageType(true);
    DBConf dbConf = conf.loadDBConf(conf.getStorageType());
    isAbleToDelete = dbConf.getEnumValue(DBConf.DBConfType.isAbleToDelete);
    isAbleToClearData = dbConf.getEnumValue(DBConf.DBConfType.isAbleToClearData);
  }

  @BeforeAll
  public static void setUp() throws SessionException {
    session = new Session("127.0.0.1", 6888, "root", "root");
    session.openSession();
  }

  @AfterAll
  public static void tearDown() throws SessionException {
    session.closeSession();
  }

  @BeforeEach
  public void insertData() throws SessionException {
    Assumptions.assumeTrue(isAbleToClearData);
    Controller.clearData(session);

    List<byte[]> initial =
        Arrays.asList(
            str("hello"),
            str("中文"),
            str("a\nb"),
            str("a\rb"),
            str("a\r\nb"),
            str("__iginx_b64__:abc"),
            emptyStringSupported() ? str("") : str("e"),
            bytes(0x80, 0x81, 0xff),
            bytes('a', 0, 'b'),
            str("first"),
            str("x"));
    long[] keys = new long[initial.size()];
    Object[] sValues = new Object[initial.size()];
    Object[] tValues = new Object[initial.size()];
    Object[] nValues = new Object[initial.size()];
    for (int i = 0; i < initial.size(); i++) {
      keys[i] = i + 1;
      sValues[i] = initial.get(i);
      nValues[i] = (long) (i + 1);
      expectedS.put(keys[i], initial.get(i));
    }
    tValues[0] = str("hello");
    tValues[1] = str("zzz");
    tValues[7] = bytes(0x80, 0x81, 0xff);
    // s 是字符串、t 是二进制。InfluxDB 把二进制存成“前缀 + base64”，若直接按字符串比较，两者的大小关系和按字节比较相反
    tValues[9] = bytes(0x80);
    for (int i = 0; i < tValues.length; i++) {
      if (tValues[i] != null) {
        expectedT.put(keys[i], (byte[]) tValues[i]);
      }
    }
    session.insertColumnRecords(
        Arrays.asList(S, T, N),
        keys,
        new Object[] {sValues, tValues, nValues},
        Arrays.asList(DataType.BINARY, DataType.BINARY, DataType.LONG));

    // 同一个 key 依次覆盖为字符串、二进制、字符串，以及字符串覆盖为二进制
    insertRow(S, 10, bytes(0xfe, 0x01));
    insertRow(S, 11, bytes(0xc3));
    insertRow(S, 10, str("last"));
    expectedS.put(10L, str("last"));
    expectedS.put(11L, bytes(0xc3));
  }

  @AfterEach
  public void clearData() {
    if (isAbleToClearData) {
      Controller.clearData(session);
    }
  }

  @Test
  public void testReadBack() throws SessionException {
    SessionExecuteSqlResult result = session.executeSql("SELECT s, t, n FROM binmix.d;");
    int sIndex = result.getPaths().indexOf(S);
    int tIndex = result.getPaths().indexOf(T);
    assertEquals(DataType.BINARY, result.getDataTypeList().get(sIndex));
    assertEquals(DataType.BINARY, result.getDataTypeList().get(tIndex));
    assertColumn(expectedS, result, S);
    assertColumn(expectedT, result, T);
  }

  @Test
  public void testFilter() throws SessionException {
    assertFilter("s = 'hello'", v -> Arrays.equals(v, str("hello")));
    assertFilter("s != 'hello'", v -> !Arrays.equals(v, str("hello")));
    assertFilter(
        "s IN ('hello', '中文')", v -> Arrays.equals(v, str("hello")) || Arrays.equals(v, str("中文")));
    assertFilter(
        "s NOT IN ('hello', 'last')",
        v -> !Arrays.equals(v, str("hello")) && !Arrays.equals(v, str("last")));
    assertFilter("s < 'b'", v -> compare(v, str("b")) < 0);
    assertFilter("s >= 'hello'", v -> compare(v, str("hello")) >= 0);
    assertFilter("s LIKE 'h.*'", v -> like(v, "h.*"));
    assertFilter("s NOT LIKE 'h.*'", v -> !like(v, "h.*"));
    assertFilter(
        "NOT (s = 'hello' OR s < 'b')",
        v -> !(Arrays.equals(v, str("hello")) || compare(v, str("b")) < 0));
    assertFilter(
        "s > 'a' AND (s < 'b' OR s = 'last')",
        v ->
            compare(v, str("a")) > 0
                && (compare(v, str("b")) < 0 || Arrays.equals(v, str("last"))));

    Set<Long> expected =
        expectedS.entrySet().stream()
            .filter(e -> expectedT.containsKey(e.getKey()))
            .filter(e -> Arrays.equals(e.getValue(), expectedT.get(e.getKey())))
            .map(Map.Entry::getKey)
            .collect(Collectors.toSet());
    assertEquals(expected, queryKeys("SELECT s FROM binmix.d WHERE s = t;", S));
    assertPathFilter("s < t", c -> c < 0);
    assertPathFilter("s > t", c -> c > 0);

    // InfluxDB 会把含换行的字符串和空串也编码成“前缀 + base64”，这类常量不能和库中的明文按字符串比较
    assertFilter("s < 'a\nb'", v -> compare(v, str("a\nb")) < 0);
    assertFilter("s >= 'a\nb'", v -> compare(v, str("a\nb")) >= 0);
    if (emptyStringSupported()) {
      assertFilter("s > ''", v -> v.length > 0);
    }

    expected = new HashSet<>();
    for (Map.Entry<Long, byte[]> entry : expectedS.entrySet()) {
      byte[] t = expectedT.get(entry.getKey());
      if (Arrays.equals(entry.getValue(), str("zzz"))
          || (t != null && Arrays.equals(t, str("zzz")))) {
        expected.add(entry.getKey());
      }
    }
    String sql = "SELECT s, t FROM binmix.d WHERE s = 'zzz' OR t = 'zzz';";
    long[] keys = session.executeSql(sql).getKeys();
    Set<Long> actual = new HashSet<>();
    if (keys != null) {
      Arrays.stream(keys).forEach(actual::add);
    }
    assertEquals(expected, actual, sql);
  }

  @Test
  public void testAggregate() throws SessionException {
    assertAggregate("", expectedS.values());
    assertAggregate(
        " WHERE s != 'hello'",
        expectedS.values().stream()
            .filter(v -> !Arrays.equals(v, str("hello")))
            .collect(Collectors.toList()));

    // 仅 WHERE 列 s 可能有影子列、聚合列 n 是普通 LONG：关系库应关闭聚合下推，结果仍与内存语义一致
    long expectedCount =
        expectedS.entrySet().stream()
            .filter(e -> !Arrays.equals(e.getValue(), str("hello")))
            .count();
    String sql = "SELECT COUNT(n) FROM binmix.d WHERE s != 'hello';";
    SessionExecuteSqlResult result = session.executeSql(sql);
    assertEquals(expectedCount, ((Number) result.getValues().get(0).get(0)).longValue(), sql);
  }

  @Test
  public void testShowColumnsAndTags() throws SessionException {
    Map<String, String> tags = Collections.singletonMap("k", "v");
    session.insertRowRecords(
        Collections.singletonList(G),
        new long[] {1, 2},
        new Object[] {new Object[] {str("tagged")}, new Object[] {bytes(0x80, 0x00)}},
        Collections.singletonList(DataType.BINARY),
        Collections.singletonList(tags));

    SessionExecuteSqlResult result = session.executeSql("SELECT g FROM binmix.d;");
    assertEquals(1, result.getPaths().size());
    String taggedPath = result.getPaths().get(0);
    assertTrue(taggedPath.startsWith(G), taggedPath);
    Map<Long, byte[]> expected = new TreeMap<>();
    expected.put(1L, str("tagged"));
    expected.put(2L, bytes(0x80, 0x00));
    assertColumn(expected, result, taggedPath);

    result = session.executeSql("SHOW COLUMNS binmix.*;");
    List<String> paths = result.getPaths();
    for (int i = 0; i < paths.size(); i++) {
      String path = paths.get(i);
      assertFalse(path.contains("$bin"), path);
      assertFalse(path.contains("VECTORDB"), path);
      if (!path.startsWith(N)) {
        assertEquals(DataType.BINARY, result.getDataTypeList().get(i), path);
      }
    }
    assertEquals(4, paths.size(), paths.toString());
  }

  @Test
  public void testDelete() throws SessionException {
    Assumptions.assumeTrue(isAbleToDelete);
    session.executeSql("DELETE FROM binmix.d.s WHERE key >= 8 AND key < 10;");
    expectedS.remove(8L);
    expectedS.remove(9L);
    assertColumn(expectedS, session.executeSql("SELECT s FROM binmix.d;"), S);

    session.executeSql("DELETE COLUMNS binmix.d.s;");
    SessionExecuteSqlResult result = session.executeSql("SHOW COLUMNS binmix.d.s;");
    assertTrue(result.getPaths() == null || result.getPaths().isEmpty());
    assertEquals(Collections.emptySet(), queryKeys("SELECT s FROM binmix.d WHERE key < 100;", S));

    insertRow(S, 1, bytes(0x80));
    Map<Long, byte[]> expected = Collections.singletonMap(1L, bytes(0x80));
    assertColumn(expected, session.executeSql("SELECT s FROM binmix.d;"), S);
  }

  /** 关系库：先写一个很宽的列把表撑满，使之后补建的影子列（$bin）落到另一张物理表，再验证覆盖写入和不带过滤的查询 */
  @Test
  public void testRelationalShadowAcrossTables() throws SessionException {
    Assumptions.assumeTrue(RELATIONAL_ENGINES.contains(engine));
    String path = "binmix.x.s";
    insertRow(path, 1, str("old"));
    insertRow(path, 2, str("keep"));

    int fillerCount = 1000;
    List<String> fillerPaths = new ArrayList<>();
    List<DataType> fillerTypes = new ArrayList<>();
    Object[] fillerValues = new Object[fillerCount];
    for (int i = 0; i < fillerCount; i++) {
      fillerPaths.add(String.format("binmix.x.f%04d", i));
      fillerTypes.add(DataType.BINARY);
      fillerValues[i] = str("v");
    }
    session.insertRowRecords(
        fillerPaths, new long[] {1}, new Object[] {fillerValues}, fillerTypes, null);

    Map<Long, byte[]> expected = new TreeMap<>();
    expected.put(1L, bytes(0x80, 0x00, 0xff));
    expected.put(2L, str("keep"));
    insertRow(path, 1, expected.get(1L));
    assertColumn(expected, session.executeSql("SELECT s FROM binmix.x;"), path);

    expected.put(1L, str("new"));
    insertRow(path, 1, expected.get(1L));
    assertColumn(expected, session.executeSql("SELECT s FROM binmix.x;"), path);

    expected.put(2L, bytes(0xc0));
    session.insertColumnRecords(
        Collections.singletonList(path),
        new long[] {2},
        new Object[] {new Object[] {expected.get(2L)}},
        Collections.singletonList(DataType.BINARY));
    assertColumn(expected, session.executeSql("SELECT s FROM binmix.x;"), path);
  }

  @Test
  public void testRelationalColumnNameLimit() {
    Assumptions.assumeTrue(RELATIONAL_ENGINES.contains(engine));
    StringBuilder longName = new StringBuilder("binmix.l.");
    for (int i = 0; i < 125; i++) {
      longName.append('c');
    }
    assertInsertFails(longName.toString(), bytes(0x80));
    assertInsertFails("binmix.l.reserved$bin", str("text"));
    try {
      session.insertRowRecords(
          Collections.singletonList("binmix.l.tagged$bin"),
          new long[] {1},
          new Object[] {new Object[] {str("text")}},
          Collections.singletonList(DataType.BINARY),
          Collections.singletonList(Collections.singletonMap("k", "v")));
      fail("insert into binmix.l.tagged$bin with tags should fail");
    } catch (SessionException e) {
      LOGGER.info("insert with tags failed as expected: {}", e.getMessage());
    }
  }

  @Test
  public void testLargeBinaryOnOracleAndDameng() throws SessionException {
    Assumptions.assumeTrue(engine.equals("Oracle") || engine.equals("Dameng"));
    byte[] large = new byte[5000];
    for (int i = 0; i < large.length; i++) {
      large[i] = (byte) (0x80 | (i % 128));
    }
    insertRow(S, 100, large);
    expectedS.put(100L, large);
    assertColumn(expectedS, session.executeSql("SELECT s FROM binmix.d;"), S);
  }

  @Test
  public void testVectorDBBinaryLimit() throws SessionException {
    Assumptions.assumeTrue(engine.equals("VectorDB"));
    byte[] one = bytes(0x80);
    byte[] max = new byte[4096];
    for (int i = 0; i < max.length - 1; i++) {
      max[i] = (byte) (0x80 + i % 64);
    }
    insertRow(S, 100, one);
    insertRow(S, 101, max);
    expectedS.put(100L, one);
    expectedS.put(101L, max);
    assertColumn(expectedS, session.executeSql("SELECT s FROM binmix.d;"), S);

    assertInsertFails(S, new byte[4097]);
  }

  @Test
  public void testVectorDBBatches() throws SessionException {
    Assumptions.assumeTrue(engine.equals("VectorDB"));
    int rows = 12000;
    long[] keys = new long[rows];
    Object[] binaryValues = new Object[rows];
    Object[] longValues = new Object[rows];
    Map<Long, byte[]> expected = new TreeMap<>();
    for (int i = 0; i < rows; i++) {
      keys[i] = i;
      byte[] value = i % 2 == 0 ? bytes(0x80, i & 0xff, (i >> 8) & 0xff) : str("row" + i);
      binaryValues[i] = value;
      longValues[i] = (long) i;
      expected.put((long) i, value);
    }
    session.insertColumnRecords(
        Arrays.asList("binmix.v.b", "binmix.v.l"),
        keys,
        new Object[] {binaryValues, longValues},
        Arrays.asList(DataType.BINARY, DataType.LONG));
    SessionExecuteSqlResult result = session.executeSql("SELECT b, l FROM binmix.v;");
    assertEquals(rows, result.getKeys().length);
    assertColumn(expected, result, "binmix.v.b");

    Controller.clearData(session);
    int largeRows = 2000;
    long[] largeKeys = new long[largeRows];
    Object[] largeValues = new Object[largeRows];
    Map<Long, byte[]> expectedLarge = new TreeMap<>();
    for (int i = 0; i < largeRows; i++) {
      byte[] value = new byte[4096];
      Arrays.fill(value, (byte) 0xFF);
      value[0] = (byte) i;
      value[1] = (byte) (i >> 8);
      largeKeys[i] = i;
      largeValues[i] = value;
      expectedLarge.put((long) i, value);
    }
    session.insertColumnRecords(
        Collections.singletonList("binmix.v.b"),
        largeKeys,
        new Object[] {largeValues},
        Collections.singletonList(DataType.BINARY));
    assertColumn(expectedLarge, session.executeSql("SELECT b FROM binmix.v;"), "binmix.v.b");
  }

  /**
   * Milvus：升级前建的 collection 没有 Int8 数组字段，只能继续存字符串；别的节点按旧 schema 重建 collection
   * 后，本节点写入失败时要清掉“有数组字段”的缓存
   */
  @Test
  public void testVectorDBLegacyCollection() throws Exception {
    Assumptions.assumeTrue(engine.equals("VectorDB"));
    String path = "binmix.legacy.s";
    insertRow(path, 1, str("seed"));

    Pair<String, String> collectionAndField =
        PathUtils.getCollectionAndFieldByPath(path, new HashMap<>(), false);
    String collection =
        NameUtils.escape(
            collectionAndField.getK()
                + "."
                + collectionAndField.getV()
                + "[["
                + DataType.BINARY
                + "]]");
    MilvusClientV2 client = new MilvusClientV2(milvusConnectConfig());
    try {
      useDatabaseContaining(client, collection);
      client.dropCollection(DropCollectionReq.builder().collectionName(collection).build());
      createLegacyCollection(client, collection);

      try {
        insertRow(path, 2, str("text"));
      } catch (SessionException e) {
        LOGGER.info("first insert after schema change failed as expected: {}", e.getMessage());
        insertRow(path, 2, str("text"));
      }
      List<QueryResp.QueryResult> rows =
          client
              .query(
                  QueryReq.builder()
                      .collectionName(collection)
                      .filter(MILVUS_PRIMARY_FIELD_NAME + " == 2")
                      .outputFields(Collections.singletonList("*"))
                      .consistencyLevel(ConsistencyLevel.STRONG)
                      .build())
              .getQueryResults();
      assertEquals(1, rows.size());
      Map<String, Object> entity = rows.get(0).getEntity();
      assertEquals("text", entity.get(MILVUS_DATA_FIELD_NAME));
      assertFalse(entity.containsKey(MILVUS_DATA_BIN_FIELD_NAME), entity.toString());

      assertInsertFails(path, bytes(0x80));
      assertColumn(
          Collections.singletonMap(2L, str("text")),
          session.executeSql("SELECT s FROM binmix.legacy;"),
          path);
    } finally {
      client.close();
    }
  }

  /** CI 中的 Milvus 不开认证；本地开了认证时，通过环境变量传入账号密码 */
  private static ConnectConfig milvusConnectConfig() {
    ConnectConfig.ConnectConfigBuilder builder =
        ConnectConfig.builder().uri("http://127.0.0.1:19530");
    String username = System.getenv("IGINX_TEST_MILVUS_USERNAME");
    String password = System.getenv("IGINX_TEST_MILVUS_PASSWORD");
    if (username != null && !username.isEmpty()) {
      builder.username(username).password(password);
    }
    return builder.build();
  }

  private static void useDatabaseContaining(MilvusClientV2 client, String collection)
      throws InterruptedException {
    for (String database : client.listDatabases().getDatabaseNames()) {
      client.useDatabase(database);
      if (client.listCollections().getCollectionNames().contains(collection)) {
        return;
      }
    }
    fail("collection " + collection + " not found");
  }

  /** 按升级前的 schema 建 BINARY collection：只有占位向量和 VarChar 数据字段，没有 Int8 数组字段 */
  private static void createLegacyCollection(MilvusClientV2 client, String collection) {
    CreateCollectionReq.CollectionSchema schema =
        CreateCollectionReq.CollectionSchema.builder().enableDynamicField(true).build();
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
            .dataType(io.milvus.v2.common.DataType.VarChar)
            .build());
    client.createCollection(
        CreateCollectionReq.builder()
            .collectionName(collection)
            .collectionSchema(schema)
            .primaryFieldName(MILVUS_PRIMARY_FIELD_NAME)
            .vectorFieldName(MILVUS_VECTOR_FIELD_NAME)
            .consistencyLevel(ConsistencyLevel.STRONG)
            .build());
    client.createIndex(
        CreateIndexReq.builder()
            .collectionName(collection)
            .indexParams(
                Collections.singletonList(
                    IndexParam.builder()
                        .fieldName(MILVUS_VECTOR_FIELD_NAME)
                        .indexType(DEFAULT_INDEX_TYPE)
                        .metricType(DEFAULT_METRIC_TYPE)
                        .extraParams(
                            Collections.<String, Object>singletonMap(
                                "nlist", MILVUS_INDEX_PARAM_NLIST))
                        .build()))
            .build());
    client.loadCollection(
        LoadCollectionReq.builder().collectionName(collection).async(false).build());
  }

  private boolean emptyStringSupported() {
    // Oracle 与 Dameng 把空字符串视为 NULL
    return !engine.equals("Oracle") && !engine.equals("Dameng");
  }

  private void assertFilter(String where, Predicate<byte[]> predicate) throws SessionException {
    Set<Long> expected =
        expectedS.entrySet().stream()
            .filter(e -> predicate.test(e.getValue()))
            .map(Map.Entry::getKey)
            .collect(Collectors.toSet());
    String sql = "SELECT s FROM binmix.d WHERE " + where + ";";
    assertEquals(expected, queryKeys(sql, S), sql);
  }

  private void assertPathFilter(String where, Predicate<Integer> predicate)
      throws SessionException {
    Set<Long> expected =
        expectedS.entrySet().stream()
            .filter(e -> expectedT.containsKey(e.getKey()))
            .filter(e -> predicate.test(compare(e.getValue(), expectedT.get(e.getKey()))))
            .map(Map.Entry::getKey)
            .collect(Collectors.toSet());
    String sql = "SELECT s FROM binmix.d WHERE " + where + ";";
    assertEquals(expected, queryKeys(sql, S), sql);
  }

  private void assertAggregate(String where, Collection<byte[]> values) throws SessionException {
    String sql = "SELECT COUNT(s), MIN(s), MAX(s) FROM binmix.d" + where + ";";
    SessionExecuteSqlResult result = session.executeSql(sql);
    List<Object> row = result.getValues().get(0);
    byte[] min = values.stream().min(BinaryMixedIT::compare).orElse(null);
    byte[] max = values.stream().max(BinaryMixedIT::compare).orElse(null);
    assertEquals((long) values.size(), ((Number) row.get(0)).longValue(), sql);
    assertArrayEquals(min, (byte[]) row.get(1), sql);
    assertArrayEquals(max, (byte[]) row.get(2), sql);
  }

  private void assertInsertFails(String path, byte[] value) {
    try {
      insertRow(path, 1, value);
    } catch (SessionException e) {
      LOGGER.info("insert into {} failed as expected: {}", path, e.getMessage());
      return;
    }
    fail("insert into " + path + " should fail");
  }

  private static void insertRow(String path, long key, byte[] value) throws SessionException {
    session.insertRowRecords(
        Collections.singletonList(path),
        new long[] {key},
        new Object[] {new Object[] {value}},
        Collections.singletonList(DataType.BINARY),
        null);
  }

  private static Set<Long> queryKeys(String sql, String path) throws SessionException {
    return queryColumn(session.executeSql(sql), path).keySet();
  }

  private static Map<Long, byte[]> queryColumn(SessionExecuteSqlResult result, String path) {
    Map<Long, byte[]> column = new TreeMap<>();
    int index = result.getPaths() == null ? -1 : result.getPaths().indexOf(path);
    if (index < 0) {
      return column;
    }
    for (int i = 0; i < result.getValues().size(); i++) {
      Object value = result.getValues().get(i).get(index);
      if (value != null) {
        column.put(result.getKeys()[i], (byte[]) value);
      }
    }
    return column;
  }

  private static void assertColumn(
      Map<Long, byte[]> expected, SessionExecuteSqlResult result, String path) {
    Map<Long, byte[]> actual = queryColumn(result, path);
    assertEquals(expected.keySet(), actual.keySet(), path);
    for (Map.Entry<Long, byte[]> entry : expected.entrySet()) {
      assertArrayEquals(
          entry.getValue(), actual.get(entry.getKey()), path + " key " + entry.getKey());
    }
  }

  private static int compare(byte[] a, byte[] b) {
    for (int i = 0; i < Math.min(a.length, b.length); i++) {
      int diff = (a[i] & 0xff) - (b[i] & 0xff);
      if (diff != 0) {
        return diff;
      }
    }
    return a.length - b.length;
  }

  private static boolean like(byte[] value, String regex) {
    return Pattern.matches(regex, new String(value, StandardCharsets.UTF_8));
  }

  private static byte[] str(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  private static byte[] bytes(int... values) {
    byte[] bytes = new byte[values.length];
    for (int i = 0; i < values.length; i++) {
      bytes[i] = (byte) values[i];
    }
    return bytes;
  }
}
