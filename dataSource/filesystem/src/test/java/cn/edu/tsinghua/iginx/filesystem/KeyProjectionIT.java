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
package cn.edu.tsinghua.iginx.filesystem;

import static cn.edu.tsinghua.iginx.thrift.ColumnRole.ROW_KEY;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.VALUE;
import static java.util.Arrays.asList;
import static java.util.Collections.nCopies;
import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.IginxWorker;
import cn.edu.tsinghua.iginx.conf.Config;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.engine.physical.PhysicalEngineImpl;
import cn.edu.tsinghua.iginx.metadata.DefaultMetaManager;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.security.SecurityConfig;
import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.utils.ByteUtils;
import cn.edu.tsinghua.iginx.utils.RpcUtils;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.*;
import org.apache.zookeeper.server.ServerCnxnFactory;
import org.apache.zookeeper.server.ZooKeeperServer;
import org.junit.*;
import org.junit.rules.TemporaryFolder;

/** Run in a fresh JVM: the worker, configuration and metadata clients are process singletons. */
public class KeyProjectionIT {
  @ClassRule
  public static final TemporaryFolder HOME = TemporaryFolder.builder().assureDeletion().build();

  private static final String HOST = "127.0.0.1";
  private static final Map<String, String> previousProperties = new HashMap<>();
  private static ZooKeeperServer zk;
  private static ServerCnxnFactory factory;
  private static IginxWorker worker;
  private static long session;

  private static void property(String name, String value) {
    previousProperties.put(name, System.setProperty(name, value));
  }

  private static void writeConfig(Path file, Properties properties) throws IOException {
    if (Files.getFileStore(file.getParent()).supportsFileAttributeView("posix")) {
      Files.createFile(
          file, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
    }
    try (OutputStream out = Files.newOutputStream(file)) {
      properties.store(out, "KeyProjectionIT");
    }
  }

  @BeforeClass
  public static void start() throws Exception {
    Path home = HOME.getRoot().toPath().toAbsolutePath();
    property("IGINX_HOME", home.toString());
    property("IGINX_CONF", home.resolve("config.properties").toString());
    property("IGINX_DRIVER", home.resolve("driver").toString());
    property("zookeeper.sasl.client", "false");
    Files.createDirectories(home.resolve("driver/filesystem"));

    zk = new ZooKeeperServer(home.resolve("snap").toFile(), home.resolve("log").toFile(), 2000);
    factory = ServerCnxnFactory.createFactory(new InetSocketAddress(HOST, 0), 100);
    factory.startup(zk);

    Properties security = new Properties();
    security.setProperty("zookeeper.user", "projection");
    security.setProperty("zookeeper.password", UUID.randomUUID().toString());
    security.setProperty("zookeeper.acl", "creator");
    security.setProperty("internal.secret", UUID.randomUUID().toString());
    security.setProperty("internal.auth", "required");
    writeConfig(home.resolve("security.properties"), security);

    String zkAddress = HOST + ":" + factory.getLocalPort();
    boolean useStreamExecutor = Boolean.getBoolean("useStreamExecutor");
    Properties config = new Properties();
    config.setProperty("ip", HOST);
    config.setProperty("username", "projection");
    config.setProperty("password", UUID.randomUUID().toString());
    config.setProperty("enableEnvParameter", "false");
    config.setProperty("enableRestService", "false");
    config.setProperty("metaStorage", "zookeeper");
    config.setProperty("zookeeperConnectionString", zkAddress);
    config.setProperty("databaseClassNames", "filesystem=" + FileSystemStorage.class.getName());
    InetAddress loopback = InetAddress.getByName(HOST);
    try (ServerSocket rpc = new ServerSocket(0, 1, loopback);
        ServerSocket fs = new ServerSocket(0, 1, loopback)) {
      config.setProperty("port", String.valueOf(rpc.getLocalPort()));
      config.setProperty(
          "storageEngineList",
          HOST
              + "#"
              + fs.getLocalPort()
              + "#filesystem#iginx_port="
              + rpc.getLocalPort()
              + "#dir="
              + home.resolve("data").toString().replace('\\', '/'));
    }
    config.setProperty("replicaNum", "0");
    config.setProperty("queryOptimizer", "rbo");
    config.setProperty("useStreamExecutor", String.valueOf(useStreamExecutor));
    config.setProperty("pythonCMD", "python");
    config.setProperty("needInitBasicUDFFunctions", "false");
    config.setProperty("enableMemoryControl", "false");
    config.setProperty("memoryTaskThreadPoolSize", "4");
    config.setProperty("physicalTaskThreadPoolSizePerStorage", "4");
    config.setProperty("defaultUDFDir", home.resolve("udf").toString());
    config.setProperty("defaultScheduledTransformJobDir", home.resolve("jobs").toString());
    writeConfig(home.resolve("config.properties"), config);

    // Fail before worker initialization if another test already loaded a different environment.
    Config loaded = ConfigDescriptor.getInstance().getConfig();
    assertTrue(
        "Expected the embedded ZooKeeper", zkAddress.equals(loaded.getZookeeperConnectionString()));
    assertTrue(
        "Expected only the temporary FileSystem",
        config.getProperty("storageEngineList").equals(loaded.getStorageEngineList()));
    assertEquals("zookeeper", loaded.getMetaStorage());
    assertEquals(useStreamExecutor, loaded.isUseStreamExecutor());
    assertEquals("creator", SecurityConfig.getInstance().get("zookeeper.acl"));
    assertEquals("required", SecurityConfig.getInstance().get("internal.auth"));
    worker = IginxWorker.getInstance();
    OpenSessionResp opened =
        worker.openSession(
            new OpenSessionReq()
                .setUsername(config.getProperty("username"))
                .setPassword(config.getProperty("password"))
                .setSupportsOrderedProjection(true));
    assertOk(opened.getStatus());
    session = opened.getSessionId();
    assertNotEquals(0L, session);
    assertTrue(opened.isSupportsOrderedProjection());

    sql(
        "INSERT INTO a(KEY,`key`,`KEY`,`keY`,v) VALUES "
            + "(1,4,41,401,10),(2,7,42,402,20),(4,1,44,404,40),(7,2,47,407,70);");
    // The matching p values and row keys are disjoint, and p=7 occurs twice.
    sql("INSERT INTO b(KEY,p) VALUES (2,1),(4,7),(6,7),(8,9);");
  }

  @AfterClass
  public static void stop() throws Exception {
    try {
      if (worker != null) {
        try {
          if (session != 0) assertOk(worker.closeSession(new CloseSessionReq(session)));
        } finally {
          for (StorageEngineMeta meta : DefaultMetaManager.getInstance().getStorageEngineList()) {
            assertTrue(PhysicalEngineImpl.getInstance().getStorageManager().releaseStorage(meta));
          }
        }
      }
    } finally {
      if (factory != null) factory.shutdown();
      if (zk != null) zk.shutdown();
      previousProperties.forEach(
          (name, value) -> {
            if (value == null) System.clearProperty(name);
            else System.setProperty(name, value);
          });
    }
  }

  private static void assertOk(Status status) {
    assertEquals(status.toString(), RpcUtils.SUCCESS.code, status.code);
  }

  private static ExecuteSqlResp sql(String statement) {
    ExecuteSqlResp response = worker.executeSql(new ExecuteSqlReq(session, statement));
    Status status = response.getStatus();
    assertEquals(statement + " " + status, RpcUtils.SUCCESS.code, status.code);
    return response;
  }

  private static Long[] row(Long... values) {
    return values;
  }

  private static void assertRows(
      List<DataType> types, List<ByteBuffer> values, List<ByteBuffer> bitmaps, Long[]... expected) {
    assertEquals(expected.length, values.size());
    assertEquals(expected.length, bitmaps.size());
    List<List<Object>> actual = ByteUtils.getValuesFromBufferAndBitmaps(types, values, bitmaps);
    for (int i = 0; i < expected.length; i++) {
      assertEquals("row " + i, asList(expected[i]), actual.get(i));
      assertFalse("extra bytes in row " + i, values.get(i).hasRemaining());
      assertEquals((types.size() + 7) / 8, bitmaps.get(i).remaining());
    }
  }

  // executeSql stores one key per row separately, even for repeated and key-only projections.
  private static void assertQuery(
      String statement, List<String> paths, List<ColumnRole> roles, long[] keys, Long[]... rows) {
    ExecuteSqlResp result = sql(statement);
    assertTrue(statement, result.isHasRowKey());
    assertEquals(statement, paths, result.getPaths());
    assertEquals(statement, roles, result.getColumnRoles());
    assertEquals(statement, nCopies(paths.size(), DataType.LONG), result.getDataTypeList());
    assertEquals(statement, paths.size(), result.getTagsListSize());
    assertEquals(statement, keys.length * Long.BYTES, result.getKeys().length);
    assertArrayEquals(statement, keys, ByteUtils.getLongArrayFromByteArray(result.getKeys()));
    QueryDataSet data = result.getQueryDataSet();
    assertArrayEquals(statement, result.getKeys(), data.getKeys());
    assertEquals(statement, keys.length, rows.length);
    assertRows(result.getDataTypeList(), data.getValuesList(), data.getBitmapList(), rows);
  }

  private static void assertKeys(String statement, long... keys) {
    assertQuery(
        statement, Collections.emptyList(), asList(ROW_KEY), keys, new Long[keys.length][0]);
  }

  @Test
  public void implicitAndExplicitKeysHaveTheSameSparseDomain() {
    sql("INSERT INTO sparse(KEY,x,y) VALUES (1,10,NULL),(2,20,30),(3,NULL,40);");
    for (String projection : asList("x", "KEY,x", "kEy,x")) {
      assertQuery(
          "SELECT " + projection + " FROM sparse;",
          asList("sparse.x"),
          asList(ROW_KEY, VALUE),
          new long[] {1, 2},
          row(10L),
          row(20L));
    }
    assertKeys("SELECT key FROM sparse;", 1, 2, 3);
    assertQuery(
        "SELECT x,KeY,x,KEY FROM sparse;",
        asList("sparse.x", "sparse.x"),
        asList(VALUE, ROW_KEY, VALUE, ROW_KEY),
        new long[] {1, 2},
        row(10L, 10L),
        row(20L, 20L));
  }

  @Test
  public void aliasesDoNotChangeTheMeaningOfQuotedInputPaths() {
    ExecuteSqlResp converted = sql("SELECT KeY AS `key` FROM a WHERE `KEY`=42;");
    assertFalse(converted.isHasRowKey());
    assertEquals(asList(VALUE), converted.getColumnRoles());
    assertEquals(asList("`key`"), converted.getPaths());
    assertRows(
        converted.getDataTypeList(),
        converted.getQueryDataSet().getValuesList(),
        converted.getQueryDataSet().getBitmapList(),
        row(2L));
    assertQuery(
        "SELECT `keY`,`KEY` AS key FROM a WHERE KEY=2;",
        asList("a.`keY`"),
        asList(VALUE, ROW_KEY),
        new long[] {42},
        row(402L));
  }

  @Test
  public void keyOnlyProjectionRetainsZeroWidthRowsAndFiltersByCase() {
    assertKeys("SELECT KEY FROM a ORDER BY KEY;", 1, 2, 4, 7);
    assertKeys("SELECT KEY FROM a WHERE keY > 1 AND `keY` < 407 ORDER BY KEY;", 2, 4);
    assertKeys("SELECT KEY FROM a WHERE `KEY` = 42;", 2);
    assertKeys("SELECT KEY FROM a WHERE KEY = 42;");
    assertKeys("SELECT KEY FROM a ORDER BY KEY DESC LIMIT 2 OFFSET 1;", 4, 2);
  }

  @Test
  public void membershipUsesTheSelectedSlotWithoutMultiplyingMatches() {
    assertKeys("SELECT KEY FROM a WHERE KEY IN (SELECT p FROM b) ORDER BY KEY;", 1, 7);
    assertKeys("SELECT KEY FROM a WHERE KEY IN (SELECT KEY FROM b) ORDER BY KEY;", 2, 4);
  }

  @Test
  public void explainDistinguishesRolesAndSubqueryExecution() {
    for (String mode : asList("LOGICAL", "PHYSICAL")) {
      ExecuteSqlResp resp =
          sql("EXPLAIN " + mode + " SELECT KEY,`KEY` FROM a WHERE KEY IN (SELECT p FROM b);");
      QueryDataSet data = resp.getQueryDataSet();
      StringBuilder plan = new StringBuilder();
      for (List<Object> row :
          ByteUtils.getValuesFromBufferAndBitmaps(
              resp.getDataTypeList(), data.getValuesList(), data.getBitmapList())) {
        for (Object cell : row) {
          plan.append(new String((byte[]) cell, java.nio.charset.StandardCharsets.UTF_8));
        }
      }
      for (String expected : asList("CurrentKey#", "Column(a.`KEY`)#", "BuildOnce", "Residual")) {
        assertTrue(plan.toString(), plan.toString().contains(expected));
      }
    }
  }

  @Test
  public void metadataAndSubqueriesAreBoundThroughTheStatementVisitor() {
    assertQuery(
        "SELECT VALUE2META(SELECT 'KEY' FROM b WHERE KEY=2) FROM a ORDER BY KEY;",
        asList("a.`KEY`"),
        asList(ROW_KEY, VALUE),
        new long[] {1, 2, 4, 7},
        row(41L),
        row(42L),
        row(44L),
        row(47L));
    assertKeys("SELECT KEY FROM a WHERE KEY IN (SELECT b.p FROM b) ORDER BY KEY;", 1, 7);
    assertKeys("SELECT KEY FROM a JOIN b USING (KeY) ORDER BY KEY;", 2, 4);
    assertKeys("SELECT KEY FROM a WHERE KEY IN (SELECT KEY FROM b ORDER BY KEY LIMIT 1);", 2);
    assertQuery(
        "SELECT `KEY`, KEY, `KEY`, kEy FROM a WHERE KEY=2;",
        asList("a.`KEY`", "a.`KEY`"),
        asList(VALUE, ROW_KEY, VALUE, ROW_KEY),
        new long[] {2},
        row(42L, 42L));
    assertNotEquals(
        RpcUtils.SUCCESS.code,
        worker
            .executeSql(
                new ExecuteSqlReq(session, "SELECT a.v,b.p FROM a CROSS JOIN b WHERE KEY=1;"))
            .getStatus()
            .code);
  }

  @Test
  public void missingPhysicalPathRetainsOnlyTheRowKeyHeader() {
    assertKeys("SELECT key, area, category_id FROM missing.annotations;");
    assertQuery(
        "SELECT KEY,`key`,KeY FROM missing.annotations ORDER BY KEY;",
        Collections.emptyList(),
        asList(ROW_KEY, ROW_KEY),
        new long[0]);
  }

  @Test
  public void missingPathCannotReduceTheWidthOfADeleteSubquery() {
    sql("INSERT INTO keepdata(KEY,v) VALUES (0,10),(1,20);");
    String statement = "DELETE FROM keepdata.v WHERE KEY NOT IN (SELECT KEY,typo FROM missing);";
    ExecuteSqlResp response = worker.executeSql(new ExecuteSqlReq(session, statement));
    assertNotEquals(statement, RpcUtils.SUCCESS.code, response.getStatus().code);
    assertQuery(
        "SELECT KEY,v FROM keepdata ORDER BY KEY;",
        asList("keepdata.v"),
        asList(ROW_KEY, VALUE),
        new long[] {0, 1},
        row(10L),
        row(20L));
  }

  @Test
  public void deleteBelowZeroDoesNotDispatchOrRemoveData() {
    sql("INSERT INTO lowerbound(KEY,v) VALUES (0,10),(1,20);");
    sql("DELETE FROM lowerbound.v WHERE KeY < 0;");
    assertQuery(
        "SELECT KEY,v FROM lowerbound ORDER BY KEY;",
        asList("lowerbound.v"),
        asList(ROW_KEY, VALUE),
        new long[] {0, 1},
        row(10L),
        row(20L));
  }

  @Test
  public void unsafeDeleteInputsNeverReachStorage() {
    sql("INSERT INTO guarded(KEY,v) VALUES (1,10),(2,20);");
    for (String predicate :
        asList(
            "KEY NOT IN (SELECT 'text' FROM b WHERE KEY=0)",
            "KEY NOT IN (SELECT KEY FROM guarded)",
            "KEY IN (SELECT KEY,p FROM b)",
            "KEY NOT IN (SELECT KEY FROM b WHERE KEY+9223372036854775807>0)",
            "KEY > (SELECT SUM(KEY+3000000000000000000) FROM a)")) {
      assertNotEquals(
          predicate,
          RpcUtils.SUCCESS.code,
          worker
              .executeSql(
                  new ExecuteSqlReq(session, "DELETE FROM guarded.v WHERE " + predicate + ";"))
              .getStatus()
              .code);
      assertKeys("SELECT KEY FROM guarded ORDER BY KEY;", 1, 2);
    }
  }

  @Test
  public void repeatedSlotsKeepTheirPositionsAcrossPages() {
    String statement = "SELECT v,KEY,`keY`,v,kEy FROM a ORDER BY KEY;";
    List<ColumnRole> roles = asList(VALUE, ROW_KEY, VALUE, VALUE, ROW_KEY);
    assertQuery(
        statement,
        asList("a.v", "a.`keY`", "a.v"),
        roles,
        new long[] {1, 2, 4, 7},
        row(10L, 401L, 10L),
        row(20L, 402L, 20L),
        row(40L, 404L, 40L),
        row(70L, 407L, 70L));

    // executeStatement and fetchResults inline each occurrence of the row key.
    ExecuteStatementResp first =
        worker.executeStatement(new ExecuteStatementReq(session, statement).setFetchSize(1));
    assertOk(first.getStatus());
    assertTrue(first.isSetQueryId());
    long id = first.getQueryId();
    try {
      assertTrue(first.isHasRowKey());
      assertEquals(asList("a.v", "key", "a.`keY`", "a.v", "key"), first.getColumns());
      assertEquals(roles, first.getColumnRoles());
      assertEquals(nCopies(5, DataType.LONG), first.getDataTypeList());
      assertEquals(5, first.getTagsListSize());
      assertPage(first.getQueryDataSet(), row(10L, 1L, 401L, 10L, 1L));
      FetchResultsResp middle =
          worker.fetchResults(new FetchResultsReq(session, id).setFetchSize(2));
      assertOk(middle.getStatus());
      assertTrue(middle.isHasMoreResults());
      assertPage(
          middle.getQueryDataSet(), row(20L, 2L, 402L, 20L, 2L), row(40L, 4L, 404L, 40L, 4L));
      FetchResultsResp last = worker.fetchResults(new FetchResultsReq(session, id).setFetchSize(2));
      assertOk(last.getStatus());
      assertFalse(last.isHasMoreResults());
      assertPage(last.getQueryDataSet(), row(70L, 7L, 407L, 70L, 7L));
    } finally {
      assertOk(worker.closeStatement(new CloseStatementReq(session, id)));
    }
  }

  private static void assertPage(QueryDataSetV2 page, Long[]... rows) {
    assertRows(nCopies(5, DataType.LONG), page.getValuesList(), page.getBitmapList(), rows);
  }

  @Test
  public void insertSelectUsesOneOffsetKeyAndReordersValuesWithTheirRows() {
    sql(
        "INSERT INTO dst(KEY,z,`key`,x) VALUES "
            + "(SELECT v,KEY,`KEY`,keY,`keY` FROM a ORDER BY KEY DESC) TIME_OFFSET = 100;");
    assertQuery(
        "SELECT x,`key`,z FROM dst ORDER BY KEY;",
        asList("dst.x", "dst.`key`", "dst.z"),
        asList(ROW_KEY, VALUE, VALUE, VALUE),
        new long[] {101, 102, 104, 107},
        row(401L, 41L, 10L),
        row(402L, 42L, 20L),
        row(404L, 44L, 40L),
        row(407L, 47L, 70L));
  }

  @Test
  public void deleteTargetsOnlyTheLowercasePathAtMatchingRowKeys() {
    // No other test reads a.`key`, so this mutation is independent of JUnit method order.
    String statement = "SELECT KEY,`key`,`KEY`,`keY`,v FROM a ORDER BY KEY;";
    List<String> paths = asList("a.`key`", "a.`KEY`", "a.`keY`", "a.v");
    List<ColumnRole> roles = asList(ROW_KEY, VALUE, VALUE, VALUE, VALUE);
    long[] keys = {1, 2, 4, 7};
    assertQuery(
        statement,
        paths,
        roles,
        keys,
        row(4L, 41L, 401L, 10L),
        row(7L, 42L, 402L, 20L),
        row(1L, 44L, 404L, 40L),
        row(2L, 47L, 407L, 70L));
    assertKeys("SELECT KEY FROM a WHERE `key` = 1;", 4);
    sql("DELETE FROM a.key WHERE KEY IN (SELECT p FROM b);");
    assertQuery(
        statement,
        paths,
        roles,
        keys,
        row(null, 41L, 401L, 10L),
        row(7L, 42L, 402L, 20L),
        row(1L, 44L, 404L, 40L),
        row(null, 47L, 407L, 70L));
    assertQuery(
        "SELECT `key`,KEY FROM a ORDER BY KEY;",
        asList("a.`key`"),
        asList(VALUE, ROW_KEY),
        new long[] {2, 4},
        row(7L),
        row(1L));
  }
}
