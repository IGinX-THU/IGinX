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
import static java.util.Collections.emptyList;
import static java.util.Collections.nCopies;
import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.IginxWorker;
import cn.edu.tsinghua.iginx.conf.Config;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.engine.physical.PhysicalEngineImpl;
import cn.edu.tsinghua.iginx.exception.StatusCode;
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
                .setProtocolVersion(rpcConstants.PROTOCOL_VERSION));
    assertOk(opened.getStatus());
    session = opened.getSessionId();
    assertNotEquals(0L, session);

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
      if (zk != null) {
        zk.shutdown();
        // shutdown() leaves the transaction log open, and Windows cannot delete an open file.
        zk.getZKDatabase().close();
      }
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

  private static void rejected(String statement) {
    ExecuteSqlResp response = worker.executeSql(new ExecuteSqlReq(session, statement));
    assertNotEquals(statement, RpcUtils.SUCCESS.code, response.getStatus().code);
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

  private static void assertValues(String statement, List<String> paths, Long[]... rows) {
    ExecuteSqlResp result = sql(statement);
    assertTrue(statement, result.isSetHasRowKey());
    assertFalse(statement, result.isHasRowKey());
    assertFalse(statement, result.isSetKeys());
    assertEquals(statement, paths, result.getPaths());
    assertEquals(statement, nCopies(paths.size(), VALUE), result.getColumnRoles());
    assertEquals(statement, nCopies(paths.size(), DataType.LONG), result.getDataTypeList());
    assertEquals(statement, paths.size(), result.getTagsListSize());
    QueryDataSet data = result.getQueryDataSet();
    assertEquals(statement, 0, data.getKeys().length);
    assertRows(result.getDataTypeList(), data.getValuesList(), data.getBitmapList(), rows);
  }

  @Test
  public void rpcReordersOneAxisWithoutLosingSparseValuesAcrossBitmapBytes() {
    List<String> paths =
        asList(
            "rpcsort.z",
            "rpcsort.a",
            "rpcsort.b",
            "rpcsort.c",
            "rpcsort.d",
            "rpcsort.e",
            "rpcsort.f",
            "rpcsort.g",
            "rpcsort.h");
    List<DataType> types = nCopies(paths.size(), DataType.LONG);
    assertOk(
        worker.insertNonAlignedRowRecords(
            new InsertNonAlignedRowRecordsReq(
                    session,
                    paths,
                    ByteUtils.getByteBufferFromLongArray(row(-1L)),
                    asList(ByteBuffer.allocate(16).putLong(0, 90).putLong(8, 80)),
                    asList(ByteBuffer.wrap(new byte[] {1, 1})),
                    types)
                .setTimePrecision(TimePrecision.NS)));
    assertQuery(
        "SELECT h,z FROM rpcsort;",
        asList("rpcsort.h", "rpcsort.z"),
        asList(ROW_KEY, VALUE, VALUE),
        new long[] {-1},
        row(80L, 90L));
    assertOk(
        worker.insertNonAlignedColumnRecords(
            new InsertNonAlignedColumnRecordsReq(
                    session,
                    asList("rpcsort.h"),
                    ByteUtils.getByteBufferFromLongArray(row(2L, -2L, 1L)),
                    asList(ByteBuffer.allocate(16).putLong(0, 20).putLong(8, 10)),
                    asList(ByteBuffer.wrap(new byte[] {5})),
                    asList(DataType.LONG))
                .setTimePrecision(TimePrecision.NS)));
    assertQuery(
        "SELECT h FROM rpcsort;",
        asList("rpcsort.h"),
        asList(ROW_KEY, VALUE),
        new long[] {-1, 1, 2},
        row(80L),
        row(10L),
        row(20L));
  }

  @Test
  public void rpcDownsampleUsesFirstSampleOnlyWhenTheIntervalIsOmitted() throws Exception {
    sql("INSERT INTO rpcwin(KEY,v) VALUES (-2,1),(-1,2),(0,3),(1,4);");
    DownsampleQueryReq request =
        new DownsampleQueryReq(
                session,
                asList("rpcwin.v"),
                Long.MIN_VALUE + 1,
                Long.MAX_VALUE,
                AggregateType.SUM,
                2)
            .setTimePrecision(TimePrecision.NS);
    DownsampleQueryResp result = worker.downsampleQuery(request);
    assertOk(result.getStatus());
    assertArrayEquals(
        new long[] {-2, 0},
        ByteUtils.getLongArrayFromByteArray(result.getQueryDataSet().getKeys()));
    result = worker.downsampleQuery(request.setStartKey(-3).setEndKey(3));
    assertOk(result.getStatus());
    assertArrayEquals(
        new long[] {-3, -1, 1},
        ByteUtils.getLongArrayFromByteArray(result.getQueryDataSet().getKeys()));
    result = worker.downsampleQuery(request.setStartKey(0));
    assertOk(result.getStatus());
    assertArrayEquals(
        new long[] {0}, ByteUtils.getLongArrayFromByteArray(result.getQueryDataSet().getKeys()));
  }

  private static void assertFailed(StatusCode code, String reason, Status status) {
    assertEquals(status.toString(), code.getStatusCode(), status.code);
    assertTrue(status.toString(), status.getMessage().contains(reason));
  }

  @Test
  public void aFailureTellsAStatementErrorFromAnExecutionErrorAndNamesTheReason() {
    assertFailed(
        StatusCode.STATEMENT_PARSE_ERROR,
        "a.key",
        worker
            .executeSql(new ExecuteSqlReq(session, "SELECT KEY FROM a WHERE a.key IN ();"))
            .getStatus());
    // Two rows of b hold 7, which only the data tells.
    assertFailed(
        StatusCode.STATEMENT_EXECUTION_ERROR,
        "row",
        worker
            .executeSql(
                new ExecuteSqlReq(
                    session, "SELECT KEY FROM a WHERE KEY=(SELECT p FROM b WHERE p=7);"))
            .getStatus());
    ByteBuffer value = ByteBuffer.allocate(8).putLong(0, 1);
    for (Status status :
        asList(
            worker.insertRowRecords(
                new InsertRowRecordsReq(
                        session,
                        asList("rpcbad.v"),
                        ByteUtils.getByteBufferFromLongArray(row(Long.MAX_VALUE)),
                        asList(value.duplicate()),
                        asList(ByteBuffer.wrap(new byte[] {1})),
                        asList(DataType.LONG))
                    .setTimePrecision(TimePrecision.NS)),
            worker.insertNonAlignedRowRecords(
                new InsertNonAlignedRowRecordsReq(
                        session,
                        asList("rpcbad.v"),
                        ByteUtils.getByteBufferFromLongArray(row(Long.MAX_VALUE)),
                        asList(value.duplicate()),
                        asList(ByteBuffer.wrap(new byte[] {1})),
                        asList(DataType.LONG))
                    .setTimePrecision(TimePrecision.NS)),
            worker.insertColumnRecords(
                new InsertColumnRecordsReq(
                        session,
                        asList("rpcbad.v"),
                        ByteUtils.getByteBufferFromLongArray(row(Long.MAX_VALUE)),
                        asList(value.duplicate()),
                        asList(ByteBuffer.wrap(new byte[] {1})),
                        asList(DataType.LONG))
                    .setTimePrecision(TimePrecision.NS)),
            worker.insertNonAlignedColumnRecords(
                new InsertNonAlignedColumnRecordsReq(
                        session,
                        asList("rpcbad.v"),
                        ByteUtils.getByteBufferFromLongArray(row(Long.MAX_VALUE)),
                        asList(value.duplicate()),
                        asList(ByteBuffer.wrap(new byte[] {1})),
                        asList(DataType.LONG))
                    .setTimePrecision(TimePrecision.NS)))) {
      assertFailed(
          StatusCode.STATEMENT_EXECUTION_ERROR, "Reserved row key: 9223372036854775807", status);
    }
    assertFailed(
        StatusCode.STATEMENT_EXECUTION_ERROR,
        "Downsample precision must be positive.",
        worker
            .downsampleQuery(
                new DownsampleQueryReq(session, asList("a.v"), 0, 9, AggregateType.SUM, 0))
            .getStatus());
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
    assertEquals(asList("a.key"), converted.getPaths());
    assertRows(
        converted.getDataTypeList(),
        converted.getQueryDataSet().getValuesList(),
        converted.getQueryDataSet().getBitmapList(),
        row(2L));
    assertQuery(
        "SELECT `keY`,`KEY` AS key FROM a WHERE KEY=2;",
        asList("a.keY"),
        asList(VALUE, ROW_KEY),
        new long[] {42},
        row(402L));
    assertQuery(
        "SELECT t.keY,t.`keY`,t.KEY,t.`KEY` FROM (SELECT * FROM a) AS t WHERE KEY=2;",
        asList("t.keY", "t.keY", "t.KEY", "t.KEY"),
        asList(ROW_KEY, VALUE, VALUE, VALUE, VALUE),
        new long[] {2},
        row(402L, 402L, 42L, 42L));
    assertValues(
        "SELECT KEY AS `KeY`,`KEY` FROM a WHERE `keY`=402;",
        asList("a.KeY", "a.KEY"),
        row(2L, 42L));
    assertKeys("SELECT a.KeY FROM a WHERE KEY<0;");
    assertKeys("SELECT b.key FROM b;");
  }

  @Test
  public void repeatedPathPrefixSelectsTheNestedColumnInBothQueryPlans() {
    sql(
        "INSERT INTO pp(KEY,`key`,pp.key,pp.KEY,v,pp.v) VALUES (-1,4,91,92,10,17),(2,7,81,82,20,15);");
    assertQuery(
        "SELECT pp.key FROM pp;",
        asList("pp.pp.key"),
        asList(ROW_KEY, VALUE),
        new long[] {-1, 2},
        row(91L),
        row(81L));
    assertQuery(
        "SELECT pp.v FROM pp;",
        asList("pp.pp.v"),
        asList(ROW_KEY, VALUE),
        new long[] {-1, 2},
        row(17L),
        row(15L));
    assertQuery(
        "SELECT `key`,pp.`key`,pp.KEY,pp.v,KeY FROM pp WHERE pp.key>80 ORDER BY pp.v;",
        asList("pp.key", "pp.pp.key", "pp.pp.KEY", "pp.pp.v"),
        asList(VALUE, VALUE, VALUE, VALUE, ROW_KEY),
        new long[] {2, -1},
        row(7L, 81L, 82L, 15L),
        row(4L, 91L, 92L, 17L));
    assertKeys("SELECT KEY FROM pp WHERE pp.KEY=92 AND `key`=4;", -1);
    assertKeys("SELECT pp.KeY FROM pp;");
    sql("INSERT INTO ptarget(KEY,v) VALUES (4,10),(91,20);");
    sql("DELETE FROM ptarget.v WHERE KEY IN (SELECT pp.key FROM pp);");
    assertKeys("SELECT KEY FROM ptarget;", 4);
  }

  @Test
  public void missingNestedPathsReturnNoRowsWithoutFallingBackToTheShallowColumn() {
    assertKeys("SELECT a.key FROM a;");
    assertKeys("SELECT a.`key` FROM a;");
    assertKeys("SELECT a.key FROM a ORDER BY KEY;");
    // The DELETE test mutates a.key. Use independent data to check partial matches.
    sql("INSERT INTO shallow(KEY,`key`,v) VALUES (1,4,10);");
    assertKeys("SELECT shallow.key FROM shallow;");
    assertQuery(
        "SELECT shallow.key,`key`,KEY,shallow.`key`,v FROM shallow WHERE KEY=1;",
        asList("shallow.key", "shallow.v"),
        asList(VALUE, ROW_KEY, VALUE),
        new long[] {1},
        row(4L, 10L));
    rejected("SELECT KEY FROM a WHERE a.key=4;");
  }

  @Test
  public void aDerivedTableKeepsItsKeyInACommaListButNotInAJoin() {
    sql("INSERT INTO subleft(KEY,v) VALUES (1,10);");
    sql("INSERT INTO subright(KEY,p) VALUES (2,20);");
    assertQuery(
        "SELECT * FROM (SELECT * FROM subright);",
        asList("subright.p"),
        asList(ROW_KEY, VALUE),
        new long[] {2},
        row(20L));
    assertValues(
        "SELECT * FROM subleft CROSS JOIN (SELECT * FROM subright);",
        asList("subleft.v", "subright.p"),
        row(10L, 20L));
    assertQuery(
        "SELECT * FROM subleft, (SELECT * FROM subright);",
        asList("subleft.v", "subright.p"),
        asList(ROW_KEY, VALUE, VALUE),
        new long[] {1, 2},
        row(10L, null),
        row(null, 20L));
    String source = "(SELECT KEY,v FROM a WHERE KEY=1)";
    assertQuery(
        "SELECT * FROM " + source + ";",
        asList("a.v"),
        asList(ROW_KEY, VALUE),
        new long[] {1},
        row(10L));
    assertValues(
        "SELECT * FROM " + source + " CROSS JOIN (SELECT KEY,p FROM b WHERE KEY=2);",
        asList("a.v", "b.p"),
        row(10L, 1L));
    assertQuery(
        "SELECT * FROM " + source + ", (SELECT KEY,p FROM b WHERE KEY=2);",
        asList("a.v", "b.p"),
        asList(ROW_KEY, VALUE, VALUE),
        new long[] {1, 2},
        row(10L, null),
        row(null, 1L));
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
      for (String expected : asList("CurrentKey#", "Column(a.KEY)#", "BuildOnce", "Residual")) {
        assertTrue(plan.toString(), plan.toString().contains(expected));
      }
      ExecuteSqlResp joined = sql("EXPLAIN " + mode + " SELECT a.v FROM a JOIN b WHERE KeY<4;");
      QueryDataSet rows = joined.getQueryDataSet();
      List<String> cells = new ArrayList<>();
      for (List<Object> row :
          ByteUtils.getValuesFromBufferAndBitmaps(
              joined.getDataTypeList(), rows.getValuesList(), rows.getBitmapList())) {
        for (Object cell : row) {
          cells.add(new String((byte[]) cell, java.nio.charset.StandardCharsets.UTF_8));
        }
      }
      assertTrue(cells.toString(), cells.contains("AllKeys"));
      assertTrue(cells.toString(), cells.stream().anyMatch(s -> s.matches("a#\\d+, b#\\d+")));
    }
  }

  @Test
  public void metadataAndSubqueriesAreBoundThroughTheStatementVisitor() {
    assertQuery(
        "SELECT VALUE2META(SELECT 'KEY' FROM b WHERE KEY=2) FROM a ORDER BY KEY;",
        asList("a.KEY"),
        asList(ROW_KEY, VALUE),
        new long[] {1, 2, 4, 7},
        row(41L),
        row(42L),
        row(44L),
        row(47L));
    assertKeys("SELECT KEY FROM a WHERE KEY IN (SELECT p FROM b) ORDER BY KEY;", 1, 7);
    rejected("SELECT KEY FROM a WHERE KEY IN (SELECT b.p FROM b);");
    assertKeys("SELECT KEY FROM a JOIN b USING (KeY) ORDER BY KEY;", 2, 4);
    assertKeys("SELECT KEY FROM a WHERE KEY IN (SELECT KEY FROM b ORDER BY KEY LIMIT 1);", 2);
    assertQuery(
        "SELECT `KEY`, KEY, `KEY`, kEy FROM a WHERE KEY=2;",
        asList("a.KEY", "a.KEY"),
        asList(VALUE, ROW_KEY, VALUE, ROW_KEY),
        new long[] {2},
        row(42L, 42L));
    assertValues("SELECT a.v,b.p FROM a CROSS JOIN b WHERE KEY=1;", asList("a.v", "b.p"));
  }

  @Test
  public void starsDoNotLeakKeysWhenNothingElseInTheQueryMentionsKey() {
    sql("INSERT INTO jl(KEY,v) VALUES (50,10),(150,10);");
    sql("INSERT INTO jr(KEY,v) VALUES (250,10);");
    for (String from : asList("jl JOIN jr", "jl JOIN jr ON jl.v=jr.v", "jl CROSS JOIN jr")) {
      assertValues(
          "SELECT * FROM " + from + ";", asList("jl.v", "jr.v"), row(10L, 10L), row(10L, 10L));
    }
    assertValues(
        "SELECT * FROM jl,jr WHERE jl.v=jr.v;",
        asList("jl.v", "jr.v"),
        row(10L, 10L),
        row(10L, 10L));
    assertQuery(
        "SELECT * FROM jl,jr;",
        asList("jl.v", "jr.v"),
        asList(ROW_KEY, VALUE, VALUE),
        new long[] {50, 150, 250},
        row(10L, null),
        row(10L, null),
        row(null, 10L));
    for (String from : asList("jl NATURAL JOIN jr", "jl JOIN jr USING v")) {
      assertValues("SELECT * FROM " + from + ";", asList("jl.v"), row(10L), row(10L));
    }
    assertValues(
        "SELECT DISTINCT * FROM jl JOIN jr ON jl.v=jr.v;", asList("jl.v", "jr.v"), row(10L, 10L));
  }

  @Test
  public void ordinaryJoinsHideSourceKeysThroughRpcAndQueryWrites() {
    sql("INSERT INTO ja(KEY,`key`,`KEY`,v) VALUES (50,9,500,100),(150,8,50,200);");
    sql("INSERT INTO jb(KEY,v) VALUES (150,200),(250,300);");
    assertValues(
        "SELECT y.v FROM ja LEFT JOIN (SELECT v AS v FROM jb) AS y ON ja.v=y.v WHERE ja.v=100;",
        asList("y.v"),
        row((Long) null));
    ExecuteSqlResp aggregate = sql("SELECT SUM(jb.*) FROM ja JOIN jb ON ja.v=jb.v;");
    assertEquals(asList("sum(jb.v)"), aggregate.getPaths());
    QueryDataSet sums = aggregate.getQueryDataSet();
    List<List<Object>> values =
        ByteUtils.getValuesFromBufferAndBitmaps(
            aggregate.getDataTypeList(), sums.getValuesList(), sums.getBitmapList());
    assertEquals(1, values.size());
    assertEquals(200L, ((Number) values.get(0).get(0)).longValue());
    assertValues(
        "SELECT ja.v,jb.v,ja.key,ja.KEY FROM ja JOIN jb WHERE KEY<100 OR KEY>200;",
        asList("ja.v", "jb.v", "ja.key", "ja.KEY"),
        row(100L, 300L, 9L, 500L));
    assertValues(
        "SELECT ja.v FROM ja JOIN jb WHERE KEY<200 ORDER BY ja.v;",
        asList("ja.v"),
        row(100L),
        row(200L));
    assertValues(
        "SELECT jb.v FROM ja LEFT JOIN jb ON ja.v=jb.v WHERE KEY<100 OR ja.v=100;",
        asList("jb.v"),
        row((Long) null));
    rejected("SELECT KEY FROM ja JOIN jb;");
    rejected("SELECT KEY(ja) FROM ja JOIN jb;");
    // Not an alias of KEY, but a column that does not exist.
    assertValues("SELECT ja._KEY FROM ja JOIN jb;", emptyList());
    rejected("SELECT x.id FROM (SELECT KEY AS id FROM ja) AS x JOIN jb WHERE KEY<200;");
    assertQuery(
        "SELECT KEY,x.id FROM (SELECT KEY,KEY AS id FROM ja) AS x JOIN jb USING KEY;",
        asList("x.id"),
        asList(ROW_KEY, VALUE),
        new long[] {150},
        row(150L));

    String select =
        "SELECT x.id,x.id,jb.v FROM (SELECT KEY,KEY AS id FROM ja) AS x"
            + " JOIN jb WHERE KEY<200 ORDER BY x.id";
    List<String> paths = asList("x.id", "x.id", "jb.v");
    assertValues(select + ";", paths, row(50L, 50L, 200L), row(150L, 150L, 200L));
    ExecuteStatementResp first =
        worker.executeStatement(new ExecuteStatementReq(session, select + ";").setFetchSize(1));
    assertOk(first.getStatus());
    assertTrue(first.isSetQueryId());
    long id = first.getQueryId();
    try {
      assertFalse(first.isHasRowKey());
      assertEquals(paths, first.getColumns());
      assertEquals(nCopies(3, VALUE), first.getColumnRoles());
      assertEquals(nCopies(3, DataType.LONG), first.getDataTypeList());
      assertEquals(3, first.getTagsListSize());
      assertPage(first.getQueryDataSet(), row(50L, 50L, 200L));
      FetchResultsResp last = worker.fetchResults(new FetchResultsReq(session, id).setFetchSize(2));
      assertOk(last.getStatus());
      assertFalse(last.isHasMoreResults());
      assertPage(last.getQueryDataSet(), row(150L, 150L, 200L));
    } finally {
      assertOk(worker.closeStatement(new CloseStatementReq(session, id)));
    }

    sql("INSERT INTO jout(KEY,x,y,z) VALUES ((" + select + "));");
    assertQuery(
        "SELECT KEY,x,y,z FROM jout ORDER BY KEY;",
        asList("jout.x", "jout.y", "jout.z"),
        asList(ROW_KEY, VALUE, VALUE, VALUE),
        new long[] {0, 1},
        row(50L, 50L, 200L),
        row(150L, 150L, 200L));
  }

  @Test
  public void qualifiedInsertTargetsRemainOrdinaryAndDeletionFiltersRequireBareKeys() {
    sql("INSERT INTO kw(KEY,part.key,part.KEY) VALUES (3,9,11);");
    rejected("DELETE FROM kw.part.key WHERE kw.part.KEY=3;");
    rejected("INSERT INTO kw(KEY,key) VALUES (4,12);");
    assertQuery(
        "SELECT KEY,part.key,part.`key`,part.KEY FROM kw ORDER BY KEY;",
        asList("kw.part.key", "kw.part.key", "kw.part.KEY"),
        asList(ROW_KEY, VALUE, VALUE, VALUE),
        new long[] {3},
        row(9L, 9L, 11L));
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
  public void deleteBelowZeroPreservesNonnegativeData() {
    sql("INSERT INTO lowerbound(KEY,v) VALUES (0,10),(1,20);");
    sql("INSERT INTO lowerbound(KEY,v) VALUES (-2,30),(-1,40);");
    assertKeys("SELECT KEY FROM lowerbound ORDER BY KEY;", -2, -1, 0, 1);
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
  public void signedKeysRoundTripThroughScansJoinsAndOffsets() {
    sql("INSERT INTO nk(KEY,v,`key`) VALUES (1,40,14),(-2,10,11),(2,50,15),(0,30,13),(-1,20,12);");
    sql("INSERT INTO nh(KEY,v) VALUES (-1,20),(0,30),(2,50);");
    sql("INSERT INTO nj(KEY,v) VALUES (3,10),(-3,40),(-1,20);");
    assertQuery(
        "SELECT KEY,`key`,v FROM nk ORDER BY KEY;",
        asList("nk.key", "nk.v"),
        asList(ROW_KEY, VALUE, VALUE),
        new long[] {-2, -1, 0, 1, 2},
        row(11L, 10L),
        row(12L, 20L),
        row(13L, 30L),
        row(14L, 40L),
        row(15L, 50L));
    assertKeys("SELECT KEY FROM nk WHERE KEY>=-1 AND KEY<1 ORDER BY KEY;", -1, 0);
    assertKeys("SELECT KEY FROM nk WHERE KEY IN (SELECT KEY FROM nh) ORDER BY KEY;", -1, 0, 2);
    assertKeys("SELECT KEY FROM nk JOIN nh USING KEY;", -1, 0, 2);
    assertValues(
        "SELECT nk.v,nj.v FROM nk JOIN nj ON nk.v=nj.v WHERE KEY<0;",
        asList("nk.v", "nj.v"),
        row(20L, 20L));
    assertValues(
        "SELECT MIN(KEY) AS lo,MAX(KEY) AS hi,SUM(KEY) AS s FROM nk WHERE KEY<0;",
        asList("lo", "hi", "s"),
        row(-2L, -1L, -3L));
    assertKeys("SELECT -KEY AS KEY FROM nk ORDER BY KEY;", 2, 1, 0, -1, -2);
    sql(
        "INSERT INTO ncopy(KEY,v) VALUES ((SELECT v,KEY FROM nk ORDER BY KEY DESC)) TIME_OFFSET = -1;");
    assertQuery(
        "SELECT KEY,v FROM ncopy ORDER BY KEY;",
        asList("ncopy.v"),
        asList(ROW_KEY, VALUE),
        new long[] {-3, -2, -1, 0, 1},
        row(10L),
        row(20L),
        row(30L),
        row(40L),
        row(50L));
  }

  @Test
  public void negativeOnlyDataHasARealLastRecordAtMinusOne() {
    sql("INSERT INTO negonly(KEY,v) VALUES (-2,10),(-1,20);");
    assertKeys("SELECT KEY FROM negonly ORDER BY KEY;", -2, -1);
    assertQuery(
        "SELECT v FROM negonly WHERE KEY=-1;",
        asList("negonly.v"),
        asList(ROW_KEY, VALUE),
        new long[] {-1},
        row(20L));
    assertValues(
        "SELECT COUNT(v) AS n,MAX(KEY) AS k,LAST_VALUE(v) AS z FROM negonly;",
        asList("n", "k", "z"),
        row(2L, -1L, 20L));
    assertKeys("SELECT KEY FROM negonly WHERE KEY>=0;");
    assertValues(
        "SELECT COUNT(v) AS n,MAX(KEY) AS k,LAST_VALUE(v) AS z FROM negonly WHERE KEY>=0;",
        asList("n", "k", "z"),
        row(0L, null, null));
  }

  @Test
  public void signedDeletesOnlyRemoveMatchingPointsFromTheTargetColumn() {
    sql("INSERT INTO nfilter(KEY,v) VALUES (-1,20),(0,30),(2,50);");
    String[] filters = {
      " WHERE KEY=-1",
      " WHERE KEY<0",
      " WHERE KEY>=-1 AND KEY<1",
      " WHERE KEY IN (SELECT KEY FROM nfilter)",
      ""
    };
    Long[][] remaining = {
      {10L, null, 30L, 40L, 50L},
      {null, null, 30L, 40L, 50L},
      {10L, null, null, 40L, 50L},
      {10L, null, null, 40L, null},
      {null, null, null, null, null}
    };
    for (int i = 0; i < filters.length; i++) {
      String path = "ndel" + i;
      sql(
          "INSERT INTO "
              + path
              + "(KEY,v,`key`) VALUES (1,40,14),(-2,10,11),(2,50,15),(0,30,13),(-1,20,12);");
      sql("DELETE FROM " + path + ".v" + filters[i] + ";");
      // FileLsm no longer lists a column once its last point is deleted.
      boolean emptied = Arrays.stream(remaining[i]).allMatch(Objects::isNull);
      Long[][] expected = new Long[5][];
      for (int j = 0; j < expected.length; j++) {
        expected[j] = emptied ? row(11L + j) : row(remaining[i][j], 11L + j);
      }
      assertQuery(
          "SELECT KEY,v,`key` FROM " + path + " ORDER BY KEY;",
          emptied ? asList(path + ".key") : asList(path + ".v", path + ".key"),
          emptied ? asList(ROW_KEY, VALUE) : asList(ROW_KEY, VALUE, VALUE),
          new long[] {-2, -1, 0, 1, 2},
          expected);
    }
  }

  @Test
  public void extremePointOperationsDoNotWrapOrConfuseReservedKeysWithData() {
    long[] keys = {Long.MIN_VALUE + 1, -1, 0, Long.MAX_VALUE - 1};
    for (int i = 0; i < keys.length; i++) {
      sql("INSERT INTO nedge(KEY,v,marker) VALUES (" + keys[i] + "," + (10 + i) + ",1);");
      assertQuery(
          "SELECT KEY,v FROM nedge WHERE KEY=" + keys[i] + ";",
          asList("nedge.v"),
          asList(ROW_KEY, VALUE),
          new long[] {keys[i]},
          row(10L + i));
    }
    for (String invalid :
        asList(
            "-9223372036854775809",
            "-9223372036854775808",
            "9223372036854775807",
            "9223372036854775808")) {
      rejected("INSERT INTO nedge(KEY,v) VALUES (1,99),(" + invalid + ",100);");
      rejected("SELECT " + invalid + " AS KEY FROM nedge WHERE KEY=0;");
    }
    rejected(
        "INSERT INTO nedge(KEY,v) VALUES (SELECT KEY,v FROM nedge WHERE KEY>0) TIME_OFFSET = 2;");
    assertKeys("SELECT KEY FROM nedge ORDER BY KEY;", keys);
    for (int i = 0; i < keys.length; i++) {
      sql("DELETE FROM nedge.v WHERE KEY=" + keys[i] + ";");
      // FileLsm no longer lists nedge.v once its last point is deleted.
      boolean emptied = i == keys.length - 1;
      Long[][] expected = new Long[keys.length][];
      for (int j = 0; j < keys.length; j++) {
        expected[j] = emptied ? row(1L) : row(j <= i ? null : 10L + j, 1L);
      }
      assertQuery(
          "SELECT KEY,v,marker FROM nedge ORDER BY KEY;",
          emptied ? asList("nedge.marker") : asList("nedge.v", "nedge.marker"),
          emptied ? asList(ROW_KEY, VALUE) : asList(ROW_KEY, VALUE, VALUE),
          keys,
          expected);
    }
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
        asList("a.v", "a.keY", "a.v"),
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
      assertEquals(asList("a.v", "key", "a.keY", "a.v", "key"), first.getColumns());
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
    assertRows(
        nCopies(rows[0].length, DataType.LONG), page.getValuesList(), page.getBitmapList(), rows);
  }

  @Test
  public void insertSelectUsesOneOffsetKeyAndReordersValuesWithTheirRows() {
    sql(
        "INSERT INTO dst(KEY,z,`key`,x) VALUES "
            + "(SELECT v,KEY,`KEY`,keY,`keY` FROM a ORDER BY KEY DESC) TIME_OFFSET = 100;");
    assertQuery(
        "SELECT x,`key`,z FROM dst ORDER BY KEY;",
        asList("dst.x", "dst.key", "dst.z"),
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
    List<String> paths = asList("a.key", "a.KEY", "a.keY", "a.v");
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
        asList("a.key"),
        asList(VALUE, ROW_KEY),
        new long[] {2, 4},
        row(7L),
        row(1L));
  }
}
