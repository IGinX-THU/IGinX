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
package cn.edu.tsinghua.iginx.filesystem.security;

import static cn.edu.tsinghua.iginx.filesystem.security.SecurityTestEnvironment.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.filesystem.struct.*;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.FileLsm;
import cn.edu.tsinghua.iginx.filesystem.test.DataViewGenerator;
import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.utils.ByteUtils;
import com.typesafe.config.ConfigFactory;
import java.io.Closeable;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

public class FileLsmHistoryIT {
  private static final byte[] RAW = {0, (byte) 255, (byte) 128};
  private static final String SELECT = "SELECT * FROM history.a;";

  private static void write(Path root, String format, String suffix, long offset) throws Exception {
    FileLsm struct = new FileLsm();
    try (Closeable shared =
            struct.newShared(ConfigFactory.parseString("db.storage.fileFormat=" + format));
        FileManager w = struct.newWriter(root.resolve("iginx_" + suffix), shared)) {
      String name = "a." + suffix;
      List<Long> keys = Arrays.asList(10L, 20L, 30L, 40L);
      List<Object[]> rows = new ArrayList<>();
      for (long k : keys) rows.add(new Object[] {k + offset});
      w.insert(
          DataViewGenerator.genRowDataView(
              Collections.singletonList(name),
              null,
              Collections.singletonList(DataType.LONG),
              keys,
              rows));
      w.insert(
          DataViewGenerator.genRowDataView(
              Collections.singletonList(name),
              null,
              Collections.singletonList(DataType.LONG),
              Collections.singletonList(30L),
              new ArrayList<>(Collections.singletonList(new Object[] {offset + 31L}))));
      if (offset == 0)
        w.insert(
            DataViewGenerator.genRowDataView(
                Collections.singletonList("a.raw"),
                null,
                Collections.singletonList(DataType.BINARY),
                Arrays.asList(10L, 30L),
                Arrays.asList(new Object[] {new byte[0]}, new Object[] {RAW})));
      w.delete(new DataTarget(new KeyFilter(Op.E, 20L), null, null));
    }
  }

  private static Map<Path, byte[]> contents(Path root) throws Exception {
    Map<Path, byte[]> files = new TreeMap<>();
    try (Stream<Path> paths = Files.walk(root)) {
      for (Path p : (Iterable<Path>) paths::iterator)
        files.put(p, Files.isDirectory(p) ? null : Files.readAllBytes(p));
    }
    return files;
  }

  private static List<List<Object>> values(ExecuteSqlResp result) {
    return ByteUtils.getValuesFromBufferAndBitmaps(
        result.dataTypeList, result.queryDataSet.valuesList, result.queryDataSet.bitmapList);
  }

  private static ExecuteSqlResp awaitRows(Connection node, String sql, int count) throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(25);
    ExecuteSqlResp result;
    do {
      result = node.sql(sql);
      if (result.status.code == 200
          && result.queryDataSet != null
          && result.queryDataSet.valuesList.size() == count) return result;
      Thread.sleep(100);
    } while (System.nanoTime() < end);
    throw new AssertionError(sql + " expected rows=" + count + " got " + result);
  }

  private static void restrict(Path root, Map<Path, Set<PosixFilePermission>> permissions)
      throws Exception {
    if (!Files.getFileStore(root).supportsFileAttributeView("posix")) return;
    try (Stream<Path> files = Files.walk(root)) {
      for (Path file : (Iterable<Path>) files::iterator) {
        permissions.put(file, Files.getPosixFilePermissions(file));
        Files.setPosixFilePermissions(
            file,
            PosixFilePermissions.fromString(Files.isDirectory(file) ? "r-x------" : "r--------"));
      }
    }
  }

  private static void assertReloadPreservesHistory(SecurityTestEnvironment.Node owner, int port)
      throws Exception {
    GetClusterInfoResp cluster =
        owner.admin.client.getClusterInfo(new GetClusterInfoReq(owner.admin.id));
    ok(cluster.status);
    StorageEngineInfo mounted =
        cluster.storageEngineInfos.stream()
            .filter(e -> e.port == port)
            .findFirst()
            .orElseThrow(() -> new AssertionError("No mounted history at " + port));
    for (String setting :
        Arrays.asList(
            "dummy_dir 'nonexistent-history-729'",
            "iginx_port 'invalid'",
            "dummy.struct 'invalid-structure'",
            "schema_prefix 'other'",
            "is_read_only 'false'")) {
      ExecuteSqlResp change =
          owner.admin.sql("ALTER STORAGEENGINE " + mounted.id + " OPTIONS (" + setting + ");");
      assertNotEquals(200, change.status.code, setting);
    }
    owner.admin.execute(
        "ALTER STORAGEENGINE "
            + mounted.id
            + " OPTIONS (dummy.struct 'FileLsm', password '123456');");
    assertTrue(
        owner.admin.client.getClusterInfo(new GetClusterInfoReq(owner.admin.id)).storageEngineInfos
            .stream()
            .anyMatch(e -> e.id == mounted.id && e.port == port));
  }

  @Test
  public void alterReadOnlyOptionsReloadInPlaceAndRollbackInvalidSettings() throws Exception {
    try (SecurityTestEnvironment env = new SecurityTestEnvironment()) {
      SecurityTestEnvironment.Node node = env.node(0, null);
      node.start();
      StorageTestFixture storage = new StorageTestFixture(node);
      node.admin.execute(storage.addSql());
      long id = storage.id();
      String alter = "ALTER STORAGEENGINE " + id + " OPTIONS (";
      for (String key :
          Arrays.asList(
              "ip", "PORT", "data_prefix", "schema_prefix", "has_data", "is_read_only", "engine")) {
        assertNotEquals(200, node.admin.sql(alter + key + " '0');").status.code, key);
      }
      node.admin.execute(alter + "password '123456');");
      ok(
          node.admin.client.alterStorageEngine(
              new AlterStorageEngineReq(
                  node.admin.id,
                  id,
                  Collections.singletonMap("dummy_dir", storage.directory.toString()))));
      Path replacement = Files.createDirectory(node.home.resolve("replacement"));
      Files.write(replacement.resolve("example.csv"), Arrays.asList("x:long", "7", "8"));
      String root = replacement.toString().replace('\\', '/');
      node.admin.execute(
          alter
              + "dummy_dir '"
              + root
              + "', dummy.struct 'FileTree', dummy.config.unreadable 'SKIP', dummy.config.dot '_');");
      ExecuteSqlResp changed = awaitRows(node.admin, "SELECT * FROM history;", 2);
      assertTrue(
          changed.paths.contains("history.replacement.example_csv.x"), changed.paths.toString());
      List<List<Object>> expected = values(changed);
      assertEquals(7L, expected.get(0).get(0));
      assertEquals(8L, expected.get(1).get(0));
      for (String invalid :
          Arrays.asList(
              "dummy.config.unreadable 'BAD'",
              "dummy.config.formats.RawChunk.pageSize '0'",
              "dummy.config.formats.CSV.charset 'not-a-charset'",
              "dummy.config.formats.CSV.sampleSize '0'",
              "dummy.config.formats.Arrow.nested 'INVALID'",
              "dummy.config.unreadable 'FAIL', port '999'",
              "dummy_dir '" + root + "/missing'",
              "dir '" + root + "'",
              "dummy.struct 'FileLsm'")) {
        ExecuteSqlResp error = node.admin.sql(alter + invalid + ");");
        assertNotEquals(200, error.status.code, invalid);
        assertNotEquals(500, error.status.code, invalid);
        assertEquals(Long.valueOf(id), storage.id());
        ExecuteSqlResp after = awaitRows(node.admin, "SELECT * FROM history;", 2);
        assertEquals(changed.paths, after.paths);
        assertEquals(expected, values(after));
      }
      assertFalse(Files.exists(replacement.resolve("missing")));
    }
  }

  @Test
  @Timeout(value = 180, threadMode = SEPARATE_THREAD)
  public void outerPredicateUsesPromotedKeyWithAndWithoutPushdown() throws Exception {
    Properties defaults = new Properties();
    try (java.io.InputStream input =
        Files.newInputStream(
            SecurityTestEnvironment.projectRoot().resolve("conf/config.properties"))) {
      defaults.load(input);
    }
    for (boolean enabled : new boolean[] {false, true}) {
      try (SecurityTestEnvironment env = new SecurityTestEnvironment()) {
        SecurityTestEnvironment.Node node = env.node(0, null);
        node.config.setProperty("enablePushDown", Boolean.toString(enabled));
        String rules = defaults.getProperty("ruleBasedOptimizer");
        node.config.setProperty(
            "ruleBasedOptimizer", enabled ? rules : rules.replace("Rule=on", "Rule=off"));
        node.start();
        StorageTestFixture storage = new StorageTestFixture(node);
        Files.write(
            storage.directory.resolve("measure.csv"),
            Arrays.asList("d:long,x:long", "1001,4", "1002,5", "1003,6"));
        node.admin.execute(storage.addSql());
        String sql =
            "SELECT * FROM (SELECT d AS key, x FROM history.history.measure\\.csv) WHERE key > ";
        ExecuteSqlResp result = awaitRows(node.admin, sql + "1000;", 3);
        assertArrayEquals(
            new long[] {1001, 1002, 1003},
            ByteUtils.getLongArrayFromByteBuffer(result.queryDataSet.keys));
        assertEquals(
            Arrays.asList(
                Collections.singletonList(4L),
                Collections.singletonList(5L),
                Collections.singletonList(6L)),
            values(result));
        ExecuteSqlResp tail = node.admin.execute(sql + "1002;");
        assertArrayEquals(
            new long[] {1003}, ByteUtils.getLongArrayFromByteBuffer(tail.queryDataSet.keys));
        assertEquals(Collections.singletonList(Collections.singletonList(6L)), values(tail));
      }
    }
  }

  private static void publishHistory(Path root, String format, boolean replace) throws Exception {
    FileLsm struct = new FileLsm();
    try (Closeable shared =
            struct.newShared(ConfigFactory.parseString("db.storage.fileFormat=" + format));
        FileManager writer = struct.newWriter(root.resolve("iginx_test0001"), shared)) {
      List<String> paths = Arrays.asList("tm.wf05.wt01.status", "tm.wf05.wt01.temperature");
      List<DataType> types = Arrays.asList(DataType.LONG, DataType.DOUBLE);
      if (replace) {
        writer.delete(new DataTarget(null, null, null));
        writer.insert(
            DataViewGenerator.genRowDataView(
                Arrays.asList("a.a.c.status", "a.a.c.temperature"),
                types,
                Collections.singletonList(0L),
                Collections.singletonList(Arrays.asList(3L, 4.0))));
      }
      writer.insert(
          DataViewGenerator.genRowDataView(
              paths,
              types,
              replace ? Collections.singletonList(999999L) : Arrays.asList(0L, 1L),
              replace
                  ? Collections.singletonList(Arrays.asList(9999999L, 152346.1))
                  : Arrays.asList(Arrays.asList(1L, 2.0), Arrays.asList(2L, 3.0))));
    }
  }

  @Test
  @Timeout(value = 180, threadMode = SEPARATE_THREAD)
  public void mountedHistoryFollowsNewKeysButRetainsColumnBounds() throws Exception {
    for (boolean pushDown : new boolean[] {false, true}) {
      try (SecurityTestEnvironment env = new SecurityTestEnvironment()) {
        SecurityTestEnvironment.Node owner = env.node(0, null);
        owner.config.setProperty("enablePushDown", Boolean.toString(pushDown));
        if (!pushDown) owner.config.setProperty("ruleBasedOptimizer", "FilterPushDownRule=off");
        owner.start();
        Path root = Files.createDirectories(owner.home.resolve("history"));
        String format = pushDown ? "ARROW" : "PARQUET";
        publishHistory(root, format, false);
        owner.admin.execute(
            "ADD STORAGEENGINE (\"127.0.0.1\", "
                + port()
                + ", \"filesystem\", OPTIONS (dummy_dir '"
                + root.toString().replace('\\', '/')
                + "', iginx_port '"
                + owner.rpc
                + "', dummy.struct 'FileLsm', has_data 'true', is_read_only 'true'));");
        String query = "SELECT wf05.wt01.status, wf05.wt01.temperature FROM tm";
        awaitRows(owner.admin, query + ";", 2);
        publishHistory(root, format, true);
        for (String where : Arrays.asList("", " WHERE key = 999999")) {
          ExecuteSqlResp rows = owner.admin.execute(query + where + ";");
          assertArrayEquals(
              new long[] {999999L}, ByteUtils.getLongArrayFromByteBuffer(rows.queryDataSet.keys));
          assertEquals(Collections.singletonList(Arrays.asList(9999999L, 152346.1)), values(rows));
        }
        assertTrue(
            owner.admin.execute(query + " WHERE key < 999999;").queryDataSet.valuesList.isEmpty());
        assertTrue(owner.admin.execute("SELECT * FROM a.a.c;").paths.isEmpty());
      }
    }
  }

  @Test
  @Timeout(value = 120, threadMode = SEPARATE_THREAD)
  public void externalByteRangesWithoutPushdown() throws Exception {
    try (SecurityTestEnvironment env = new SecurityTestEnvironment()) {
      SecurityTestEnvironment.Node owner = env.node(0, null);
      owner.config.setProperty("enablePushDown", "false");
      owner.config.setProperty("ruleBasedOptimizer", "FilterPushDownRule=off");
      owner.start();
      Path root = Files.createDirectories(owner.home.resolve("external"));
      Files.write(root.resolve("sample.txt"), new byte[] {0, 1, 2, 3, 4, 5, 6, 7});
      int port = port();
      owner.admin.execute(
          "ADD STORAGEENGINE (\"127.0.0.1\", "
              + port
              + ", \"filesystem\", OPTIONS (dummy_dir '"
              + root.toString().replace('\\', '/')
              + "', iginx_port '"
              + owner.rpc
              + "', has_data 'true', is_read_only 'true'));");
      ExecuteSqlResp rows =
          awaitRows(owner.admin, "SELECT sample\\.txt FROM * WHERE key >= 2 AND key < 6;", 1);
      assertArrayEquals(
          new long[] {2}, ByteUtils.getLongArrayFromByteBuffer(rows.queryDataSet.keys));
      assertArrayEquals(new byte[] {2, 3, 4, 5}, (byte[]) values(rows).get(0).get(0));
    }
  }

  @Test
  @Timeout(value = 300, threadMode = SEPARATE_THREAD)
  public void addQueryRemoveRemountAndRejectBrokenUnits() throws Exception {
    try (SecurityTestEnvironment env = new SecurityTestEnvironment()) {
      SecurityTestEnvironment.Node owner = env.node(0, null);
      SecurityTestEnvironment.Node other = env.node(0, null);
      owner.start();
      other.start();
      ClusterTestFixture.waitForCluster(other, 2, 2);
      for (String layout : Arrays.asList("PARQUET", "ARROW", "TSFILE", "MIXED")) {
        Path root = Files.createDirectories(owner.home.resolve("archive-" + layout));
        write(root, layout.equals("MIXED") ? "PARQUET" : layout, "x", 0);
        if (layout.equals("MIXED")) write(root, "ARROW", "y", 100);
        Map<Path, byte[]> before = contents(root);
        int port = port();
        String add =
            "ADD STORAGEENGINE (\"127.0.0.1\", "
                + port
                + ", \"filesystem\", OPTIONS ("
                + "dummy_dir '"
                + root.toString().replace('\\', '/')
                + "', iginx_port '"
                + owner.rpc
                + "', dummy.struct 'FileLsm', schema_prefix 'history', has_data 'true', is_read_only 'true'));";
        String remove =
            "REMOVE STORAGEENGINE (\"127.0.0.1\", " + port + ", \"history\", \"\") FOR ALL;";
        Map<Path, Set<PosixFilePermission>> permissions = new LinkedHashMap<>();
        try {
          restrict(root, permissions);
          for (int pass = 0; pass < 2; pass++) {
            owner.admin.execute(add);
            ClusterTestFixture.waitForCluster(other, 2, 3);
            assertReloadPreservesHistory(owner, port);
            ExecuteSqlResp rows = awaitRows(other.admin, SELECT, 3);
            assertArrayEquals(
                new long[] {10, 30, 40},
                ByteUtils.getLongArrayFromByteBuffer(rows.queryDataSet.keys));
            List<List<Object>> data = values(rows);
            int x = rows.paths.indexOf("history.a.x");
            int raw = rows.paths.indexOf("history.a.raw");
            assertTrue(x >= 0 && raw >= 0, rows.paths.toString());
            for (int i = 0; i < 3; i++) {
              long key = new long[] {10, 31, 40}[i];
              assertEquals(key, data.get(i).get(x));
              if (layout.equals("MIXED"))
                assertEquals(key + 100, data.get(i).get(rows.paths.indexOf("history.a.y")));
            }
            assertArrayEquals(new byte[0], (byte[]) data.get(0).get(raw));
            assertArrayEquals(RAW, (byte[]) data.get(1).get(raw));
            assertNull(data.get(2).get(raw));
            assertTrue(other.admin.execute("SHOW COLUMNS;").paths.contains("history.a.x"));
            assertEquals(
                31L,
                values(other.admin.execute("SELECT x FROM history.a WHERE x > 10 AND key < 40;"))
                    .get(0)
                    .get(0));
            assertEquals(
                3L, values(other.admin.execute("SELECT COUNT(x) FROM history.a;")).get(0).get(0));
            owner.admin.execute(remove);
            ClusterTestFixture.waitForCluster(other, 2, 2);
            Map<Path, byte[]> after = contents(root);
            assertEquals(before.keySet(), after.keySet());
            for (Path p : before.keySet())
              assertArrayEquals(before.get(p), after.get(p), p.toString());
          }
        } finally {
          for (Map.Entry<Path, Set<PosixFilePermission>> entry : permissions.entrySet())
            Files.setPosixFilePermissions(entry.getKey(), entry.getValue());
        }
        Path manifest =
            root.resolve(layout.equals("MIXED") ? "iginx_y" : "iginx_x").resolve("MANIFEST");
        if (layout.equals("ARROW")) Files.delete(manifest);
        else Files.write(manifest, new byte[] {0, 1, 2});
        assertNotEquals(200, owner.admin.sql(add).status.code, "mounted corrupt " + layout);
        ClusterTestFixture.waitForCluster(other, 2, 2);
        assertFalse(other.admin.execute("SHOW COLUMNS;").paths.contains("history.a.x"));
      }
    }
  }
}
