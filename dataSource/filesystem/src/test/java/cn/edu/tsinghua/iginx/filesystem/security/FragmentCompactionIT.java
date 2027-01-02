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

import cn.edu.tsinghua.iginx.policy.test.KeyRangeTestPolicy;
import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.utils.ByteUtils;
import cn.edu.tsinghua.iginx.utils.JsonUtils;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** 合并分片会把数据移动到另一个存储单元。合并前后的数据、标签和副本必须一致。 */
public class FragmentCompactionIT {

  /** 每一列（含标签）的所有非空值。 */
  private static Map<String, Map<Long, Object>> cells(ExecuteSqlResp r) {
    long[] keys = ByteUtils.getLongArrayFromByteBuffer(r.queryDataSet.keys);
    List<List<Object>> rows =
        ByteUtils.getValuesFromBufferAndBitmaps(
            r.dataTypeList, r.queryDataSet.valuesList, r.queryDataSet.bitmapList);
    Map<String, Map<Long, Object>> result = new TreeMap<>();
    for (int column = 0; column < r.paths.size(); column++) {
      Map<Long, Object> cells = new TreeMap<>();
      for (int row = 0; row < keys.length; row++) {
        Object value = rows.get(row).get(column);
        if (value != null) cells.put(keys[row], value);
      }
      // 返回的列名已经带有标签
      assertNull(result.put(r.paths.get(column), cells), r.paths.toString());
    }
    return result;
  }

  private static Map<String, Object> snapshot(Connection connection, String... queries)
      throws Exception {
    Map<String, Object> result = new LinkedHashMap<>();
    for (String sql : queries) result.put(sql, cells(connection.execute(sql)));
    ExecuteSqlResp columns = connection.execute("SHOW COLUMNS probe.*;");
    result.put("SHOW COLUMNS", new TreeSet<>(columns.paths));
    return result;
  }

  private static GetMetaResp meta(SecurityTestEnvironment.Node node) throws Exception {
    DebugInfoResp r =
        node.admin.client.debugInfo(
            new DebugInfoReq(
                DebugInfoType.GET_META,
                java.nio.ByteBuffer.wrap(JsonUtils.toJson(new GetMetaReq(true)))));
    ok(r.status);
    return JsonUtils.fromJson(r.getPayload(), GetMetaResp.class);
  }

  private static long startingAt(SecurityTestEnvironment.Node node, String column)
      throws Exception {
    return meta(node).fragments.stream().filter(f -> column.equals(f.startTs)).count();
  }

  private static void compact(SecurityTestEnvironment.Node node) throws Exception {
    node.admin.execute("SET CONFIG \"enableInstantCompaction\" \"true\";");
    node.admin.execute("COMPACT;");
  }

  @Test
  @Timeout(value = 90, threadMode = SEPARATE_THREAD)
  public void movedColumnsKeepTheirTags() throws Exception {
    try (SecurityTestEnvironment env = new SecurityTestEnvironment()) {
      SecurityTestEnvironment.Node node = env.node(0, null);
      node.config.setProperty("policyClassName", KeyRangeTestPolicy.class.getName());
      // 每个分片有三行，因此移动一个分片需要多个批次
      node.config.setProperty("migrationBatchSize", "2");
      node.start();
      // 一组中的第一个分片不移动，因此带标签的列排在最后
      long middle = Long.MAX_VALUE / 2;
      StringBuilder sql =
          new StringBuilder(
              "INSERT INTO probe (key,a,b,c,d,e,e[k=v],e[k=w],e[k=v,m=n],f[k=v]) VALUES ");
      for (long key : new long[] {0, 1, 2, middle + 10, middle + 11, middle + 12}) {
        sql.append(key == 0 ? "(" : ",(").append(key);
        for (int column = 1; column <= 8; column++)
          sql.append(',').append(key % 1000 * 10 + column);
        sql.append(',').append(key % 1000).append(".5)");
      }
      node.admin.execute(sql.append(';').toString());
      node.admin.execute("INSERT INTO probe (key,e[only=first]) VALUES (1,99);");
      assertEquals(2, startingAt(node, "probe.f"));

      String[] queries = {
        "SELECT * FROM probe;",
        "SELECT e FROM probe;",
        "SELECT e FROM probe WITH k=v;",
        "SELECT e FROM probe WITH_PRECISE k=v;",
        "SELECT e FROM probe WITH k=v AND m=n;",
        "SELECT e FROM probe WITH only=first;",
        "SELECT e FROM probe WITHOUT TAG;",
        "SELECT f FROM probe WITH k=v;",
      };
      Map<String, Object> before = snapshot(node.admin, queries);
      compact(node);
      assertEquals(0, startingAt(node, "probe.f"), "The fragments were not merged");
      assertEquals(before, snapshot(node.admin, queries));
    }
  }

  private static SecurityTestEnvironment.Node host(
      SecurityTestEnvironment env, GetMetaResp meta, String unit) {
    long storage =
        meta.storageUnits.stream().filter(u -> u.id.equals(unit)).findFirst().get().storageId;
    long port = meta.storages.stream().filter(s -> s.id == storage).findFirst().get().port;
    return env.nodes.stream().filter(n -> n.filesystem == port).findFirst().get();
  }

  /** 等待每个存储单元及其副本都有同样多的列。 */
  private static void awaitReplicas(SecurityTestEnvironment env, int columns) throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    int found;
    do {
      found = 0;
      for (SecurityTestEnvironment.Node node : env.nodes)
        for (cn.edu.tsinghua.iginx.filesystem.thrift.RawDataSet data :
            ClusterTestFixture.physical(node, null).values())
          if (!data.rows.isEmpty()) found += data.header.names.size();
      if (found == 2 * columns) return;
      Thread.sleep(50);
    } while (System.nanoTime() < end);
    assertEquals(2 * columns, found);
  }

  @Test
  @Timeout(value = 120, threadMode = SEPARATE_THREAD)
  public void replicasOfTheTargetReceiveTheMovedRows() throws Exception {
    try (SecurityTestEnvironment env = new SecurityTestEnvironment()) {
      SecurityTestEnvironment.Node node = env.node(1, null);
      node.start();
      env.node(1, null).start();
      ClusterTestFixture.waitForCluster(node, 2, 2);
      node.admin.execute(
          "INSERT INTO probe (key,a,b,c,d,e) VALUES (0,1,2,3,4,5),(1,11,12,13,14,15);");
      awaitReplicas(env, 5);
      String sql = "SELECT * FROM probe;";
      Map<String, Map<Long, Object>> before = cells(node.admin.execute(sql));

      compact(node);
      GetMetaResp merged = meta(node);
      assertEquals(1, merged.fragments.size(), merged.fragments.toString());
      assertEquals(before, cells(node.admin.execute(sql)));

      SecurityTestEnvironment.Node primary =
          host(env, merged, merged.fragments.get(0).storageUnitId);
      SecurityTestEnvironment.Node survivor =
          env.nodes.stream().filter(n -> n != primary).findFirst().get();
      primary.stop();
      assertEquals(before, cells(ReplicaNumIT.readAfterFailure(survivor.admin, sql)));
    }
  }

  @Test
  @Timeout(value = 150, threadMode = SEPARATE_THREAD)
  public void offlineReplicaFailsTheMergeWithoutBlockingTheNextOne() throws Exception {
    try (SecurityTestEnvironment env = new SecurityTestEnvironment()) {
      ClusterTestFixture.start(env, 1, null, 3);
      env.nodes
          .get(0)
          .admin
          .execute("INSERT INTO probe (key,a,b,c,d,e) VALUES (0,1,2,3,4,5),(1,11,12,13,14,15);");
      awaitReplicas(env, 5);
      String sql = "SELECT * FROM probe;";
      Map<String, Map<Long, Object>> before = cells(env.nodes.get(0).admin.execute(sql));
      GetMetaResp meta = meta(env.nodes.get(0));
      // 合并的目标是第一个分片所在的存储单元
      String target =
          meta.fragments.stream().filter(f -> f.startTs == null).findFirst().get().storageUnitId;
      String replica =
          meta.storageUnits.stream()
              .filter(u -> u.masterId.equals(target) && !u.id.equals(target))
              .findFirst()
              .get()
              .id;
      SecurityTestEnvironment.Node offline = host(env, meta, replica);
      SecurityTestEnvironment.Node node =
          env.nodes.stream().filter(n -> n != offline).findFirst().get();

      // 重启后的节点从未连上离线的引擎。读取一次，让它加载分片
      offline.stop();
      node.stop();
      node.start();
      assertEquals(before, cells(ReplicaNumIT.readAfterFailure(node.admin, sql)));
      node.admin.execute("SET CONFIG \"enableInstantCompaction\" \"true\";");
      assertNotEquals(200, node.admin.sql("COMPACT;").status.code);
      assertEquals(meta.fragments.size(), meta(node).fragments.size());

      offline.start();
      long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
      while (node.admin.sql("COMPACT;").status.code != 200 && System.nanoTime() < end)
        Thread.sleep(200);
      assertEquals(1, meta(node).fragments.size());
      assertEquals(before, cells(node.admin.execute(sql)));
    }
  }
}
