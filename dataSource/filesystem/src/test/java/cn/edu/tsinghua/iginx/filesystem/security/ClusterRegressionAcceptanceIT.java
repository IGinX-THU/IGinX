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

import cn.edu.tsinghua.iginx.thrift.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Complements the unmodified IoTDB12 + FileSystem ClusterIT job in security-test.yml. */
public class ClusterRegressionAcceptanceIT {
  @Test
  @Timeout(value = 150, threadMode = SEPARATE_THREAD)
  public void igt33_storageChangesRestartsAndFourthNode() throws Exception {
    try (SecurityTestEnvironment env = new SecurityTestEnvironment()) {
      AuthenticatedClusterFixture cluster = new AuthenticatedClusterFixture(env);
      cluster.start(0);
      SecurityTestEnvironment.Node first = env.nodes.get(0);
      StorageTestFixture storage = new StorageTestFixture(first);
      storage.ensure(true);
      first.admin.execute(
          "ALTER STORAGEENGINE "
              + storage.id()
              + " OPTIONS (dummy_dir '"
              + storage.directory.toString().replace('\\', '/')
              + "');");
      storage.ensure(false);
      int value = 0;
      for (SecurityTestEnvironment.Node node : env.nodes) {
        node.stop();
        node.start();
        ClusterTestFixture.roundTrip(env, value++);
      }
      SecurityTestEnvironment.Node extra = cluster.node(0);
      extra.start();
      ClusterTestFixture.waitForCluster(first, 4, 4);
      ClusterTestFixture.roundTrip(env, value);
      try (Connection raw = extra.raw()) {
        denied(raw.client.executeSql(new ExecuteSqlReq(0, "SHOW COLUMNS;")).status);
      }
    }
  }

  @Test
  @Timeout(value = 240, threadMode = SEPARATE_THREAD)
  public void igt33_thousandRowsCloseRevokeRestAndPrimaryFailure() throws Exception {
    try (SecurityTestEnvironment env = new SecurityTestEnvironment()) {
      AuthenticatedClusterFixture cluster = new AuthenticatedClusterFixture(env);
      for (int i = 0; i < 3; i++) {
        SecurityTestEnvironment.Node node = cluster.node(1);
        node.config.setProperty("enableRestService", "true");
        node.start();
      }
      SecurityTestEnvironment.Node first = env.nodes.get(0);
      first.user("writer", AuthType.Read, AuthType.Write);
      first.user("rest_writer", AuthType.Write);
      try (Connection c = first.connect("writer", "password")) {
        for (int row = 0; row < 1000; row++)
          c.execute("INSERT INTO durable_close (key,a) VALUES (" + row + "," + row + ");");
        ok(c.client.closeSession(new CloseSessionReq(c.id)));
      }
      CountDownLatch started = new CountDownLatch(1);
      ExecutorService executor = Executors.newSingleThreadExecutor();
      final List<Integer> accepted = Collections.synchronizedList(new ArrayList<>());
      final List<Integer> uncertain = Collections.synchronizedList(new ArrayList<>());
      try {
        Future<?> writing =
            executor.submit(
                () -> {
                  try (Connection c = env.nodes.get(1).connect("writer", "password")) {
                    for (int row = 0; row < 1000; row++) {
                      Status status =
                          c.sql(
                                  "INSERT INTO durable_revoke (key,a) VALUES ("
                                      + row
                                      + ","
                                      + row
                                      + ");")
                              .status;
                      if (status.code == 200) accepted.add(row);
                      else if (status.code == 401) {
                        assertEquals("Session has been closed", status.message);
                        uncertain.add(row);
                      } else denied(status);
                      if (row == 249) started.countDown();
                    }
                  } catch (Exception e) {
                    throw new RuntimeException(e);
                  }
                });
        assertTrue(started.await(40, TimeUnit.SECONDS));
        first.admin.execute("ALTER USER writer IDENTIFIED BY changed;");
        writing.get(60, TimeUnit.SECONDS);
      } finally {
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
      }
      assertTrue(accepted.size() >= 250 && accepted.size() < 1000);
      StringBuilder json = new StringBuilder("[{\"name\":\"durable_rest.a\",\"datapoints\":[");
      for (int i = 0; i < 1000; i++) {
        if (i > 0) json.append(',');
        json.append('[').append(i).append(',').append(i).append(']');
      }
      json.append("],\"tags\":{}}]");
      RestSecurityAcceptanceIT.Response response =
          RestSecurityAcceptanceIT.http(
              env.nodes.get(2),
              "POST",
              "/api/v1/datapoints",
              RestSecurityAcceptanceIT.auth("rest_writer", "password"),
              json.toString(),
              30000);
      assertEquals(200, response.code, response.body);
      assertEquals(
          1000, first.admin.execute("SELECT * FROM durable_close;").queryDataSet.valuesList.size());
      assertEquals(
          1000, first.admin.execute("SELECT * FROM durable_rest;").queryDataSet.valuesList.size());
      ExecuteSqlResp revoked = first.admin.execute("SELECT * FROM durable_revoke;");
      Set<Integer> persisted = new HashSet<>();
      for (long key :
          cn.edu.tsinghua.iginx.utils.ByteUtils.getLongArrayFromByteBuffer(
              revoked.queryDataSet.keys)) persisted.add((int) key);
      assertTrue(persisted.containsAll(accepted), "An acknowledged write was lost");
      Set<Integer> possible = new HashSet<>(accepted);
      possible.addAll(uncertain);
      assertTrue(possible.containsAll(persisted), "An entry-denied write was stored");
      for (List<Object> row :
          cn.edu.tsinghua.iginx.utils.ByteUtils.getValuesFromBufferAndBitmaps(
              revoked.dataTypeList,
              revoked.queryDataSet.valuesList,
              revoked.queryDataSet.bitmapList))
        assertTrue(persisted.contains(((Number) row.get(0)).intValue()));
      String before = first.admin.execute("SELECT * FROM *;").toString();
      // A barrier read on every node plus physical copy inspection prevents a test from passing
      // merely because the failed node happened to be a replica.
      for (SecurityTestEnvironment.Node node : env.nodes) node.admin.execute("SELECT * FROM *;");
      long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      int copies;
      do {
        copies = 0;
        for (SecurityTestEnvironment.Node node : env.nodes)
          if (ClusterTestFixture.physical(node, SECRET).values().stream()
              .anyMatch(data -> data.rows.size() >= 1000)) copies++;
        if (copies >= 2) break;
        Thread.sleep(100);
      } while (System.nanoTime() < until);
      assertTrue(copies >= 2);
      SecurityTestEnvironment.Node primary = cluster.primary();
      SecurityTestEnvironment.Node survivor =
          env.nodes.stream().filter(n -> n != primary).findFirst().get();
      primary.stop();
      assertEquals(
          before, ReplicaNumIT.readAfterFailure(survivor.admin, "SELECT * FROM *;").toString());
      Files.write(
          env.directory.resolve("igt33-accepted-rows.txt"),
          Arrays.asList(
              "backend=" + cluster.backend,
              "metadata-auth=required",
              "close=1000",
              "revoke-acknowledged=" + accepted.size(),
              "revoke-in-flight=" + uncertain.size(),
              "revoke-persisted=" + persisted.size(),
              "rest=1000",
              "stopped-primary=" + primary.rpc),
          StandardCharsets.UTF_8);
    }
  }
}
