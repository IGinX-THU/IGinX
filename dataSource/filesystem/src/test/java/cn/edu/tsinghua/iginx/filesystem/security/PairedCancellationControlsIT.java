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
import java.nio.file.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

public class PairedCancellationControlsIT {
  @Test
  @Timeout(value = 180, threadMode = SEPARATE_THREAD)
  public void originalCallHasARealBeforeAndAfterCounterexampleOnBothBackends() throws Exception {
    try (PairedControlReport report = new PairedControlReport("cancellation")) {
      for (String backend : new String[] {"zookeeper", "etcd"})
        try (SecurityTestEnvironment env = new SecurityTestEnvironment()) {
          String previous = System.getProperty("iginx.security.backend");
          try {
            System.setProperty("iginx.security.backend", backend);
            AuthenticatedClusterFixture authenticated =
                report.baseline ? null : new AuthenticatedClusterFixture(env);
            EtcdTestServer originalEtcd =
                report.baseline && backend.equals("etcd")
                    ? new EtcdTestServer(env.directory)
                    : null;
            if (originalEtcd != null) env.resources.add(originalEtcd);
            for (int i = 0; i < 3; i++) {
              SecurityTestEnvironment.Node node =
                  authenticated == null
                      ? env.node(0, secure("creator", "required"))
                      : authenticated.node(0);
              if (originalEtcd != null) {
                node.config.setProperty("metaStorage", "etcd");
                node.config.setProperty("etcdEndpoints", originalEtcd.endpoint);
              }
              node.mainClass = RestRevocationNode.class.getName();
              node.start();
              InFlightRevocationAcceptanceIT.marker(node.home.resolve("rest-revocation-ready"));
              if (i == 0) {
                node.admin.execute(ReplicaNumIT.batch("paired_inflight", 10000));
                node.user("cancelled", AuthType.Read);
              }
            }
            SecurityTestEnvironment.Node storage = env.nodes.get(2);
            Connection connection = env.nodes.get(2).raw();
            SessionRevokeAcceptanceIT.relogin(connection, "cancelled", "password");
            connection.socket.setTimeout(20000);
            Path barrier = Files.createDirectory(storage.home.resolve("paired-cancellation"));
            Files.write(
                storage.home.resolve("rest-revocation-command"),
                barrier.getFileName().toString().getBytes(StandardCharsets.UTF_8));
            InFlightRevocationAcceptanceIT.marker(barrier.resolve("armed"));
            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
              Future<ExecuteSqlResp> query =
                  executor.submit(() -> connection.sql("SELECT * FROM paired_inflight;"));
              InFlightRevocationAcceptanceIT.marker(barrier.resolve("entered"));
              assertFalse(query.isDone());
              long start = System.nanoTime();
              Connection administrator = env.nodes.get(1).admin;
              ok(
                  administrator.client.updateUser(
                      new UpdateUserReq(administrator.id, "cancelled").setPassword("changed")));
              if (report.baseline) {
                try {
                  query.get(5, TimeUnit.SECONDS);
                  fail("Baseline cancellation behavior unexpectedly changed");
                } catch (TimeoutException expected) {
                  assertFalse(Files.exists(barrier.resolve("release")));
                }
                Files.write(barrier.resolve("release"), new byte[0]);
                ok(query.get(10, TimeUnit.SECONDS).status);
                report.check(
                    "CANCELLATION/" + backend + "/original-call",
                    "success-after-release",
                    "cancelled-before-release",
                    true);
              } else {
                ExecuteSqlResp response = query.get(5, TimeUnit.SECONDS);
                assertEquals(401, response.status.code, response.status.toString());
                assertTrue(response.status.message.contains("Session has been closed"));
                assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5));
                assertFalse(Files.exists(barrier.resolve("release")));
                report.check(
                    "CANCELLATION/" + backend + "/original-call",
                    "cancelled-before-release",
                    "cancelled-before-release",
                    true);
              }
            } finally {
              Files.write(barrier.resolve("release"), new byte[0]);
              executor.shutdown();
              assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            }
          } finally {
            if (previous == null) System.clearProperty("iginx.security.backend");
            else System.setProperty("iginx.security.backend", previous);
          }
        }
    }
  }
}
