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
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Hold real storage work until the ORIGINAL calls have returned cancellation, on every node. */
public class InFlightRevocationAcceptanceIT {
  static void marker(Path path) throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!Files.exists(path) && System.nanoTime() < end) Thread.sleep(5);
    assertTrue(Files.exists(path), "Missing query barrier " + path);
  }

  @Test
  @Timeout(value = 360, threadMode = SEPARATE_THREAD)
  public void igt30_threeNodesOriginalCallsCancelBeforeStorageRelease() throws Exception {
    try (SecurityTestEnvironment env = new SecurityTestEnvironment()) {
      AuthenticatedClusterFixture cluster = new AuthenticatedClusterFixture(env);
      for (int i = 0; i < 3; i++) {
        SecurityTestEnvironment.Node node = cluster.node(0);
        node.mainClass = RestRevocationNode.class.getName();
        node.start();
        marker(node.home.resolve("rest-revocation-ready"));
        if (i == 0) node.admin.execute(ReplicaNumIT.batch("inflight", 10000));
      }
      ClusterTestFixture.waitForCluster(env.nodes.get(0), 3, 3);
      SecurityTestEnvironment.Node first = env.nodes.get(0);
      first.user("u", AuthType.Read, AuthType.Write);
      first.user("v", AuthType.Read);
      List<Connection> sessions = new ArrayList<>();
      List<Connection> unaffected = new ArrayList<>();
      for (SecurityTestEnvironment.Node node : env.nodes) {
        for (int s = 0; s < 2; s++) sessions.add(node.raw());
        Connection other = node.raw();
        SessionRevokeAcceptanceIT.relogin(other, "v", "password");
        unaffected.add(other);
      }
      List<String> evidence = new ArrayList<>();
      evidence.add("backend,round,change,node,session,status,latency_ms,storage_released");
      ExecutorService callers = Executors.newFixedThreadPool(6);
      List<Set<String>> initialThreads = new ArrayList<>();
      String password = "password";
      try {
        for (int round = -2; round < 20; round++) {
          for (String change : Arrays.asList("GRANT", "ALTER", "DROP")) {
            for (SecurityTestEnvironment.Node node : env.nodes) {
              long restored = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
              while (!node.admin
                  .client
                  .getUser(new GetUserReq(node.admin.id).setUsernames(Arrays.asList("u")))
                  .auths
                  .equals(Arrays.asList(EnumSet.of(AuthType.Read, AuthType.Write)))) {
                assertTrue(System.nanoTime() < restored, "Restored permissions did not propagate");
                Thread.sleep(20);
              }
            }
            for (Connection c : sessions) SessionRevokeAcceptanceIT.relogin(c, "u", password);
            if (round == 0 && change.equals("GRANT"))
              for (SecurityTestEnvironment.Node node : env.nodes) {
                initialThreads.add(node.workerThreadNames());
                Files.write(
                    node.home.resolve("inflight-workers-before.txt"),
                    node.workerThreadNames(),
                    StandardCharsets.UTF_8);
              }
            List<Path> barriers = new ArrayList<>();
            List<Future<ExecuteSqlResp>> queries = new ArrayList<>();
            try {
              for (SecurityTestEnvironment.Node node : env.nodes) {
                Path barrier =
                    Files.createDirectory(node.home.resolve("inflight-" + round + "-" + change));
                Files.createFile(barrier.resolve("track-sessions"));
                barriers.add(barrier);
                Path next = node.home.resolve("rest-revocation-next");
                Files.write(
                    next, barrier.getFileName().toString().getBytes(StandardCharsets.UTF_8));
                Files.move(
                    next,
                    node.home.resolve("rest-revocation-command"),
                    StandardCopyOption.ATOMIC_MOVE);
                marker(barrier.resolve("armed"));
              }
              // Exactly one query per session in each round. Match the caller on its own node.
              for (Connection c : sessions)
                queries.add(callers.submit(() -> c.sql("SELECT * FROM inflight;")));
              long ready = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
              for (int i = 0; i < sessions.size(); i++) {
                Path node = barriers.get(i / 2);
                long session = sessions.get(i).id;
                while (!entered(node, session) && System.nanoTime() < ready) Thread.sleep(5);
                assertTrue(
                    entered(node, session),
                    "Request did not enter storage on node " + (i / 2) + " for session " + session);
              }
              for (Future<?> query : queries)
                assertFalse(query.isDone(), "Query finished before revocation");
              long start = System.nanoTime();
              // Rotate the updating node; the other two must learn the change through metadata.
              Connection admin = env.nodes.get((round + 2) % 3).admin;
              if (change.equals("GRANT")) admin.execute("GRANT READ TO USER u;");
              else if (change.equals("ALTER")) {
                password = "inflight" + (round + 2);
                admin.execute("ALTER USER u IDENTIFIED BY " + password + ";");
              } else admin.execute("DROP USER u;");
              for (int i = 0; i < queries.size(); i++) {
                long remaining = TimeUnit.SECONDS.toNanos(5) - (System.nanoTime() - start);
                assertTrue(remaining > 0, "Revocation deadline exceeded");
                ExecuteSqlResp result = queries.get(i).get(remaining, TimeUnit.NANOSECONDS);
                assertEquals(401, result.status.code, result.status.toString());
                assertTrue(
                    result.status.message.contains("Session has been closed"),
                    result.status.toString());
                long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                assertTrue(elapsed < 5000);
                for (Path barrier : barriers) assertFalse(Files.exists(barrier.resolve("release")));
                if (round >= 0)
                  evidence.add(
                      cluster.backend
                          + ","
                          + round
                          + ","
                          + change
                          + ","
                          + i / 2
                          + ","
                          + i % 2
                          + ",401,"
                          + elapsed
                          + ",false");
              }
            } finally {
              for (Path barrier : barriers) Files.write(barrier.resolve("release"), new byte[0]);
              for (Path barrier : barriers) marker(barrier.resolve("finished"));
            }
            for (Connection c : sessions) denied(c.sql("SELECT * FROM inflight;").status);
            for (Connection c : unaffected)
              assertEquals(
                  10000, c.execute("SELECT * FROM inflight;").queryDataSet.valuesList.size());
            if (change.equals("DROP")) {
              first.user("u", AuthType.Read, AuthType.Write);
              password = "password";
            } else first.admin.execute("GRANT READ, WRITE TO USER u;");
          }
        }
        assertEquals(361, evidence.size());
        Files.write(
            env.directory.resolve("igt30-original-calls-" + cluster.backend + ".csv"),
            evidence,
            StandardCharsets.UTF_8);
      } finally {
        callers.shutdownNow();
        assertTrue(callers.awaitTermination(10, TimeUnit.SECONDS));
      }
      long retirement = System.nanoTime() + TimeUnit.SECONDS.toNanos(70);
      for (int i = 0; i < 3; i++) {
        Set<String> added;
        do {
          added = env.nodes.get(i).workerThreadNames();
          added.removeAll(initialThreads.get(i));
          if (added.isEmpty()) break;
          Thread.sleep(200);
        } while (System.nanoTime() < retirement);
        Files.write(
            env.directory.resolve("inflight-workers-after-" + i + ".txt"),
            env.nodes.get(i).workerThreadNames(),
            StandardCharsets.UTF_8);
        assertTrue(added.isEmpty(), "Unreleased query workers " + added);
      }
      Path pointer =
          projectRoot()
              .resolve("target/security-evidence/igt30-inflight-" + cluster.backend + ".json");
      Files.createDirectories(pointer.getParent());
      Map<String, Object> proof = new TreeMap<>();
      proof.put("backend", cluster.backend);
      proof.put(
          "csv",
          env.directory.resolve("igt30-original-calls-" + cluster.backend + ".csv").toString());
      proof.put("workers_reclaimed", true);
      Files.write(pointer, cn.edu.tsinghua.iginx.utils.JsonUtils.toJson(proof));
    }
  }

  private static boolean entered(Path node, long session) throws Exception {
    try (DirectoryStream<Path> entries =
        Files.newDirectoryStream(node, "entered-" + session + "-*")) {
      return entries.iterator().hasNext();
    }
  }
}
