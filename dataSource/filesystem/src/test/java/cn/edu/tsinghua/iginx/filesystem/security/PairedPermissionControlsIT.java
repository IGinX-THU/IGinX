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

import cn.edu.tsinghua.iginx.sql.statement.StatementType;
import cn.edu.tsinghua.iginx.thrift.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Identical valid requests against independently compiled original and current server JVMs. */
public class PairedPermissionControlsIT {
  @Test
  @Timeout(value = 600, threadMode = SEPARATE_THREAD)
  public void everyDeniedSqlAndRpcCellHasAPairedRuntimeControl() throws Exception {
    boolean baseline = System.getProperty("iginx.acceptance.baselineRoot") != null;
    String phase = baseline ? "before" : "after";
    Path output = projectRoot().resolve("target/security-baseline/permissions-" + phase + ".jsonl");
    Files.createDirectories(output.getParent());
    try (java.io.BufferedWriter report = Files.newBufferedWriter(output, StandardCharsets.UTF_8)) {
      verifyInterpreterLifecycle(baseline);
      // The original server closes the caller's Python interpreter when removing an idle
      // storage executor. Keep storage controls in a separate JVM so this historical lifecycle
      // bug cannot invalidate later UDF fixtures. Use identical isolation in both phases;
      // every SQL/RPC/role cell and its expected result remains mandatory.
      for (boolean storageControls : new boolean[] {false, true}) {
        runControls(report, phase, storageControls);
      }
    }
  }

  private static void verifyInterpreterLifecycle(boolean baseline) throws Exception {
    try (SecurityTestEnvironment env = new SecurityTestEnvironment()) {
      SecurityTestEnvironment.Node node = env.node(0, secure("creator", "required"));
      node.writeConfig();
      node.process =
          node.launch(
              Arrays.asList(
                  java(),
                  "-Xmx256m",
                  "-XX:ActiveProcessorCount=2",
                  "-cp",
                  classpath(),
                  InterpreterLifecycleProbe.class.getName()),
              "interpreter-lifecycle");
      assertTrue(node.process.waitFor(30, java.util.concurrent.TimeUnit.SECONDS));
      assertEquals(baseline ? 1 : 0, node.process.exitValue(), node.logs());
      assertTrue(
          node.logs()
              .contains(
                  baseline
                      ? "The python interpreter has not been started"
                      : "caller interpreter remains usable"),
          node.logs());
    }
  }

  private static void runControls(
      java.io.BufferedWriter report, String phase, boolean storageControls) throws Exception {
    try (SecurityTestEnvironment env = new SecurityTestEnvironment()) {
      PermissionMatrixIT.node = env.node(0, secure("creator", "required"));
      // These controls verify authorization and immediate readback, not crash durability.
      // The baseline server only provides LegacyParquet and the current one only FileLsm, so
      // each phase names its own engine. Both use the release write buffer, so that seeding
      // the fixture after repeated CLEAR DATA calls does not commit every insert. The default
      // synchronous mode remains covered by PermissionMatrixIT.
      PermissionMatrixIT.node.config.setProperty(
          "storageEngineList",
          PermissionMatrixIT.node.config.getProperty("storageEngineList")
              + (System.getProperty("iginx.acceptance.baselineRoot") != null
                  ? "#data.struct=LegacyParquet#data.config.write.buffer.timeout=1s"
                  : "#data.struct=FileLsm#data.config.db.memtable.timeout=1s"));
      PermissionMatrixIT.node.start();
      for (Map.Entry<String, Set<AuthType>> role : PermissionMatrixIT.ROLES.entrySet())
        PermissionMatrixIT.node.user(role.getKey(), role.getValue().toArray(new AuthType[0]));
      PermissionMatrixIT.code = new CodeTestFixture(PermissionMatrixIT.node);
      PermissionMatrixIT.storage = new StorageTestFixture(PermissionMatrixIT.node);
      PermissionMatrixIT fixture = new PermissionMatrixIT();
      for (Map.Entry<String, Set<AuthType>> role : PermissionMatrixIT.ROLES.entrySet()) {
        for (Map.Entry<StatementType, Set<AuthType>> operation :
            PermissionMatrixIT.sqlPermissions().entrySet()) {
          if (role.getValue().containsAll(operation.getValue())) continue;
          if (operation.getValue().contains(AuthType.Cluster) != storageControls) continue;
          fixture.prepare(operation.getKey().name());
          String sql = fixture.sql(operation.getKey());
          try (Connection c = PermissionMatrixIT.node.connect(role.getKey(), "password")) {
            String before = fixture.snapshot();
            Status status = c.sql(sql).status;
            record(
                report,
                phase,
                "SQL/" + role.getKey() + "/" + operation.getKey(),
                status,
                before.equals(fixture.snapshot()));
          }
        }
        for (java.lang.reflect.Method method : IService.Iface.class.getDeclaredMethods()) {
          Set<AuthType> required = PermissionMatrixIT.rpcPermissions().get(method.getName());
          if (required == null || role.getValue().containsAll(required)) continue;
          if (required.contains(AuthType.Cluster) != storageControls) continue;
          fixture.prepare(method.getName());
          try (Connection c = PermissionMatrixIT.node.connect(role.getKey(), "password")) {
            Object request =
                fixture.request(
                    method.getName(), method.getParameterTypes()[0], c, role.getValue());
            if (request instanceof LoadCSVReq) {
              // Denied roles cannot upload in secure mode. Stage a real, valid file as root;
              // the caller must still satisfy both Write permission and upload ownership.
              SqlSecurityAcceptanceIT.upload(
                  PermissionMatrixIT.node.admin,
                  ((LoadCSVReq) request).csvFileName,
                  "key,a\n99,99\n".getBytes(StandardCharsets.UTF_8));
            }
            String before = fixture.snapshot();
            Status status = SqlSecurityAcceptanceIT.status(method.invoke(c.client, request));
            record(
                report,
                phase,
                "RPC/" + role.getKey() + "/" + method.getName(),
                status,
                before.equals(fixture.snapshot()));
          }
        }
      }
    }
  }

  static void record(
      java.io.BufferedWriter out, String phase, String id, Status status, boolean unchanged)
      throws Exception {
    Map<String, Object> row = new TreeMap<>();
    row.put("id", id);
    row.put("phase", phase);
    row.put("status", status.code);
    row.put("unchanged", unchanged);
    out.write(
        new String(cn.edu.tsinghua.iginx.utils.JsonUtils.toJson(row), StandardCharsets.UTF_8));
    out.newLine();
    out.flush();
    if (phase.equals("after")) {
      assertEquals(101, status.code, id + " " + status);
      assertTrue(
          unchanged,
          id + " denied operation changed data, users, functions, storage or configuration");
    }
  }
}
