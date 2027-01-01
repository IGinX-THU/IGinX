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
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

public class PairedSessionControlsIT {
  @Test
  @Timeout(value = 300, threadMode = SEPARATE_THREAD)
  public void invalidSessionsEveryEntryAndForeignResources() throws Exception {
    try (SecurityTestEnvironment env = new SecurityTestEnvironment();
        PairedControlReport report = new PairedControlReport("sessions")) {
      SecurityTestEnvironment.Node node = env.node(0, secure("creator", "required"));
      node.start();
      node.user("rw", AuthType.Read, AuthType.Write);
      node.admin.execute("INSERT INTO business (key,a) VALUES (1,11),(2,22),(3,33);");
      Connection closed = node.connect("rw", "password");
      ok(closed.client.closeSession(new CloseSessionReq(closed.id)));
      long[] ids = {0, 0x123456780000000fL, closed.id};
      String[] states = {"zero", "forged", "closed"};
      for (java.lang.reflect.Method method : IService.Iface.class.getDeclaredMethods()) {
        if (method.getName().equals("openSession")) continue;
        for (int i = 0; i < ids.length; i++) {
          // debugInfo has no session field and is tested once.
          if (method.getName().equals("debugInfo") && i > 0) continue;
          String before = SqlSecurityAcceptanceIT.snapshot(node.admin);
          String outcome;
          try (Connection wire = node.raw()) {
            Object request = SqlSecurityAcceptanceIT.request(method, ids[i], "SHOW COLUMNS;");
            if (request instanceof RegisterTaskReq) {
              // An empty source path means the working directory in the old server. Use a
              // small, valid module so the control cannot copy the checkout or time out in pip.
              java.nio.file.Path source = node.home.resolve("session_" + states[i] + ".py");
              java.nio.file.Files.write(source, CodeTestFixture.PYTHON);
              request =
                  new RegisterTaskReq(
                      ids[i],
                      source.toString(),
                      Arrays.asList(new UDFClassPair("session_" + states[i], "Identity")),
                      Arrays.asList(UDFType.TRANSFORM),
                      java.nio.ByteBuffer.wrap(new byte[0]),
                      false);
            }
            try {
              Object response = method.invoke(wire.client, request);
              outcome = String.valueOf(SqlSecurityAcceptanceIT.status(response).code);
            } catch (java.lang.reflect.InvocationTargetException wrapper) {
              Throwable error = wrapper.getCause();
              if (!report.baseline) throw wrapper;
              if (error instanceof org.apache.thrift.TApplicationException)
                outcome = "application-error";
              else throw wrapper;
            }
          }
          report.check(
              "SESSION/" + states[i] + "/" + method.getName(),
              outcome,
              101,
              before.equals(SqlSecurityAcceptanceIT.snapshot(node.admin)));
        }
      }
      Connection owner = node.connect("rw", "password"), other = node.connect("rw", "password");
      for (String operation : Arrays.asList("fetch", "close")) {
        ExecuteStatementResp cursor =
            owner.client.executeStatement(
                new ExecuteStatementReq(owner.id, "SELECT * FROM business;").setFetchSize(1));
        ok(cursor.status);
        Status actual =
            operation.equals("fetch")
                ? other.client.fetchResults(
                        new FetchResultsReq(other.id, cursor.queryId).setFetchSize(1))
                    .status
                : other.client.closeStatement(new CloseStatementReq(other.id, cursor.queryId));
        report.check("CURSOR/foreign/" + operation, actual.code, 101, true);
        if (!report.baseline) {
          FetchResultsResp next =
              owner.client.fetchResults(
                  new FetchResultsReq(owner.id, cursor.queryId).setFetchSize(2));
          ok(next.status);
          assertEquals(2, next.queryDataSet.valuesList.size());
        }
        owner.client.closeStatement(new CloseStatementReq(owner.id, cursor.queryId));
      }
      String uploaded = "owned-" + UUID.randomUUID() + ".csv";
      SqlSecurityAcceptanceIT.upload(
          owner, uploaded, "key,a\n10,10\n".getBytes(java.nio.charset.StandardCharsets.UTF_8));
      String before = SqlSecurityAcceptanceIT.snapshot(node.admin);
      Status stolen =
          other.client.loadCSV(
                  new LoadCSVReq(
                      other.id,
                      "LOAD DATA FROM INFILE \"source.csv\" AS CSV INTO imported;",
                      uploaded))
              .status;
      report.check(
          "UPLOAD/foreign/loadCSV",
          stolen.code,
          101,
          before.equals(SqlSecurityAcceptanceIT.snapshot(node.admin)));
      for (String change : Arrays.asList("GRANT", "ALTER", "DROP")) {
        node.user("revoked", AuthType.Read, AuthType.Write);
        Connection old = node.connect("revoked", "password");
        long start = System.nanoTime();
        if (change.equals("GRANT"))
          ok(
              node.admin.client.updateUser(
                  new UpdateUserReq(node.admin.id, "revoked")
                      .setAuths(java.util.EnumSet.of(AuthType.Read))));
        else if (change.equals("ALTER"))
          ok(
              node.admin.client.updateUser(
                  new UpdateUserReq(node.admin.id, "revoked").setPassword("changed")));
        else ok(node.admin.client.deleteUser(new DeleteUserReq(node.admin.id, "revoked")));
        Status status = old.sql("SHOW COLUMNS;").status;
        report.check("REVOCATION/" + change, status.code, 101, true);
        assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5));
        if (!change.equals("DROP"))
          ok(node.admin.client.deleteUser(new DeleteUserReq(node.admin.id, "revoked")));
      }
      SecurityTestEnvironment.Node second = env.node(0, secure("creator", "required"));
      second.start();
      try (Connection raw = second.raw()) {
        Status status =
            raw.client.executeSql(new ExecuteSqlReq(node.admin.id, "SHOW COLUMNS;")).status;
        report.check("SESSION/foreign-node/executeSql", status.code, 101, true);
      }
    }
  }
}
