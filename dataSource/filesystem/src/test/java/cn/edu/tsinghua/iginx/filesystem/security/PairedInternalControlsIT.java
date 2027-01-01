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

import cn.edu.tsinghua.iginx.filesystem.thrift.*;
import java.nio.ByteBuffer;
import java.util.*;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.transport.TSocket;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

public class PairedInternalControlsIT {
  @Test
  @Timeout(value = 120, threadMode = SEPARATE_THREAD)
  public void allFourInternalMethodsRejectMissingAndIncorrectCredentials() throws Exception {
    try (SecurityTestEnvironment env = new SecurityTestEnvironment();
        PairedControlReport report = new PairedControlReport("internal")) {
      SecurityTestEnvironment.Node node = env.node(0, secure("creator", "required"));
      node.start();
      for (String credential : Arrays.asList(null, "incorrect-credential"))
        for (int method = 0; method < 4; method++) {
          node.admin.execute("INSERT INTO physical (key,a) VALUES (1,11),(2,22);");
          Map<DataUnit, RawDataSet> before = ClusterTestFixture.physical(node, SECRET);
          assertFalse(before.isEmpty());
          DataUnit unit = before.keySet().iterator().next();
          String outcome = "accepted";
          try (TSocket socket = new TSocket("127.0.0.1", node.filesystem, 5000)) {
            socket.open();
            FileSystemRpc.Client client = new FileSystemRpc.Client(new TBinaryProtocol(socket));
            RawDataTarget target =
                new RawDataTarget().setPatterns(Arrays.asList("*")).setCredential(credential);
            RawInserted inserted =
                new RawInserted(
                        Arrays.asList("physical.a"),
                        Arrays.asList(Collections.emptyMap()),
                        ByteBuffer.allocate(8).putLong(0, 3),
                        Arrays.asList(ByteBuffer.allocate(8).putLong(0, 33)),
                        Arrays.asList(ByteBuffer.wrap(new byte[] {1})),
                        Arrays.asList("LONG"),
                        "Row")
                    .setCredential(credential);
            try {
              switch (method) {
                case 0:
                  assertFalse(
                      client
                          .getUnits(new RawPrefix().setPrefix("").setCredential(credential))
                          .isEmpty());
                  break;
                case 1:
                  assertFalse(client.query(unit, target, new RawAggregate()).rows.isEmpty());
                  break;
                case 2:
                  client.insert(unit, inserted);
                  break;
                default:
                  client.delete(unit, target);
              }
            } catch (RpcException denied) {
              assertTrue(denied.getMessage().contains("authentication"), denied.getMessage());
              outcome = "denied";
            }
          }
          report.check(
              "INTERNAL/" + (credential == null ? "missing" : "wrong") + "/" + method,
              outcome,
              "denied",
              before.equals(ClusterTestFixture.physical(node, SECRET)));
        }
    }
  }
}
