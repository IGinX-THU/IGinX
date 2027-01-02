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

import static cn.edu.tsinghua.iginx.filesystem.security.EtcdClusterAuthIT.*;
import static cn.edu.tsinghua.iginx.filesystem.security.SecurityTestEnvironment.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.thrift.AuthType;
import io.etcd.jetcd.Client;
import java.util.*;
import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.KeeperException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

public class PairedMetadataControlsIT {
  @Test
  @Timeout(value = 120, threadMode = SEPARATE_THREAD)
  public void anonymousMetadataReadWriteDeleteAndRootCreation() throws Exception {
    try (SecurityTestEnvironment env = new SecurityTestEnvironment();
        PairedControlReport report = new PairedControlReport("metadata")) {
      SecurityTestEnvironment.Node node = env.node(0, secure("creator", "required"));
      node.start();
      node.user("paired", AuthType.Read);
      try (CuratorFramework owner = ZkSecurityAcceptanceIT.client(env, true);
          CuratorFramework anonymous = ZkSecurityAcceptanceIT.client(env, false)) {
        if (!report.baseline)
          assertEquals(
              0,
              cn.edu.tsinghua.iginx.metadata.storage.zk.ZooKeeperAclMigration.run(
                  owner,
                  cn.edu.tsinghua.iginx.security.SecurityConfig.load(
                      node.home.resolve("security.properties")),
                  "apply"));
        String path = "/user/paired";
        byte[] original = owner.getData().forPath(path);
        for (String operation : Arrays.asList("read", "write", "delete", "root-create")) {
          String outcome = "accepted";
          try {
            switch (operation) {
              case "read":
                assertArrayEquals(original, anonymous.getData().forPath(path));
                break;
              case "write":
                anonymous.setData().forPath(path, original);
                break;
              case "delete":
                anonymous.delete().forPath(path);
                break;
              default:
                anonymous.create().forPath("/paired-unprivileged");
            }
          } catch (KeeperException.NoAuthException expected) {
            outcome = "denied";
          }
          boolean unchanged =
              owner.checkExists().forPath(path) != null
                  && Arrays.equals(original, owner.getData().forPath(path));
          if (operation.equals("root-create"))
            unchanged = owner.checkExists().forPath("/paired-unprivileged") == null;
          report.check("METADATA/zookeeper/anonymous/" + operation, outcome, "denied", unchanged);
          if (owner.checkExists().forPath(path) == null) owner.create().forPath(path, original);
          if (owner.checkExists().forPath("/paired-unprivileged") != null)
            owner.delete().forPath("/paired-unprivileged");
        }
        node.stop();
        for (String metadataPath : ZkSecurityAcceptanceIT.constants()) {
          if (metadataPath.equals("/")) continue;
          if (owner.checkExists().forPath(metadataPath) == null)
            owner.create().creatingParentsIfNeeded().forPath(metadataPath);
        }
        if (!report.baseline)
          assertEquals(
              0,
              cn.edu.tsinghua.iginx.metadata.storage.zk.ZooKeeperAclMigration.run(
                  owner,
                  cn.edu.tsinghua.iginx.security.SecurityConfig.load(
                      node.home.resolve("security.properties")),
                  "apply"));
        for (String metadataPath : ZkSecurityAcceptanceIT.constants()) {
          if (metadataPath.equals("/")) continue;
          byte[] bytes = owner.getData().forPath(metadataPath);
          for (String operation :
              Arrays.asList("read", "list", "create", "write", "delete", "acl")) {
            String outcome = "accepted";
            String child = metadataPath + "/paired-probe";
            try {
              switch (operation) {
                case "read":
                  anonymous.getData().forPath(metadataPath);
                  break;
                case "list":
                  anonymous.getChildren().forPath(metadataPath);
                  break;
                case "create":
                  anonymous.create().forPath(child);
                  break;
                case "write":
                  anonymous.setData().forPath(metadataPath, bytes);
                  break;
                case "delete":
                  anonymous.delete().forPath(metadataPath);
                  break;
                default:
                  anonymous.getACL().forPath(metadataPath);
              }
            } catch (KeeperException.NoAuthException denied) {
              outcome = "denied";
            } catch (KeeperException.NotEmptyException nonempty) {
              outcome = "not-empty";
            }
            boolean unchanged =
                owner.checkExists().forPath(metadataPath) != null
                    && Arrays.equals(bytes, owner.getData().forPath(metadataPath))
                    && owner.checkExists().forPath(child) == null;
            report.check(
                "METADATA/zookeeper/path/" + metadataPath + "/" + operation,
                outcome,
                "denied",
                unchanged);
            if (owner.checkExists().forPath(metadataPath) == null)
              owner.create().forPath(metadataPath, bytes);
            if (owner.checkExists().forPath(child) != null) owner.delete().forPath(child);
          }
        }
      }
    }
    try (SecurityTestEnvironment env = new SecurityTestEnvironment();
        PairedControlReport report = new PairedControlReport("metadata-etcd")) {
      String previous = System.getProperty("iginx.security.backend");
      try {
        System.setProperty("iginx.security.backend", "etcd");
        EtcdTestServer server;
        SecurityTestEnvironment.Node node;
        if (report.baseline) {
          server = new EtcdTestServer(env.directory);
          env.resources.add(server);
          node =
              env.node(
                  0,
                  secure("creator", "required")
                      + "etcd.user=iginx\netcd.password="
                      + SECRET
                      + "\n");
          node.config.setProperty("metaStorage", "etcd");
          node.config.setProperty("etcdEndpoints", server.endpoint);
        } else {
          AuthenticatedClusterFixture cluster = new AuthenticatedClusterFixture(env);
          server = cluster.etcd;
          node = cluster.node(0);
        }
        node.start();
        node.user("paired", AuthType.Read);
        try (Client operator = client(server.endpoint, report.baseline ? null : "root");
            Client anonymous = client(server.endpoint, null);
            Client application = client(server.endpoint, report.baseline ? null : "iginx")) {
          String key = "/userpaired";
          byte[] original =
              await(operator.getKVClient().get(b(key))).getKvs().get(0).getValue().getBytes();
          for (String operation : Arrays.asList("read", "write", "delete")) {
            String outcome = "accepted";
            try {
              if (operation.equals("read"))
                assertEquals(1, await(anonymous.getKVClient().get(b(key))).getCount());
              else if (operation.equals("write"))
                await(
                    anonymous.getKVClient().put(b(key), io.etcd.jetcd.ByteSequence.from(original)));
              else await(anonymous.getKVClient().delete(b(key)));
            } catch (java.util.concurrent.ExecutionException denied) {
              assertAuthFailure(denied);
              outcome = "denied";
            }
            io.etcd.jetcd.kv.GetResponse after = await(operator.getKVClient().get(b(key)));
            report.check(
                "METADATA/etcd/anonymous/" + operation,
                outcome,
                "denied",
                after.getCount() == 1
                    && Arrays.equals(original, after.getKvs().get(0).getValue().getBytes()));
            await(operator.getKVClient().put(b(key), io.etcd.jetcd.ByteSequence.from(original)));
          }
          for (String path :
              Arrays.asList("/other/retained", "/indagent/private", "/application-user", "/")) {
            await(operator.getKVClient().put(b(path), b("retained")));
            for (String operation : Arrays.asList("read", "write", "delete")) {
              String outcome = "accepted";
              try {
                if (operation.equals("read"))
                  assertEquals(1, await(application.getKVClient().get(b(path))).getCount());
                else if (operation.equals("write"))
                  await(application.getKVClient().put(b(path), b("overwritten")));
                else await(application.getKVClient().delete(b(path)));
              } catch (java.util.concurrent.ExecutionException denied) {
                assertAuthFailure(denied);
                outcome = "denied";
              }
              io.etcd.jetcd.kv.GetResponse after = await(operator.getKVClient().get(b(path)));
              report.check(
                  "METADATA/etcd/application/" + path + "/" + operation,
                  outcome,
                  "denied",
                  after.getCount() == 1 && after.getKvs().get(0).getValue().equals(b("retained")));
              await(operator.getKVClient().put(b(path), b("retained")));
            }
          }
        }
      } finally {
        if (previous == null) System.clearProperty("iginx.security.backend");
        else System.setProperty("iginx.security.backend", previous);
      }
    }
  }

  static void assertAuthFailure(Exception error) {
    io.grpc.Status status = io.grpc.Status.fromThrowable(error);
    assertTrue(
        status.getCode() == io.grpc.Status.Code.PERMISSION_DENIED
            || status.getCode() == io.grpc.Status.Code.UNAUTHENTICATED
            || (status.getCode() == io.grpc.Status.Code.INVALID_ARGUMENT
                && "etcdserver: user name is empty".equals(status.getDescription())),
        error.toString());
  }
}
