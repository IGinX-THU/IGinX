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

import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.metadata.storage.etcd.EtcdAuthMigration;
import cn.edu.tsinghua.iginx.security.SecurityConfig;
import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.utils.JsonUtils;
import io.etcd.jetcd.*;
import io.etcd.jetcd.options.GetOption;
import java.util.*;
import org.apache.curator.framework.CuratorFramework;

/** Real authenticated metadata, shared by all cluster acceptance scenarios. */
final class AuthenticatedClusterFixture {
  final SecurityTestEnvironment env;
  final String backend = System.getProperty("iginx.security.backend", "zookeeper");
  final EtcdTestServer etcd;
  final Client metadata;
  final CuratorFramework zk;
  final String security;

  AuthenticatedClusterFixture(SecurityTestEnvironment env) throws Exception {
    this.env = env;
    assertTrue(
        Arrays.asList("zookeeper", "etcd").contains(backend), "Unsupported backend " + backend);
    if (backend.equals("etcd")) {
      etcd = new EtcdTestServer(env.directory);
      security = secure("creator", "required") + "etcd.user=iginx\netcd.password=" + SECRET + "\n";
      java.nio.file.Path config = env.directory.resolve("metadata-security.properties");
      privateFile(config, security);
      try (Client bootstrap = client(etcd.endpoint, null)) {
        await(bootstrap.getAuthClient().userAdd(b("root"), b(SECRET)));
        await(bootstrap.getAuthClient().userGrantRole(b("root"), b("root")));
        assertEquals(
            0,
            EtcdAuthMigration.run(bootstrap.getAuthClient(), SecurityConfig.load(config), "apply"));
        await(bootstrap.getAuthClient().authEnable());
        rejected(() -> await(bootstrap.getKVClient().get(b("/user"))));
      } catch (Throwable failure) {
        etcd.close();
        throw failure;
      }
      metadata = client(etcd.endpoint, "iginx");
      zk = null;
      env.resources.add(metadata);
      env.resources.add(etcd);
    } else {
      security = secure("creator", "required");
      zk = ZkSecurityAcceptanceIT.client(env, true);
      env.resources.add(zk);
      etcd = null;
      metadata = null;
    }
  }

  SecurityTestEnvironment.Node node(int replicas) throws Exception {
    SecurityTestEnvironment.Node node = env.node(replicas, security);
    if (etcd != null) {
      node.config.setProperty("metaStorage", "etcd");
      node.config.setProperty("etcdEndpoints", etcd.endpoint);
    }
    return node;
  }

  void start(int replicas) throws Exception {
    for (int i = 0; i < 3; i++) node(replicas).start();
    ClusterTestFixture.waitForCluster(env.nodes.get(0), 3, 3);
  }

  SecurityTestEnvironment.Node primary() throws Exception {
    if (zk != null) return ReplicaNumIT.primary(env, zk);
    List<StorageUnitMeta> units = new ArrayList<>();
    ByteSequence prefix = b("/unit");
    for (KeyValue kv :
        await(metadata.getKVClient().get(prefix, GetOption.newBuilder().withPrefix(prefix).build()))
            .getKvs()) {
      units.add(JsonUtils.fromJson(kv.getValue().getBytes(), StorageUnitMeta.class));
    }
    long engine =
        units.stream()
            .filter(u -> u.isMaster() && !u.isDummy())
            .findFirst()
            .orElseThrow(() -> new AssertionError("No primary unit"))
            .getStorageEngineId();
    Connection admin = env.nodes.get(0).admin;
    for (StorageEngineInfo info :
        admin.client.getClusterInfo(new GetClusterInfoReq(admin.id)).storageEngineInfos)
      if (info.id == engine)
        for (SecurityTestEnvironment.Node node : env.nodes)
          if (node.filesystem == info.port) return node;
    throw new AssertionError("Primary engine not in fixture: " + engine);
  }
}
