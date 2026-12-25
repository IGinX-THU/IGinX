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
package cn.edu.tsinghua.iginx.metadata.storage.zk;

import cn.edu.tsinghua.iginx.security.SecurityConfig;
import java.util.Arrays;
import java.util.List;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.api.ACLProvider;
import org.apache.curator.retry.RetryForever;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.client.ConnectStringParser;
import org.apache.zookeeper.data.ACL;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The root path in the address of ZooKeeper, such as {@code /iginx} in {@code zk1:2181/iginx}.
 *
 * <p>ZooKeeper does not create it. A client whose root path is missing connects, but can not create
 * any node, and taking a lock then retries forever without logging anything.
 */
final class ZooKeeperRootPath {

  private static final Logger LOGGER = LoggerFactory.getLogger(ZooKeeperRootPath.class);

  /** What {@link ZooKeeperAclMigration} expects of the root. */
  private static final List<ACL> CREATOR_ROOT_ACL =
      Arrays.asList(
          new ACL(ZooDefs.Perms.READ, ZooDefs.Ids.ANYONE_ID_UNSAFE),
          new ACL(ZooDefs.Perms.ALL, ZooDefs.Ids.AUTH_IDS));

  private ZooKeeperRootPath() {}

  /**
   * Creates the root path if the address has one and it is missing. Waits for ZooKeeper to be
   * reachable. An existing root path is left as it is.
   *
   * @throws IllegalStateException if the root path is missing and can not be created
   */
  static void ensureExists(String connectString, SecurityConfig security) {
    String rootPath = new ConnectStringParser(connectString).getChrootPath();
    if (rootPath == null) {
      return;
    }
    String servers = connectString.substring(0, connectString.indexOf('/'));
    CuratorFrameworkFactory.Builder builder =
        ZooKeeperSecurity.configure(CuratorFrameworkFactory.builder(), security)
            .connectString(servers)
            .connectionTimeoutMs(15000)
            .retryPolicy(new RetryForever(1000));
    if ("creator".equals(security.get("zookeeper.acl"))) {
      builder.aclProvider(
          new ACLProvider() {
            @Override
            public List<ACL> getDefaultAcl() {
              return CREATOR_ROOT_ACL;
            }

            @Override
            public List<ACL> getAclForPath(String path) {
              return CREATOR_ROOT_ACL;
            }
          });
    }
    try (CuratorFramework client = builder.build()) {
      client.start();
      if (exists(client, rootPath)) {
        return;
      }
      client
          .create()
          .creatingParentsIfNeeded()
          .withMode(CreateMode.PERSISTENT)
          .forPath(rootPath, new byte[0]);
      LOGGER.info("created the root path {} in ZooKeeper", rootPath);
    } catch (KeeperException.NodeExistsException e) {
      // Another IGinX that is starting has just created it.
    } catch (Exception e) {
      throw new IllegalStateException(
          "The root path "
              + rootPath
              + " of zookeeperConnectionString does not exist in ZooKeeper and can not be created",
          e);
    }
  }

  private static boolean exists(CuratorFramework client, String path) throws Exception {
    try {
      return client.checkExists().forPath(path) != null;
    } catch (KeeperException.NoAuthException e) {
      // ZooKeeper 3.9 answers this for a node that exists but may not be read.
      return true;
    }
  }
}
