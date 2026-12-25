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

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.conf.Config;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.metadata.entity.IginxMeta;
import cn.edu.tsinghua.iginx.security.SecurityConfig;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.data.ACL;
import org.apache.zookeeper.data.Stat;
import org.apache.zookeeper.server.ServerCnxnFactory;
import org.apache.zookeeper.server.ZooKeeperServer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/** The root path in the address of ZooKeeper, which ZooKeeper does not create by itself. */
public class ZooKeeperRootPathTest {

  private final Config config = ConfigDescriptor.getInstance().getConfig();

  private final List<CuratorFramework> clients = new ArrayList<>();

  private String configuredConnection;

  private Path directory;

  private ZooKeeperServer server;

  private ServerCnxnFactory factory;

  private String servers;

  private CuratorFramework admin;

  @Before
  public void start() throws Exception {
    configuredConnection = config.getZookeeperConnectionString();
    directory = Files.createTempDirectory("iginx-zk-root-");
    startServer(0);
    servers = "127.0.0.1:" + factory.getLocalPort();
    admin = connect(servers, security(null));
  }

  private void startServer(int port) throws Exception {
    server =
        new ZooKeeperServer(
            directory.resolve("snap").toFile(), directory.resolve("log").toFile(), 2000);
    factory = ServerCnxnFactory.createFactory(new InetSocketAddress("127.0.0.1", port), 100);
    factory.startup(server);
  }

  @After
  public void stop() {
    config.setZookeeperConnectionString(configuredConnection);
    clients.forEach(CuratorFramework::close);
    factory.shutdown();
    server.shutdown();
  }

  private SecurityConfig security(String acl) throws Exception {
    Path file = directory.resolve("security-" + acl + ".properties");
    if (acl != null) {
      Files.write(
          file,
          ("zookeeper.user=meta\nzookeeper.password=123456789012345678901234\nzookeeper.acl=" + acl)
              .getBytes(StandardCharsets.UTF_8));
      if (Files.getFileStore(file).supportsFileAttributeView("posix")) {
        Files.setPosixFilePermissions(
            file, EnumSet.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE));
      }
    }
    return SecurityConfig.load(file);
  }

  private CuratorFramework connect(String connectString, SecurityConfig security) throws Exception {
    CuratorFramework client =
        ZooKeeperSecurity.configure(
                CuratorFrameworkFactory.builder()
                    .connectString(connectString)
                    .retryPolicy(new ExponentialBackoffRetry(50, 2)),
                security)
            .build();
    clients.add(client);
    client.start();
    assertTrue(client.blockUntilConnected(10, TimeUnit.SECONDS));
    return client;
  }

  /** Does what an IGinX does first when it starts. */
  private long join(String connectString, int port) throws Exception {
    ZooKeeperMetaStorage storage;
    synchronized (config) {
      config.setZookeeperConnectionString(connectString);
      storage = new ZooKeeperMetaStorage();
    }
    Field client = ZooKeeperMetaStorage.class.getDeclaredField("client");
    client.setAccessible(true);
    synchronized (clients) {
      clients.add((CuratorFramework) client.get(storage));
    }
    storage.loadIginx();
    return storage.registerIginx(new IginxMeta(0, "127.0.0.1", port, new HashMap<>())).getId();
  }

  private List<String> members(String root) throws Exception {
    return admin.getChildren().forPath(root + "/iginx/info");
  }

  @Test(timeout = 30000)
  public void missingRootPathIsCreated() throws Exception {
    join(servers + "/xxx", 6888);
    assertEquals(1, members("/xxx").size());
    assertNull(admin.checkExists().forPath("/iginx"));
    Stat root = admin.checkExists().forPath("/xxx");
    assertEquals("must outlive its creator", 0, root.getEphemeralOwner());
    assertFalse(server.getZKDatabase().getDataTree().getContainers().contains("/xxx"));
    assertEquals(ZooDefs.Ids.OPEN_ACL_UNSAFE, admin.getACL().forPath("/xxx"));
  }

  @Test(timeout = 30000)
  public void missingRootPathOfSeveralLevelsIsCreated() throws Exception {
    admin.create().forPath("/a", new byte[] {1});
    join(servers + "/a/b/c", 6888);
    assertEquals(1, members("/a/b/c").size());
    assertArrayEquals(new byte[] {1}, admin.getData().forPath("/a"));
  }

  @Test(timeout = 60000)
  public void nodesStartingTogetherShareTheRootPath() throws Exception {
    int nodes = 6;
    ExecutorService pool = Executors.newFixedThreadPool(nodes);
    try {
      List<Future<Long>> ids = new ArrayList<>();
      for (int i = 0; i < nodes; i++) {
        int port = 6888 + i;
        ids.add(pool.submit(() -> join(servers + "/a/b", port)));
      }
      List<Long> distinct = new ArrayList<>();
      for (Future<Long> id : ids) {
        assertFalse(distinct.contains(id.get()));
        distinct.add(id.get());
      }
      assertEquals(nodes, members("/a/b").size());
    } finally {
      pool.shutdownNow();
    }
  }

  @Test(timeout = 30000)
  public void existingRootPathIsLeftAsItIs() throws Exception {
    // Even if IGinX may not read it: its permissions on the nodes below can be different.
    CuratorFramework other = connect(servers, security("open"));
    other
        .create()
        .withACL(ZooDefs.Ids.CREATOR_ALL_ACL)
        .forPath("/xxx", "kept".getBytes(StandardCharsets.UTF_8));
    Stat before = other.checkExists().forPath("/xxx");
    List<ACL> acl = other.getACL().forPath("/xxx");
    ZooKeeperRootPath.ensureExists(servers + "/xxx", security(null));
    assertEquals(before, other.checkExists().forPath("/xxx"));
    assertEquals(acl, other.getACL().forPath("/xxx"));
    assertArrayEquals("kept".getBytes(StandardCharsets.UTF_8), other.getData().forPath("/xxx"));
  }

  @Test(timeout = 30000)
  public void addressWithoutRootPathNeedsNothing() throws Exception {
    List<String> before = admin.getChildren().forPath("/");
    ZooKeeperRootPath.ensureExists(servers, security(null));
    ZooKeeperRootPath.ensureExists(servers + "/", security(null));
    assertEquals(before, admin.getChildren().forPath("/"));
  }

  @Test(timeout = 30000)
  public void rootPathThatCannotBeCreatedIsReported() throws Exception {
    admin.create().withACL(ZooDefs.Ids.READ_ACL_UNSAFE).forPath("/readonly");
    try {
      ZooKeeperRootPath.ensureExists(servers + "/readonly/xxx", security(null));
      fail("IGinX would start without its root path");
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("/readonly/xxx"));
      assertTrue(
          String.valueOf(e.getCause()), e.getCause() instanceof KeeperException.NoAuthException);
    }
  }

  @Test(timeout = 60000)
  public void waitsForZooKeeperToStart() throws Exception {
    int port;
    try (ServerSocket socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }
    CountDownLatch created = new CountDownLatch(1);
    SecurityConfig security = security(null);
    Thread iginx =
        new Thread(
            () -> {
              ZooKeeperRootPath.ensureExists("127.0.0.1:" + port + "/xxx", security);
              created.countDown();
            });
    iginx.start();
    assertFalse(created.await(2, TimeUnit.SECONDS));
    factory.shutdown();
    server.shutdown();
    startServer(port);
    assertTrue(created.await(40, TimeUnit.SECONDS));
    CuratorFramework client = connect("127.0.0.1:" + port, security);
    assertNotNull(client.checkExists().forPath("/xxx"));
  }

  @Test(timeout = 30000)
  public void createdRootPathFollowsTheAclPolicy() throws Exception {
    SecurityConfig creator = security("creator");
    ZooKeeperRootPath.ensureExists(servers + "/a/creator", creator);
    CuratorFramework owner = connect(servers + "/a/creator", creator);
    owner.create().creatingParentsIfNeeded().forPath("/user/u");
    assertEquals(0, ZooKeeperAclMigration.run(owner, creator, "check"));
    for (String path : Arrays.asList("/a", "/a/creator")) {
      assertNotNull(admin.getChildren().forPath(path)); // anyone may list the root, as before
      try {
        admin.create().forPath(path + "/forbidden");
        fail("Unauthenticated create in " + path);
      } catch (KeeperException.NoAuthException expected) {
        // only the account of IGinX may
      }
    }

    ZooKeeperRootPath.ensureExists(servers + "/open", security("open"));
    assertEquals(ZooDefs.Ids.OPEN_ACL_UNSAFE, admin.getACL().forPath("/open"));
  }

  @Test(timeout = 30000)
  public void aclMigrationStaysInsideTheRootPath() throws Exception {
    SecurityConfig security = security("open");
    admin.create().forPath("/other");
    ZooKeeperRootPath.ensureExists(servers + "/xxx", security);
    CuratorFramework owner = connect(servers + "/xxx", security);
    owner.create().creatingParentsIfNeeded().forPath("/user/u");
    assertEquals(1, ZooKeeperAclMigration.run(owner, security, "check"));
    assertEquals(0, ZooKeeperAclMigration.run(owner, security, "apply"));
    assertEquals(0, ZooKeeperAclMigration.run(owner, security, "check"));
    try {
      admin.getData().forPath("/xxx/user/u");
      fail("Unauthenticated read");
    } catch (KeeperException.NoAuthException expected) {
      // the migration restricted it
    }
    for (String path : Arrays.asList("/", "/other")) {
      assertEquals(path, ZooDefs.Ids.OPEN_ACL_UNSAFE, admin.getACL().forPath(path));
    }
    assertEquals(0, ZooKeeperAclMigration.run(owner, security, "revert"));
    assertEquals(ZooDefs.Ids.OPEN_ACL_UNSAFE, admin.getACL().forPath("/xxx"));
  }
}
