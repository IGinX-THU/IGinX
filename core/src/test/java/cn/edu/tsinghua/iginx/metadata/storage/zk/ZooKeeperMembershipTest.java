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

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.metadata.entity.IginxMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import cn.edu.tsinghua.iginx.utils.JsonUtils;
import cn.edu.tsinghua.iginx.utils.ServerFolder;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.*;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.server.ServerCnxnFactory;
import org.apache.zookeeper.server.ZooKeeperServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

public class ZooKeeperMembershipTest {
  @RegisterExtension public ServerFolder temp = new ServerFolder();

  private ZooKeeperServer server;
  private ServerCnxnFactory factory;
  private final List<CuratorFramework> clients = new ArrayList<>();

  @BeforeEach
  public void start() throws Exception {
    Path directory = temp.getRoot();
    server =
        new ZooKeeperServer(
            directory.resolve("snap").toFile(), directory.resolve("log").toFile(), 2000);
    factory = ServerCnxnFactory.createFactory(new InetSocketAddress("127.0.0.1", 0), 100);
    factory.startup(server);
  }

  private CuratorFramework client() throws Exception {
    CuratorFramework client =
        CuratorFrameworkFactory.newClient(
            "127.0.0.1:" + factory.getLocalPort(), new ExponentialBackoffRetry(20, 2));
    clients.add(client);
    client.start();
    assertTrue(client.blockUntilConnected(5, TimeUnit.SECONDS));
    return client;
  }

  @AfterEach
  public void stop() throws Exception {
    for (CuratorFramework client : clients) client.close();
    if (factory != null) factory.shutdown();
    if (server != null) {
      server.shutdown();
      server.getZKDatabase().close(); // shutdown() leaves the transaction log open
    }
  }

  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void departureBetweenListingAndReadingPreservesOtherMembers() throws Exception {
    CuratorFramework observer = client();
    CuratorFramework departing = client();
    departing
        .create()
        .creatingParentsIfNeeded()
        .withMode(CreateMode.EPHEMERAL)
        .forPath(
            "/iginx/info/node0",
            JsonUtils.toJson(new IginxMeta(0, "127.0.0.1", 6888, Collections.emptyMap())));
    observer
        .create()
        .withMode(CreateMode.EPHEMERAL)
        .forPath(
            "/iginx/info/node1",
            JsonUtils.toJson(new IginxMeta(1, "127.0.0.1", 6889, Collections.emptyMap())));
    List<String> snapshot = observer.getChildren().forPath("/iginx/info");
    assertEquals(2, snapshot.size());
    departing.close();
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (observer.checkExists().forPath("/iginx/info/node0") != null) {
      assertTrue(System.nanoTime() < end, "Ephemeral member did not depart");
      Thread.sleep(10);
    }
    Map<Long, IginxMeta> members = ZooKeeperMetaStorage.readIginxMembers(observer, snapshot);
    assertEquals(Collections.singleton(1L), members.keySet());
    assertEquals(6889, members.get(1L).getPort());
  }

  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void permissionFailureIsNotTreatedAsDeparture() throws Exception {
    CuratorFramework owner = client();
    owner
        .getZookeeperClient()
        .getZooKeeper()
        .addAuthInfo("digest", "owner:secret".getBytes(StandardCharsets.UTF_8));
    owner.create().creatingParentsIfNeeded().forPath("/iginx/info");
    owner
        .create()
        .withMode(CreateMode.EPHEMERAL)
        .withACL(ZooDefs.Ids.CREATOR_ALL_ACL)
        .forPath(
            "/iginx/info/node0",
            JsonUtils.toJson(new IginxMeta(0, "127.0.0.1", 6888, Collections.emptyMap())));
    CuratorFramework anonymous = client();
    try {
      ZooKeeperMetaStorage.readIginxMembers(
          anonymous, anonymous.getChildren().forPath("/iginx/info"));
      fail("An unreadable live member must fail closed");
    } catch (KeeperException.NoAuthException expected) {
      // Only NoNode from a departed member may be ignored.
    }
  }

  private void departedConnectionsAreIgnored(String parent) throws Exception {
    CuratorFramework observer = client();
    CuratorFramework departing = client();
    departing
        .create()
        .creatingParentsIfNeeded()
        .withMode(CreateMode.EPHEMERAL)
        .forPath(parent + "/node0", JsonUtils.toJson(new long[] {10}));
    observer
        .create()
        .withMode(CreateMode.EPHEMERAL)
        .forPath(parent + "/node1", JsonUtils.toJson(new long[] {10, 11}));
    List<String> snapshot = observer.getChildren().forPath(parent);
    assertEquals(2, snapshot.size());
    departing.close();
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (observer.checkExists().forPath(parent + "/node0") != null) {
      assertTrue(System.nanoTime() < end, "Ephemeral connections did not depart");
      Thread.sleep(10);
    }
    Map<Long, Set<Long>> connections =
        ZooKeeperMetaStorage.readConnections(observer, parent, snapshot);
    assertEquals(Collections.singleton(1L), connections.keySet());
    assertEquals(new HashSet<>(Arrays.asList(10L, 11L)), connections.get(1L));
  }

  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void storageConnectionsSurviveDepartureDuringSnapshot() throws Exception {
    departedConnectionsAreIgnored("/iginx/connection-storage");
  }

  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void peerConnectionsSurviveDepartureDuringSnapshot() throws Exception {
    departedConnectionsAreIgnored("/iginx/connection-iginx");
  }

  private void unreadableConnectionsFail(String parent) throws Exception {
    CuratorFramework owner = client();
    owner
        .getZookeeperClient()
        .getZooKeeper()
        .addAuthInfo("digest", "owner:secret".getBytes(StandardCharsets.UTF_8));
    owner.create().creatingParentsIfNeeded().forPath(parent);
    owner
        .create()
        .withMode(CreateMode.EPHEMERAL)
        .withACL(ZooDefs.Ids.CREATOR_ALL_ACL)
        .forPath(parent + "/node0", JsonUtils.toJson(new long[] {10}));
    CuratorFramework anonymous = client();
    try {
      ZooKeeperMetaStorage.readConnections(
          anonymous, parent, anonymous.getChildren().forPath(parent));
      fail("An unreadable live connection record must fail closed");
    } catch (KeeperException.NoAuthException expected) {
      // Losing read permission must not turn live connections into an empty snapshot.
    }
  }

  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void storageConnectionPermissionFailurePropagates() throws Exception {
    unreadableConnectionsFail("/iginx/connection-storage");
  }

  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void peerConnectionPermissionFailurePropagates() throws Exception {
    unreadableConnectionsFail("/iginx/connection-iginx");
  }

  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void storageIdsRemainCanonicalAndSurviveUnsortedLegacyRecords() throws Exception {
    CuratorFramework owner = client();
    ZooKeeperMetaStorage store = new ZooKeeperMetaStorage(owner);
    assertTrue(store.refreshClusterStorageConnections().isEmpty());
    List<StorageEngineMeta> engines = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      StorageEngineMeta meta =
          new StorageEngineMeta(
              0,
              "127.0.0.1",
              22000 + i,
              false,
              null,
              false,
              new HashMap<>(),
              StorageEngineType.filesystem,
              0);
      store.addStorageEngine(10L, meta);
      engines.add(meta);
    }
    long a = engines.get(0).getId(), b = engines.get(1).getId(), c = engines.get(2).getId();
    String parent = "/iginx/connection-storage";
    String path = parent + "/" + owner.getChildren().forPath(parent).get(0);
    long session = owner.checkExists().forPath(path).getEphemeralOwner();
    assertNotEquals(0, session);
    owner.setData().forPath(path, JsonUtils.toJson(new long[] {c, a, a, b}));
    store.addStorageConnection(10L, engines);
    assertArrayEquals(
        new long[] {a, b, c}, JsonUtils.fromJson(owner.getData().forPath(path), long[].class));
    owner.setData().forPath(path, JsonUtils.toJson(new long[] {c, a, a, b, c}));
    store.addStorageConnection(20L, Collections.singletonList(engines.get(2)));
    store.removeDummyStorageEngine(10L, c, false);
    assertArrayEquals(
        new long[] {a, b}, JsonUtils.fromJson(owner.getData().forPath(path), long[].class));
    assertEquals(session, owner.checkExists().forPath(path).getEphemeralOwner());
    assertEquals(Collections.singleton(c), store.refreshClusterStorageConnections().get(20L));
    store.removeDummyStorageEngine(20L, c, false);
    assertFalse(store.refreshClusterStorageConnections().containsKey(20L));
    store.addStorageConnection(30L, Arrays.asList(engines.get(1), engines.get(0)));
    store.removeDummyStorageEngine(10L, a, true);
    assertEquals(Collections.singleton(b), store.refreshClusterStorageConnections().get(30L));
    assertEquals(Collections.singleton(b), store.refreshClusterStorageConnections().get(10L));
  }

  private static IginxMeta member(int port) {
    return new IginxMeta(0, "127.0.0.1", port, Collections.emptyMap());
  }

  private void awaitTrue(String message, java.util.concurrent.Callable<Boolean> condition)
      throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (!condition.call()) {
      assertTrue(System.nanoTime() < end, message);
      Thread.sleep(20);
    }
  }

  /** The record of a node dies with its session; the node puts it back under the id it has. */
  @Test
  @Timeout(value = 60, threadMode = SEPARATE_THREAD)
  public void nodeWhoseSessionExpiredRegistersAgainUnderTheSameId() throws Exception {
    CuratorFramework observerClient = client();
    ZooKeeperMetaStorage observer = new ZooKeeperMetaStorage(observerClient);
    List<String> seen = new java.util.concurrent.CopyOnWriteArrayList<>();
    observer.registerIginxChangeHook(
        (id, iginx) -> seen.add(iginx == null ? "left " + id : "joined " + id));
    observer.loadIginx();

    CuratorFramework nodeClient = client();
    ZooKeeperMetaStorage node = new ZooKeeperMetaStorage(nodeClient);
    java.util.concurrent.CountDownLatch restored = new java.util.concurrent.CountDownLatch(1);
    node.registerSessionRecoveryHook(restored::countDown);
    IginxMeta self = node.registerIginx(member(6888));
    String record = String.format("/iginx/info/node%010d", self.getId());
    node.updateAchievableIginx(self, new HashSet<>(Arrays.asList(7L)));
    assertFalse(node.ensureIginxRegistered(self), "a record that is there is left alone");
    awaitTrue(
        "the observer did not see the node join", () -> seen.contains("joined " + self.getId()));

    long expired = nodeClient.getZookeeperClient().getZooKeeper().getSessionId();
    server.closeSession(expired);
    assertTrue(restored.await(30, TimeUnit.SECONDS), "the client was not told");
    awaitTrue("the record did not go", () -> seen.contains("left " + self.getId()));
    assertNull(observerClient.checkExists().forPath(record));
    seen.clear();

    assertTrue(node.ensureIginxRegistered(self));
    org.apache.zookeeper.data.Stat stat = observerClient.checkExists().forPath(record);
    assertNotNull(stat);
    assertEquals(
        nodeClient.getZookeeperClient().getZooKeeper().getSessionId(), stat.getEphemeralOwner());
    assertNotEquals(expired, stat.getEphemeralOwner());
    IginxMeta back = JsonUtils.fromJson(observerClient.getData().forPath(record), IginxMeta.class);
    assertEquals(self.getId(), back.getId());
    assertEquals(6888, back.getPort());
    awaitTrue("the others did not see it come back", () -> seen.contains("joined " + self.getId()));
    assertFalse(node.ensureIginxRegistered(self));

    // the record of the reachable peers was bound to the old session as well
    node.updateAchievableIginx(self, new HashSet<>(Arrays.asList(7L, 8L)));
    assertEquals(
        new HashSet<>(Arrays.asList(7L, 8L)),
        node.refreshClusterIginxConnectivity().get(self.getId()));
  }

  /** It used to create the node each time, and failed the second time. */
  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void reachablePeersCanBeRecordedMoreThanOnce() throws Exception {
    ZooKeeperMetaStorage node = new ZooKeeperMetaStorage(client());
    IginxMeta self = node.registerIginx(member(6888));
    node.refreshAchievableIginx(self);
    node.refreshAchievableIginx(self);
    node.updateAchievableIginx(self, new HashSet<>(Arrays.asList(3L, 2L)));
    node.updateAchievableIginx(self, Collections.emptySet());
    node.updateAchievableIginx(self, new HashSet<>(Arrays.asList(2L)));
    assertEquals(
        Collections.singleton(2L), node.refreshClusterIginxConnectivity().get(self.getId()));
  }

  /** A record left by a session that the server has not expired yet would vanish later. */
  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void recordOfAnEarlierSessionIsReplaced() throws Exception {
    CuratorFramework earlier = client();
    ZooKeeperMetaStorage before = new ZooKeeperMetaStorage(earlier);
    IginxMeta self = before.registerIginx(member(6888));
    String record = String.format("/iginx/info/node%010d", self.getId());

    CuratorFramework current = client();
    ZooKeeperMetaStorage now = new ZooKeeperMetaStorage(current);
    assertTrue(now.ensureIginxRegistered(self));
    assertEquals(
        current.getZookeeperClient().getZooKeeper().getSessionId(),
        current.checkExists().forPath(record).getEphemeralOwner());
    earlier.close(); // the old session ends: the record must stay
    Thread.sleep(500);
    assertNotNull(current.checkExists().forPath(record));
  }
}
