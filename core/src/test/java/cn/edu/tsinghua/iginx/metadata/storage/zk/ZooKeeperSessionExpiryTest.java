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
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import cn.edu.tsinghua.iginx.utils.JsonUtils;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.data.Stat;
import org.apache.zookeeper.server.ServerCnxnFactory;
import org.apache.zookeeper.server.ZooKeeperServer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * An IGinX that is too busy to answer ZooKeeper in time loses its session, and with it the
 * ephemeral nodes that make it a member of the cluster. It has to become a member again.
 */
public class ZooKeeperSessionExpiryTest {

  private static final String INFO = "/iginx/info/node%010d";
  private static final String PEERS = "/iginx/connection-iginx/node%010d";
  private static final String ENGINES = "/iginx/connection-storage/node%010d";

  private final Config config = ConfigDescriptor.getInstance().getConfig();
  private final String configuredConnection = config.getZookeeperConnectionString();
  private final List<ZooKeeperMetaStorage> storages = new ArrayList<>();
  private final List<CuratorFramework> clients = new ArrayList<>();
  private ZooKeeperServer server;
  private ServerCnxnFactory factory;
  private CuratorFramework observer;

  @Before
  public void start() throws Exception {
    Path directory = Files.createTempDirectory("iginx-session-expiry-");
    server =
        new ZooKeeperServer(
            directory.resolve("snap").toFile(), directory.resolve("log").toFile(), 2000);
    factory = ServerCnxnFactory.createFactory(new InetSocketAddress("127.0.0.1", 0), 100);
    factory.startup(server);
    config.setZookeeperConnectionString("127.0.0.1:" + factory.getLocalPort());
    observer = client();
  }

  @After
  public void stop() {
    config.setZookeeperConnectionString(configuredConnection);
    for (ZooKeeperMetaStorage storage : storages) storage.close();
    for (CuratorFramework client : clients) client.close();
    if (factory != null) factory.shutdown();
    if (server != null) server.shutdown();
  }

  private CuratorFramework client() throws Exception {
    CuratorFramework client =
        CuratorFrameworkFactory.newClient(
            "127.0.0.1:" + factory.getLocalPort(), new ExponentialBackoffRetry(20, 2));
    clients.add(client);
    client.start();
    assertTrue(client.blockUntilConnected(10, TimeUnit.SECONDS));
    return client;
  }

  private ZooKeeperMetaStorage storage(List<String> membership) throws Exception {
    ZooKeeperMetaStorage storage = new ZooKeeperMetaStorage();
    storages.add(storage);
    storage.registerIginxChangeHook(
        (id, iginx) -> membership.add(id + (iginx == null ? " left" : " at " + iginx.getPort())));
    storage.loadIginx();
    return storage;
  }

  private static long register(ZooKeeperMetaStorage storage, int port) throws Exception {
    return storage
        .registerIginx(new IginxMeta(0, "127.0.0.1", port, Collections.emptyMap()))
        .getId();
  }

  private static StorageEngineMeta engine(int port) {
    return new StorageEngineMeta(
        -1, "127.0.0.1", port, new HashMap<>(), StorageEngineType.filesystem, 0);
  }

  private long owner(String path) throws Exception {
    Stat stat = observer.checkExists().forPath(path);
    return stat == null ? 0 : stat.getEphemeralOwner();
  }

  private String content(String path) throws Exception {
    try {
      return new String(observer.getData().forPath(path), StandardCharsets.UTF_8);
    } catch (KeeperException.NoNodeException absent) {
      return null;
    }
  }

  private static void await(String expectation, Callable<Boolean> condition) throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (!condition.call()) {
      assertTrue(expectation, System.nanoTime() < end);
      Thread.sleep(20);
    }
  }

  /** Expires the session of an IGinX on the server and waits until it is a member again. */
  private void expire(long id) throws Exception {
    String path = String.format(INFO, id);
    long expired = owner(path);
    assertNotEquals(0, expired);
    server.closeSession(expired);
    await(
        path + " was not restored under a new session",
        () -> owner(path) != 0 && owner(path) != expired);
  }

  @Test(timeout = 60000)
  public void membershipIsRestoredUnderTheSameId() throws Exception {
    List<String> membership = new CopyOnWriteArrayList<>();
    ZooKeeperMetaStorage storage = storage(membership);
    long id = register(storage, 6888);
    storage.refreshAchievableIginx(new IginxMeta(id, "127.0.0.1", 6888, Collections.emptyMap()));
    List<StorageEngineMeta> engines = Arrays.asList(engine(6668), engine(6669));
    storage.loadStorageEngine(engines);
    storage.addStorageConnection(id, engines);

    List<String> paths = new ArrayList<>();
    List<String> contents = new ArrayList<>();
    for (String format : Arrays.asList(INFO, PEERS, ENGINES)) {
      paths.add(String.format(format, id));
      contents.add(content(String.format(format, id)));
    }
    assertEquals("[]", contents.get(1));
    assertEquals("[0,1]", contents.get(2));

    // More than once: the restored nodes must be restorable as well.
    for (int round = 0; round < 2; round++) {
      long expired = owner(paths.get(0));
      expire(id);
      for (int i = 0; i < paths.size(); i++) {
        String path = paths.get(i);
        await(path + " was not restored", () -> owner(path) != 0 && owner(path) != expired);
        assertEquals(contents.get(i), content(path));
      }
    }
    assertEquals(1, observer.getChildren().forPath("/iginx/info").size());
    assertFalse("It must not drop itself: " + membership, membership.contains(id + " left"));
  }

  @Test(timeout = 60000)
  public void peersSeeTheMemberReturn() throws Exception {
    List<String> seenByPeer = new CopyOnWriteArrayList<>();
    ZooKeeperMetaStorage busy = storage(new CopyOnWriteArrayList<>());
    ZooKeeperMetaStorage peer = storage(seenByPeer);
    long id = register(busy, 6888);
    register(peer, 6889);
    await("The peer did not see it join", () -> seenByPeer.contains(id + " at 6888"));
    seenByPeer.clear();

    expire(id);

    await("The peer did not see it return", () -> seenByPeer.contains(id + " at 6888"));
    assertEquals(Arrays.asList(id + " left", id + " at 6888"), seenByPeer);
  }

  @Test(timeout = 60000)
  public void memberThatAppearsWithItsContentIsReported() throws Exception {
    List<String> membership = new CopyOnWriteArrayList<>();
    register(storage(membership), 6888);
    observer
        .create()
        .withMode(CreateMode.EPHEMERAL)
        .forPath(
            String.format(INFO, 7),
            JsonUtils.toJson(new IginxMeta(7, "127.0.0.1", 6889, Collections.emptyMap())));
    await("The member was not reported", () -> membership.contains("7 at 6889"));
  }

  @Test(timeout = 60000)
  public void storageConnectionsChangedAroundTheExpiryAreKept() throws Exception {
    ZooKeeperMetaStorage storage = storage(new CopyOnWriteArrayList<>());
    long id = register(storage, 6888);
    List<StorageEngineMeta> engines = Arrays.asList(engine(6668), engine(6669), engine(6670));
    storage.loadStorageEngine(engines);
    storage.addStorageConnection(id, engines.subList(0, 2));
    String path = String.format(ENGINES, id);
    long expired = owner(path);

    // The nodes may or may not have been restored when the third one is recorded.
    server.closeSession(expired);
    storage.addStorageConnection(id, engines.subList(2, 3));
    await("Connections were lost", () -> owner(path) != expired && "[0,1,2]".equals(content(path)));

    storage.removeDummyStorageEngine(id, 1, true);
    assertEquals("[0,2]", content(path));
    long removed = owner(path);
    expire(id);
    await(path + " was not restored", () -> owner(path) != 0 && owner(path) != removed);
    assertEquals("A removed connection must stay removed", "[0,2]", content(path));
  }

  @Test(timeout = 60000)
  public void nodeOfTheAbandonedSessionIsReplaced() throws Exception {
    // This side can give a session up before the server does, which still holds its nodes then.
    String path = String.format(INFO, 0);
    CuratorFramework abandoned = client();
    abandoned
        .create()
        .creatingParentsIfNeeded()
        .withMode(CreateMode.EPHEMERAL)
        .forPath(path, new byte[] {1});
    CuratorFramework current = client();
    EphemeralNodes nodes = new EphemeralNodes(current);
    try {
      nodes.publish(path, new byte[] {1});
      long session = current.getZookeeperClient().getZooKeeper().getSessionId();
      assertEquals(session, owner(path));
      abandoned.close();
      assertEquals("It must outlive the abandoned session", session, owner(path));
    } finally {
      nodes.close();
    }
  }

  @Test(timeout = 60000)
  public void leadershipEndsWithTheSession() throws Exception {
    ZooKeeperMetaStorage busy = storage(new CopyOnWriteArrayList<>());
    ZooKeeperMetaStorage peer = storage(new CopyOnWriteArrayList<>());
    long id = register(busy, 6888);
    register(peer, 6889);
    assertTrue(busy.election());
    assertFalse(peer.election());

    expire(id);

    assertTrue("Nobody holds the leadership", peer.election());
    assertFalse("Two IGinX must not lead at once", busy.election());
  }
}
