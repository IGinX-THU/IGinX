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
package cn.edu.tsinghua.iginx.metadata;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.conf.Config;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.metadata.cache.DefaultMetaCache;
import cn.edu.tsinghua.iginx.metadata.cache.IMetaCache;
import cn.edu.tsinghua.iginx.metadata.entity.IginxMeta;
import cn.edu.tsinghua.iginx.metadata.storage.zk.ZooKeeperMetaStorage;
import cn.edu.tsinghua.iginx.utils.ServerFolder;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.server.ServerCnxnFactory;
import org.apache.zookeeper.server.ZooKeeperServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * The membership of two nodes over a real ZooKeeper and real ports: each node has its own meta
 * storage and cache, and reaches a peer if a connection to the port of the peer opens.
 */
public class IginxMembershipZooKeeperTest {

  @RegisterExtension public ServerFolder temp = new ServerFolder();

  private final Config config = ConfigDescriptor.getInstance().getConfig();

  private String configuredConnection;

  private ZooKeeperServer server;

  private ServerCnxnFactory factory;

  private final List<Node> nodes = new ArrayList<>();

  /** What DefaultMetaManager wires together for one node, with short waits. */
  private final class Node {
    final ZooKeeperMetaStorage storage = newStorage();
    final IMetaCache cache = newCache();
    final int port = freePort();
    ServerSocket listener;
    IginxMeta self;
    IginxMembership membership;

    Node() throws Exception {}

    /** Joins the cluster as a node does at startup. The port opens only with {@link #listen}. */
    void join() throws Exception {
      membership =
          new IginxMembership(
              cache,
              storage,
              () -> self.getId(),
              peer -> connects(peer.getPort()),
              engines -> {},
              3,
              2000,
              500,
              1000);
      storage.registerIginxChangeHook(membership::onChange);
      storage.registerSessionRecoveryHook(membership::sessionRestored);
      for (IginxMeta member : storage.loadIginx().values()) cache.addIginx(member);
      self = storage.registerIginx(new IginxMeta(0L, "127.0.0.1", port, new HashMap<>()));
      cache.addIginx(self);
      membership.probeAtStart();
      cache.refreshIginxConnectivity(storage.refreshClusterIginxConnectivity());
      membership.start();
    }

    void listen() throws Exception {
      listener = new ServerSocket(port, 50, InetAddress.getLoopbackAddress());
    }

    void stopListening() throws Exception {
      listener.close();
      listener = null;
    }

    /** The peers this node reaches, as its SHOW CLUSTER INFO would tell. */
    Set<Long> reaches() {
      Set<Long> ids = cache.getIginxConnectivity().get(self.getId());
      return ids == null ? Collections.emptySet() : ids;
    }

    /** The same, as the other nodes read it from the meta storage. */
    Set<Long> published() throws Exception {
      Set<Long> ids = storage.refreshClusterIginxConnectivity().get(self.getId());
      return ids == null ? Collections.emptySet() : ids;
    }
  }

  private static boolean connects(int port) {
    try (Socket socket = new Socket()) {
      socket.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), port), 1000);
      return true;
    } catch (Exception refused) {
      return false;
    }
  }

  private static int freePort() throws Exception {
    try (ServerSocket socket = new ServerSocket(0, 0, InetAddress.getLoopbackAddress())) {
      return socket.getLocalPort();
    }
  }

  private static ZooKeeperMetaStorage newStorage() throws Exception {
    return new ZooKeeperMetaStorage();
  }

  private static IMetaCache newCache() throws Exception {
    Constructor<DefaultMetaCache> constructor = DefaultMetaCache.class.getDeclaredConstructor();
    constructor.setAccessible(true);
    return constructor.newInstance();
  }

  private Node node() throws Exception {
    Node node = new Node();
    nodes.add(node);
    return node;
  }

  @BeforeEach
  public void start() throws Exception {
    Path directory = temp.getRoot();
    server =
        new ZooKeeperServer(
            directory.resolve("snap").toFile(), directory.resolve("log").toFile(), 2000);
    factory = ServerCnxnFactory.createFactory(new InetSocketAddress("127.0.0.1", 0), 100);
    factory.startup(server);
    configuredConnection = config.getZookeeperConnectionString();
    config.setZookeeperConnectionString("127.0.0.1:" + factory.getLocalPort());
  }

  @AfterEach
  public void stop() throws Exception {
    config.setZookeeperConnectionString(configuredConnection);
    for (Node node : nodes) {
      if (node.listener != null) node.listener.close();
      Field client = ZooKeeperMetaStorage.class.getDeclaredField("client");
      client.setAccessible(true);
      ((CuratorFramework) client.get(node.storage)).close();
    }
    factory.shutdown();
    server.shutdown();
    server.getZKDatabase().close(); // shutdown() leaves the transaction log open
  }

  private static void await(String message, Callable<Boolean> condition) throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (!condition.call()) {
      assertTrue(System.nanoTime() < end, message);
      Thread.sleep(50);
    }
  }

  private static Set<Long> ids(Node... peers) {
    Set<Long> ids = new java.util.HashSet<>();
    for (Node peer : peers) ids.add(peer.self.getId());
    return ids;
  }

  /**
   * The case of the report. A node is in the member list before it serves: whoever asks it then
   * gets no answer. That one answer used to stand for ever.
   */
  @Test
  @Timeout(value = 90, threadMode = SEPARATE_THREAD)
  public void peerThatJoinedBeforeItServedIsFoundOnceItServes() throws Exception {
    Node first = node();
    first.join();
    first.listen();
    Node second = node();
    second.join(); // registered, and its port is still closed
    assertEquals(ids(first), second.reaches());
    await(
        "the first node did not notice the second",
        () -> first.cache.getIginx(second.self.getId()) != null);
    Thread.sleep(700); // the first node has asked by now, in vain
    assertEquals(Collections.emptySet(), first.reaches());

    second.listen();
    await("the first node never found the second", () -> first.reaches().equals(ids(second)));
    await("the answer was not published", () -> first.published().equals(ids(second)));
    assertEquals(ids(first), second.published());
  }

  /**
   * What no event announces is found by the rounds: a peer that stops answering, and comes back.
   */
  @Test
  @Timeout(value = 90, threadMode = SEPARATE_THREAD)
  public void connectivityFollowsAPeerThatStopsAndResumes() throws Exception {
    Node first = node();
    first.join();
    first.listen();
    Node second = node();
    second.join();
    second.listen();
    await("the first node never found the second", () -> first.reaches().equals(ids(second)));

    second.stopListening(); // still a member: its record did not change
    await("still reported reachable", () -> first.published().isEmpty());
    second.listen();
    await("not found again", () -> first.published().equals(ids(second)));
  }

  /** A node that starts while a peer is down starts all the same, and finds the peer later. */
  @Test
  @Timeout(value = 90, threadMode = SEPARATE_THREAD)
  public void nodeStartsWhileAPeerDoesNotAnswer() throws Exception {
    Node first = node();
    first.join(); // a member that does not serve yet
    Node second = node();
    long began = System.nanoTime();
    second.join();
    second.listen();
    assertTrue(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - began) < 10);
    assertEquals(Collections.emptySet(), second.reaches());
    first.listen();
    await("the second node never found the first", () -> second.published().equals(ids(first)));
    await("the first node never found the second", () -> first.published().equals(ids(second)));
  }

  /** The reachable peers of a node are bound to its session too: they come back with it. */
  @Test
  @Timeout(value = 90, threadMode = SEPARATE_THREAD)
  public void expiredSessionBringsBackTheRecordAndTheReachablePeers() throws Exception {
    Node first = node();
    first.join();
    first.listen();
    Node second = node();
    second.join();
    second.listen();
    await("the second node never found the first", () -> second.published().equals(ids(first)));
    long id = second.self.getId();

    Field client = ZooKeeperMetaStorage.class.getDeclaredField("client");
    client.setAccessible(true);
    CuratorFramework curator = (CuratorFramework) client.get(second.storage);
    server.closeSession(curator.getZookeeperClient().getZooKeeper().getSessionId());

    await("the second node did not leave", () -> first.cache.getIginx(id) == null);
    await("the second node did not come back", () -> first.cache.getIginx(id) != null);
    assertEquals(second.port, first.cache.getIginx(id).getPort());
    await("its reachable peers did not come back", () -> second.published().equals(ids(first)));
    await("the first node does not reach it", () -> first.published().equals(ids(second)));
    // and it never took itself out of its own member list
    assertEquals(id, second.cache.getIginx(id).getId());
  }
}
