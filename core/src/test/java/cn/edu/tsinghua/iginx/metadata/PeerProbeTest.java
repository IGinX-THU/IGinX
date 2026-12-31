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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.metadata.entity.IginxMeta;
import cn.edu.tsinghua.iginx.thrift.GetReplicaNumResp;
import cn.edu.tsinghua.iginx.thrift.IService;
import cn.edu.tsinghua.iginx.thrift.OpenSessionReq;
import cn.edu.tsinghua.iginx.thrift.OpenSessionResp;
import cn.edu.tsinghua.iginx.thrift.Status;
import cn.edu.tsinghua.iginx.thrift.rpcConstants;
import cn.edu.tsinghua.iginx.utils.RpcUtils;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.thrift.TApplicationException;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.server.TServer;
import org.apache.thrift.server.TThreadPoolServer;
import org.apache.thrift.transport.TServerSocket;
import org.apache.thrift.transport.TSocket;
import org.apache.thrift.transport.TTransportException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Asking a peer round after round over one connection. The rounds used to open a session each: a
 * peer's server starts a thread for every connection and keeps the first twenty, so its threads
 * grew by one for each round and each node that asked.
 */
public class PeerProbeTest {

  private static IginxMeta peer(long id, int port) {
    return new IginxMeta(id, "127.0.0.1", port, new HashMap<>());
  }

  // ---------------------------------------------------------------- with connections made up

  /** Connections that answer until they are broken, and a peer that can be taken away. */
  private static final class Wires implements PeerProbe.Opener {
    final List<Wire> opened = new ArrayList<>();
    boolean peerIsThere = true;

    @Override
    public PeerProbe.Link open(IginxMeta peer) throws Exception {
      if (!peerIsThere) throw new IOException("connection refused");
      Wire wire = new Wire(peer.getPort());
      opened.add(wire);
      return wire;
    }

    Wire last() {
      return opened.get(opened.size() - 1);
    }
  }

  private static final class Wire implements PeerProbe.Link {
    final int port;
    int asked;
    boolean broken;
    boolean closed;

    Wire(int port) {
      this.port = port;
    }

    @Override
    public void ask() throws Exception {
      if (broken) throw new IOException("connection reset");
      asked++;
    }

    @Override
    public void close() {
      closed = true;
    }
  }

  @Test
  public void everyRoundAsksOverTheSameConnection() {
    Wires wires = new Wires();
    PeerProbe probe = new PeerProbe(wires);
    for (int round = 0; round < 10; round++) {
      assertTrue(probe.test(peer(1, 6889)));
    }
    assertEquals(1, wires.opened.size());
    assertEquals(9, wires.last().asked); // opening it was the question of the first round
    assertFalse(wires.last().closed);
  }

  @Test
  public void everyPeerHasItsOwnConnection() {
    Wires wires = new Wires();
    PeerProbe probe = new PeerProbe(wires);
    for (int round = 0; round < 3; round++) {
      assertTrue(probe.test(peer(1, 6889)));
      assertTrue(probe.test(peer(2, 6890)));
    }
    assertEquals(2, wires.opened.size());
    assertEquals(2, probe.open());
  }

  /** The peer was restarted: the old connection is dead, the peer is not. */
  @Test
  public void brokenConnectionIsOpenedAnewInTheSameRound() {
    Wires wires = new Wires();
    PeerProbe probe = new PeerProbe(wires);
    assertTrue(probe.test(peer(1, 6889)));
    Wire first = wires.last();
    first.broken = true;
    assertTrue(probe.test(peer(1, 6889)));
    assertEquals(2, wires.opened.size());
    assertTrue(first.closed);
    assertTrue(probe.test(peer(1, 6889)));
    assertEquals(2, wires.opened.size());
    assertEquals(1, probe.open());
  }

  @Test
  public void peerThatIsGoneIsNotReachedAndIsAskedAgainWhenItIsBack() {
    Wires wires = new Wires();
    PeerProbe probe = new PeerProbe(wires);
    assertTrue(probe.test(peer(1, 6889)));
    wires.last().broken = true;
    wires.peerIsThere = false;
    assertFalse(probe.test(peer(1, 6889)));
    assertFalse(probe.test(peer(1, 6889)));
    assertEquals(0, probe.open());
    assertTrue(wires.opened.get(0).closed);
    wires.peerIsThere = true;
    assertTrue(probe.test(peer(1, 6889)));
    assertEquals(2, wires.opened.size());
  }

  /** The same id at another address is another server: the old connection says nothing of it. */
  @Test
  public void connectionToAnotherAddressIsNotUsedForThePeer() {
    Wires wires = new Wires();
    PeerProbe probe = new PeerProbe(wires);
    assertTrue(probe.test(peer(1, 6889)));
    Wire old = wires.last();
    assertTrue(probe.test(peer(1, 7000)));
    assertTrue(old.closed);
    assertEquals(0, old.asked);
    assertEquals(7000, wires.last().port);
    assertEquals(1, probe.open());
  }

  @Test
  public void connectionOfAPeerThatLeftIsClosed() {
    Wires wires = new Wires();
    PeerProbe probe = new PeerProbe(wires);
    assertTrue(probe.test(peer(1, 6889)));
    assertTrue(probe.test(peer(2, 6890)));
    probe.forget(1);
    assertTrue(wires.opened.get(0).closed);
    assertFalse(wires.opened.get(1).closed);
    assertEquals(1, probe.open());
    probe.forget(7); // never asked: nothing to close
  }

  // ---------------------------------------------------------------- with a server and sockets

  /** A server like the one of a node: a thread pool server that keeps twenty threads. */
  private static final class Node {
    final AtomicInteger sessions = new AtomicInteger();
    final AtomicInteger requests = new AtomicInteger();
    final Set<String> threads = new TreeSet<>();
    private final List<TSocket> accepted = new ArrayList<>();
    final int port;
    private final TServer server;
    private final Thread thread;
    volatile Status reply = RpcUtils.SUCCESS;
    volatile CountDownLatch frozen; // while set and not released, no request is replied to

    Node(int port) throws Exception {
      IService.Iface service =
          (IService.Iface)
              Proxy.newProxyInstance(
                  IService.Iface.class.getClassLoader(),
                  new Class<?>[] {IService.Iface.class},
                  (proxy, method, args) -> {
                    synchronized (threads) {
                      threads.add(Thread.currentThread().getName());
                    }
                    CountDownLatch wait = frozen;
                    if (wait != null) wait.await(30, TimeUnit.SECONDS);
                    switch (method.getName()) {
                      case "openSession":
                        // as the server of a node does: no session for another protocol version
                        if (((OpenSessionReq) args[0]).getProtocolVersion()
                            != rpcConstants.PROTOCOL_VERSION) {
                          throw new TApplicationException(
                              TApplicationException.UNSUPPORTED_CLIENT_TYPE, "version mismatch");
                        }
                        sessions.incrementAndGet();
                        return new OpenSessionResp(RpcUtils.SUCCESS).setSessionId(7);
                      case "getReplicaNum":
                        requests.incrementAndGet();
                        return new GetReplicaNumResp(reply);
                      default:
                        throw new UnsupportedOperationException(method.getName());
                    }
                  });
      TServerSocket socket =
          new TServerSocket(port) {
            @Override
            public TSocket accept() throws TTransportException {
              TSocket client = super.accept();
              synchronized (accepted) {
                accepted.add(client);
              }
              return client;
            }
          };
      this.port = socket.getServerSocket().getLocalPort();
      TThreadPoolServer.Args args =
          new TThreadPoolServer.Args(socket)
              .processor(new IService.Processor<>(service))
              .minWorkerThreads(20)
              .maxWorkerThreads(Integer.MAX_VALUE);
      args.protocolFactory(new TBinaryProtocol.Factory());
      server = new TThreadPoolServer(args);
      thread = new Thread(server::serve, "test-node");
      thread.setDaemon(true);
      thread.start();
      for (int i = 0; i < 200 && !server.isServing(); i++) Thread.sleep(10);
      assertTrue(server.isServing());
    }

    int threads() {
      synchronized (threads) {
        return threads.size();
      }
    }

    /** As when the process ends: nothing is accepted any more, and what was open is closed. */
    void stop() throws InterruptedException {
      server.stop();
      synchronized (accepted) {
        for (TSocket client : accepted) client.close();
      }
      thread.join(5000);
    }
  }

  private final List<Node> nodes = new ArrayList<>();
  private final List<ServerSocket> sockets = new ArrayList<>();

  private Node node(int port) throws Exception {
    Node node = new Node(port);
    nodes.add(node);
    return node;
  }

  @AfterEach
  public void stop() throws Exception {
    for (Node node : nodes) node.stop();
    for (ServerSocket socket : sockets) socket.close();
  }

  /** What the security acceptance test found: threads of the peer's server that stay for good. */
  @Test
  public void tenRoundsCostTheServerOfThePeerOneThread() throws Exception {
    Node node = node(0);
    PeerProbe probe = new PeerProbe(2000);
    for (int round = 0; round < 10; round++) {
      assertTrue(probe.test(peer(1, node.port)));
    }
    assertEquals(1, node.sessions.get());
    assertEquals(9, node.requests.get());
    assertEquals(1, node.threads());
    probe.forget(1);
  }

  /** The way it was: a session opened and closed in every round. */
  @Test
  public void aSessionPerRoundCostsTheServerAThreadPerRound() throws Exception {
    Node node = node(0);
    for (int round = 0; round < 10; round++) {
      PeerProbe once = new PeerProbe(2000);
      assertTrue(once.test(peer(1, node.port)));
      once.forget(1);
    }
    assertEquals(10, node.sessions.get());
    assertEquals(10, node.threads());
  }

  /** May this node do nothing there: its request was read and replied to, so the peer is up. */
  @Test
  public void aRefusalIsAnAnswer() throws Exception {
    Node node = node(0);
    node.reply = RpcUtils.ACCESS_DENY;
    PeerProbe probe = new PeerProbe(2000);
    for (int round = 0; round < 4; round++) {
      assertTrue(probe.test(peer(1, node.port)));
    }
    assertEquals(1, node.sessions.get());
    assertEquals(3, node.requests.get());
    probe.forget(1);
  }

  @Test
  public void peerThatWasRestartedIsReachedAgainOverANewConnection() throws Exception {
    Node node = node(0);
    PeerProbe probe = new PeerProbe(2000);
    assertTrue(probe.test(peer(1, node.port)));
    assertTrue(probe.test(peer(1, node.port)));
    node.stop();
    assertFalse(probe.test(peer(1, node.port)));
    assertEquals(0, probe.open());

    Node again = node(node.port);
    assertTrue(probe.test(peer(1, again.port)));
    assertTrue(probe.test(peer(1, again.port)));
    assertEquals(1, again.sessions.get());
    assertEquals(1, again.requests.get());
    probe.forget(1);
  }

  /** A peer that stands still accepts connections and replies to nothing. */
  @Test
  public void peerThatDoesNotReplyInTimeIsNotReached() throws Exception {
    ServerSocket silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    sockets.add(silent);
    PeerProbe probe = new PeerProbe(300);
    long start = System.nanoTime();
    assertFalse(probe.test(peer(1, silent.getLocalPort())));
    long millis = (System.nanoTime() - start) / 1_000_000;
    assertTrue(millis >= 250 && millis < 3000, "gave up after " + millis + " ms");
    assertEquals(0, probe.open());
  }

  /** The peer froze after the connection was made: the round must not wait for it for ever. */
  @Test
  public void openConnectionToAPeerThatStoppedReplyingIsGivenUp() throws Exception {
    Node node = node(0);
    PeerProbe probe = new PeerProbe(300);
    assertTrue(probe.test(peer(1, node.port)));
    assertTrue(probe.test(peer(1, node.port)));

    CountDownLatch frozen = new CountDownLatch(1);
    node.frozen = frozen;
    long start = System.nanoTime();
    // neither the request nor the session opened in its place is replied to
    assertFalse(probe.test(peer(1, node.port)));
    long millis = (System.nanoTime() - start) / 1_000_000;
    assertTrue(millis >= 500 && millis < 5000, "gave up after " + millis + " ms");
    assertEquals(0, probe.open());

    node.frozen = null;
    frozen.countDown();
    assertTrue(probe.test(peer(1, node.port)));
    assertTrue(probe.test(peer(1, node.port)));
    assertEquals(1, probe.open());
    probe.forget(1);
  }
}
