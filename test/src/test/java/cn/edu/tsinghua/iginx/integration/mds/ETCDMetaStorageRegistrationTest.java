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
package cn.edu.tsinghua.iginx.integration.mds;

import static cn.edu.tsinghua.iginx.metadata.storage.constant.Constant.IGINX_INFO_NODE_PREFIX;
import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.metadata.entity.IginxMeta;
import cn.edu.tsinghua.iginx.metadata.storage.etcd.ETCDMetaStorage;
import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.KeyValue;
import io.etcd.jetcd.options.GetOption;
import io.etcd.jetcd.options.LeaseOption;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** 两个 {@link ETCDMetaStorage} 相当于两个 IGinX 节点，检查节点退出后从 etcd 中消失，仍在运行的节点不会消失 */
@EnabledIfEnvironmentVariable(named = "STORAGE", matches = "etcd")
public class ETCDMetaStorageRegistrationTest {

  /** ETCDMetaStorage 中节点信息的租约时间 */
  private static final long LEASE_SECONDS = 30;

  private static String endpoints;

  private static Client client;

  /** 位于 first 和 etcd 之间 */
  private Proxy proxy;

  private ETCDMetaStorage first;

  private ETCDMetaStorage second;

  private long id;

  /** second 收到的关于 first 的通知 */
  private final List<String> seenBySecond = new CopyOnWriteArrayList<>();

  /** first 收到的关于自己的通知 */
  private final List<String> seenByFirst = new CopyOnWriteArrayList<>();

  @BeforeAll
  public static void connect() {
    endpoints = System.getenv("ETCD_ENDPOINTS");
    client = Client.builder().endpoints(endpoints.split(",")).build();
  }

  @AfterAll
  public static void disconnect() {
    client.close();
    ConfigDescriptor.getInstance().getConfig().setEtcdEndpoints(endpoints);
  }

  @BeforeEach
  public void registerFirstNode() throws Exception {
    proxy = new Proxy(URI.create(endpoints.split(",")[0]));
    first = open(proxy.endpoint());
    second = open(endpoints);
    first.registerIginxChangeHook((id, iginx) -> record(seenByFirst, id, iginx));
    second.registerIginxChangeHook((id, iginx) -> record(seenBySecond, id, iginx));

    id = first.registerIginx(new IginxMeta(0, "127.0.0.1", 1, Collections.emptyMap())).getId();
    await("the other node is told that the node came", 5, () -> !seenBySecond.isEmpty());
    assertTrue(isVisible());
  }

  @AfterEach
  public void closeNodes() throws Exception {
    proxy.heal();
    if (first != null) {
      first.close();
    }
    second.close();
    proxy.close();
  }

  private static ETCDMetaStorage open(String endpoints) {
    ConfigDescriptor.getInstance().getConfig().setEtcdEndpoints(endpoints);
    return new ETCDMetaStorage();
  }

  private void record(List<String> events, long changed, IginxMeta iginx) {
    // 其他用例留下的节点与本用例无关
    if (events == seenByFirst || changed == id || seenBySecond.isEmpty()) {
      events.add((iginx == null ? "leave " : "come ") + changed);
    }
  }

  @Test
  public void closedNodeDisappears() throws Exception {
    first.close();
    first = null;

    await("the node disappears", 5, () -> !isVisible());
    await("the other node is told", 5, () -> seenBySecond.contains("leave " + id));
  }

  /** 进程被杀死或机器断电时没有机会删除自己的信息 */
  @Test
  public void crashedNodeDisappears() throws Exception {
    loseContact(Failure.RESET);

    await("the node disappears", LEASE_SECONDS + 10, () -> !isVisible());
    await("the other node is told", 5, () -> seenBySecond.contains("leave " + id));
  }

  @Test
  public void shortInterruptionIsNotNoticed() throws Exception {
    loseContact(Failure.RESET);
    TimeUnit.SECONDS.sleep(LEASE_SECONDS / 3);
    proxy.heal();

    staysVisible(LEASE_SECONDS + 10);
    assertFalse(seenBySecond.contains("leave " + id), "the other node must not notice");
  }

  /** 失去联系的时间超过租约后，节点以原来的 id 重新出现，并且之后一直存在 */
  @ParameterizedTest
  @EnumSource(Failure.class)
  public void nodeReturnsAfterLosingContact(Failure failure) throws Exception {
    loseContact(failure);
    await("the node disappears", LEASE_SECONDS + 10, () -> !isVisible());
    await("the other node is told", 5, () -> seenBySecond.contains("leave " + id));
    seenBySecond.clear();
    proxy.heal();

    await("the node returns", 60, this::isVisible);
    await("the other node is told", 5, () -> seenBySecond.contains("come " + id));
    assertLeaseIsRenewed();
    assertFalse(seenByFirst.contains("leave " + id), "a running node must not remove itself");
  }

  @Test
  public void nodeReturnsAfterItsLeaseIsRevoked() throws Exception {
    client.getLeaseClient().revoke(readEntry().getLease()).get();

    await("the other node is told", 5, () -> seenBySecond.contains("leave " + id));
    await("the node returns", 5, this::isVisible);
    assertLeaseIsRenewed();
    assertFalse(seenByFirst.contains("leave " + id), "a running node must not remove itself");
  }

  /** 租约仍然有效，只有键被删除，例如由管理员清理 */
  @Test
  public void nodeReturnsAfterItsEntryIsDeleted() throws Exception {
    client.getKVClient().delete(readEntry().getKey()).get();

    await("the other node is told", 5, () -> seenBySecond.contains("leave " + id));
    await("the node returns", 5, this::isVisible);
    assertFalse(seenByFirst.contains("leave " + id), "a running node must not remove itself");
  }

  /** 在第一次续约之后断开，否则 jetcd 只等待 5 秒，而不是租约的时间 */
  private void loseContact(Failure failure) throws Exception {
    TimeUnit.SECONDS.sleep(2);
    proxy.fail(failure);
  }

  private boolean isVisible() throws Exception {
    return second.loadIginx().containsKey(id);
  }

  private void staysVisible(long seconds) throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
    while (System.nanoTime() < end) {
      assertTrue(isVisible(), "a running node must stay visible");
      TimeUnit.MILLISECONDS.sleep(500);
    }
  }

  /** 剩余时间比没有续约时长，并且一直是同一个租约 */
  private void assertLeaseIsRenewed() throws Exception {
    long lease = readEntry().getLease();
    TimeUnit.SECONDS.sleep(LEASE_SECONDS / 2);
    assertEquals(lease, readEntry().getLease(), "the entry must keep its lease");
    long left = client.getLeaseClient().timeToLive(lease, LeaseOption.DEFAULT).get().getTTl();
    assertTrue(left > LEASE_SECONDS / 2 + 1, "the lease must be renewed, but has " + left + " s");
  }

  private KeyValue readEntry() throws Exception {
    ByteSequence prefix = ByteSequence.from(IGINX_INFO_NODE_PREFIX, StandardCharsets.UTF_8);
    GetOption option = GetOption.newBuilder().withPrefix(prefix).build();
    for (KeyValue entry : client.getKVClient().get(prefix, option).get().getKvs()) {
      String key = entry.getKey().toString(StandardCharsets.UTF_8);
      if (Long.parseLong(key.substring(IGINX_INFO_NODE_PREFIX.length())) == id) {
        return entry;
      }
    }
    return fail("no entry of node " + id);
  }

  private static void await(String what, long seconds, Callable<Boolean> condition)
      throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
    while (!condition.call()) {
      assertTrue(System.nanoTime() < end, what + " within " + seconds + " s");
      TimeUnit.MILLISECONDS.sleep(100);
    }
  }

  private enum Failure {
    /** 连接断开，并且不能重新连接 */
    RESET,
    /** 连接仍然存在，但是数据不再到达，例如网络中断或进程停顿 */
    STALL
  }

  /** 转发到 etcd 的 TCP 代理 */
  private static final class Proxy implements AutoCloseable {

    private final ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());

    private final URI target;

    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();

    private volatile Failure failure;

    Proxy(URI target) throws IOException {
      this.target = target;
      start(this::accept);
    }

    String endpoint() {
      return "http://127.0.0.1:" + server.getLocalPort();
    }

    void fail(Failure failure) throws IOException {
      this.failure = failure;
      if (failure == Failure.RESET) {
        closeSockets();
      }
    }

    void heal() {
      failure = null;
    }

    @Override
    public void close() throws IOException {
      server.close();
      closeSockets();
    }

    private void closeSockets() throws IOException {
      for (Socket socket : sockets) {
        socket.close();
      }
      sockets.clear();
    }

    private void accept() throws IOException {
      while (true) {
        Socket near = server.accept();
        if (failure == Failure.RESET) {
          near.close();
          continue;
        }
        Socket far = new Socket(target.getHost(), target.getPort());
        sockets.add(near);
        sockets.add(far);
        start(() -> forward(near, far));
        start(() -> forward(far, near));
      }
    }

    private void forward(Socket from, Socket to) throws Exception {
      try {
        InputStream in = from.getInputStream();
        OutputStream out = to.getOutputStream();
        byte[] buffer = new byte[8192];
        for (int length = in.read(buffer); length >= 0; length = in.read(buffer)) {
          while (failure == Failure.STALL) {
            TimeUnit.MILLISECONDS.sleep(50);
          }
          out.write(buffer, 0, length);
          out.flush();
        }
      } finally {
        from.close();
        to.close();
      }
    }

    private interface Task {
      void run() throws Exception;
    }

    private static void start(Task task) {
      Thread thread =
          new Thread(
              () -> {
                try {
                  task.run();
                } catch (Exception closed) {
                  // 代理或连接已经关闭
                }
              },
              "etcd-proxy");
      thread.setDaemon(true);
      thread.start();
    }
  }
}
