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

import static cn.edu.tsinghua.iginx.metadata.storage.constant.Constant.*;
import static cn.edu.tsinghua.iginx.metadata.utils.IdUtils.generateDummyStorageUnitId;
import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.metadata.entity.IginxMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.metadata.exception.MetaStorageException;
import cn.edu.tsinghua.iginx.metadata.storage.etcd.ETCDMetaStorage;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import cn.edu.tsinghua.iginx.utils.JsonUtils;
import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.KeyValue;
import io.etcd.jetcd.options.DeleteOption;
import io.etcd.jetcd.options.GetOption;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** 两个 {@link ETCDMetaStorage} 相当于两个 IGinX 节点，检查节点的连接记录与节点一起消失、一起恢复 */
@EnabledIfEnvironmentVariable(named = "STORAGE", matches = "etcd")
public class ETCDMetaStorageConnectionTest {

  private static Client client;

  private Node first;

  private Node second;

  private final List<Long> engines = new ArrayList<>();

  private static final class Node implements AutoCloseable {

    final ETCDMetaStorage storage = new ETCDMetaStorage();

    final IginxMeta meta;

    final long id;

    Node() throws MetaStorageException {
      meta = storage.registerIginx(new IginxMeta(0, "127.0.0.1", 1, Collections.emptyMap()));
      id = meta.getId();
      // 与 DefaultMetaManager 相同：数据源被删除后，每个节点都移除自己的连接
      storage.registerStorageChangeHook(
          (engine, updated) -> {
            if (updated == null) {
              try {
                storage.removeDummyStorageEngine(id, engine, true);
              } catch (MetaStorageException e) {
                throw new IllegalStateException(e);
              }
            }
          });
    }

    void connect(StorageEngineMeta engine) throws MetaStorageException {
      storage.addStorageConnection(id, Collections.singletonList(engine));
    }

    KeyValue info() throws Exception {
      return find(IGINX_INFO_NODE_PREFIX, id);
    }

    KeyValue iginxConnections() throws Exception {
      return find(IGINX_CONNECTION_NODE_PREFIX, id);
    }

    KeyValue storageConnections() throws Exception {
      return find(STORAGE_CONNECTION_NODE_PREFIX, id);
    }

    boolean isConnectedTo(StorageEngineMeta... expected) throws Exception {
      KeyValue record = storageConnections();
      long[] ids = Arrays.stream(expected).mapToLong(StorageEngineMeta::getId).toArray();
      return record != null
          && Arrays.equals(ids, JsonUtils.fromJson(record.getValue().getBytes(), long[].class));
    }

    /** 节点已经使用新的租约登记，并且它的记录都绑定在这个租约上 */
    boolean isRegisteredAgain(long lostLease) throws Exception {
      KeyValue info = info();
      return info != null
          && info.getLease() != lostLease
          && hasLease(storageConnections(), info.getLease())
          && hasLease(iginxConnections(), info.getLease());
    }

    private static boolean hasLease(KeyValue record, long lease) {
      return record != null && record.getLease() == lease;
    }

    @Override
    public void close() throws MetaStorageException {
      storage.close();
    }
  }

  @BeforeAll
  public static void connect() {
    String endpoints = System.getenv("ETCD_ENDPOINTS");
    ConfigDescriptor.getInstance().getConfig().setEtcdEndpoints(endpoints);
    client = Client.builder().endpoints(endpoints.split(",")).build();
  }

  @AfterAll
  public static void disconnect() {
    client.close();
  }

  @BeforeEach
  public void openNodes() throws Exception {
    first = new Node();
    second = new Node();
  }

  @AfterEach
  public void closeNodes() throws Exception {
    if (first != null) {
      first.close();
    }
    second.close();
    for (long engine : engines) {
      KeyValue entry = find(STORAGE_ENGINE_NODE_PREFIX, engine);
      if (entry != null) {
        client.getKVClient().delete(entry.getKey()).get();
      }
    }
  }

  /** 只在本节点移除只读数据源：没有其他节点连接它时，从元数据中删除 */
  @Test
  public void exitedNodeDoesNotKeepReadOnlyEngine() throws Exception {
    StorageEngineMeta engine = addReadOnlyEngine(first);
    second.connect(engine);

    first.close();
    first = null;
    second.storage.removeDummyStorageEngine(second.id, engine.getId(), false);

    assertNull(find(STORAGE_ENGINE_NODE_PREFIX, engine.getId()), "no running node uses the engine");
  }

  @Test
  public void runningNodeKeepsReadOnlyEngine() throws Exception {
    StorageEngineMeta engine = addReadOnlyEngine(first);
    second.connect(engine);

    second.storage.removeDummyStorageEngine(second.id, engine.getId(), false);

    assertNotNull(find(STORAGE_ENGINE_NODE_PREFIX, engine.getId()), "the first node uses it");
    assertTrue(first.isConnectedTo(engine));
    assertNull(second.storageConnections());
  }

  @Test
  public void connectionsDisappearWithTheirNode() throws Exception {
    StorageEngineMeta engine = addReadOnlyEngine(first);
    second.connect(engine);
    first.storage.refreshAchievableIginx(first.meta);
    second.storage.refreshAchievableIginx(second.meta);
    assertNotNull(first.iginxConnections());

    long exited = first.id;
    first.close();
    first = null;

    assertNull(find(STORAGE_CONNECTION_NODE_PREFIX, exited));
    assertNull(find(IGINX_CONNECTION_NODE_PREFIX, exited));
    assertTrue(second.isConnectedTo(engine));
    assertNotNull(second.iginxConnections());
  }

  private enum Loss {
    /** 租约到期时，节点的全部记录消失 */
    LEASE {
      @Override
      void inflictOn(Node node) throws Exception {
        client.getLeaseClient().revoke(node.info().getLease()).get();
      }
    },
    /** 只有节点的信息被删除。连接记录仍然绑定在原来的租约上，它不再续约 */
    ENTRY {
      @Override
      void inflictOn(Node node) throws Exception {
        client.getKVClient().delete(node.info().getKey()).get();
      }
    },
    /** 所有节点的全部记录被删除，例如升级后清理旧版本留下的、没有租约的记录 */
    ALL_ENTRIES {
      @Override
      void inflictOn(Node node) throws Exception {
        ByteSequence prefix = ByteSequence.from("/iginx/", StandardCharsets.UTF_8);
        DeleteOption option = DeleteOption.newBuilder().withPrefix(prefix).build();
        client.getKVClient().delete(prefix, option).get();
      }
    };

    abstract void inflictOn(Node node) throws Exception;
  }

  @ParameterizedTest
  @EnumSource(Loss.class)
  public void connectionsReturnWithTheirNode(Loss loss) throws Exception {
    StorageEngineMeta one = addReadOnlyEngine(first);
    StorageEngineMeta two = addReadOnlyEngine(first);
    first.storage.refreshAchievableIginx(first.meta);
    ByteSequence peers = first.iginxConnections().getValue();

    long lost = first.info().getLease();
    loss.inflictOn(first);

    await("the node registers again", () -> first.isRegisteredAgain(lost));
    assertTrue(first.isConnectedTo(one, two));
    assertEquals(peers, first.iginxConnections().getValue());
  }

  /** 租约可能在建立连接的任何时刻丢失，包括 jetcd 还没有发现的时候。连接不能因此失败，也不能丢失 */
  @Test
  public void connectionsMadeWhileLeaseIsLostAreKept() throws Exception {
    first.storage.refreshAchievableIginx(first.meta);
    AtomicBoolean finished = new AtomicBoolean();
    Thread revoker =
        new Thread(
            () -> {
              while (!finished.get()) {
                try {
                  Loss.LEASE.inflictOn(first);
                  TimeUnit.MILLISECONDS.sleep(10);
                } catch (Exception notRegisteredYet) {
                  // 上一次丢失的租约还没有恢复
                }
              }
            });
    StorageEngineMeta[] expected = new StorageEngineMeta[30];
    revoker.start();
    try {
      for (int i = 0; i < expected.length; i++) {
        expected[i] = addReadOnlyEngine(second);
        first.connect(expected[i]);
      }
    } finally {
      finished.set(true);
      revoker.join();
    }

    await(
        "all connections are kept",
        () -> first.isRegisteredAgain(0) && first.isConnectedTo(expected));
  }

  @ParameterizedTest
  @EnumSource(Remover.class)
  public void removedConnectionDoesNotReturn(Remover remover) throws Exception {
    StorageEngineMeta removed = addReadOnlyEngine(first);
    StorageEngineMeta kept = addReadOnlyEngine(first);
    second.connect(removed);
    first.storage.refreshAchievableIginx(first.meta);

    if (remover == Remover.THIS_NODE) {
      first.storage.removeDummyStorageEngine(first.id, removed.getId(), false);
    } else {
      second.storage.removeDummyStorageEngine(second.id, removed.getId(), true);
    }
    assertTrue(first.isConnectedTo(kept));
    long lost = first.info().getLease();
    Loss.LEASE.inflictOn(first);

    await(
        "only the remaining connection returns",
        () -> first.isRegisteredAgain(lost) && first.isConnectedTo(kept));
  }

  private enum Remover {
    /** 只在本节点移除 */
    THIS_NODE,
    /** 其他节点在所有节点上移除 */
    OTHER_NODE
  }

  private StorageEngineMeta addReadOnlyEngine(Node node) throws MetaStorageException {
    StorageEngineMeta engine =
        new StorageEngineMeta(
            0,
            "127.0.0.1",
            1,
            true,
            null,
            true,
            Collections.emptyMap(),
            StorageEngineType.filesystem,
            node.id);
    engine.setDummyStorageUnit(new StorageUnitMeta(generateDummyStorageUnitId(0), 0));
    engines.add(node.storage.addStorageEngine(node.id, engine));
    return engine;
  }

  private static KeyValue find(String nodePrefix, long id) throws Exception {
    ByteSequence prefix = ByteSequence.from(nodePrefix, StandardCharsets.UTF_8);
    GetOption option = GetOption.newBuilder().withPrefix(prefix).build();
    for (KeyValue entry : client.getKVClient().get(prefix, option).get().getKvs()) {
      String key = entry.getKey().toString(StandardCharsets.UTF_8);
      if (Long.parseLong(key.substring(nodePrefix.length())) == id) {
        return entry;
      }
    }
    return null;
  }

  private static void await(String what, Callable<Boolean> condition) throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.call()) {
      assertTrue(System.nanoTime() < end, what + " within 10 s");
      TimeUnit.MILLISECONDS.sleep(100);
    }
  }
}
