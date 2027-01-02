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

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.conf.Config;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.metadata.cache.DefaultMetaCache;
import cn.edu.tsinghua.iginx.metadata.cache.IMetaCache;
import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.metadata.storage.zk.ZooKeeperMetaStorage;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import cn.edu.tsinghua.iginx.utils.ServerFolder;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.server.ServerCnxnFactory;
import org.apache.zookeeper.server.ZooKeeperServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Resharding seen through the listeners of the ZooKeeper meta storage. */
public class ZooKeeperRemoteMetaChangesTest {

  private static final long RESHARDING_NODE = 1;

  private static final long JOINED_NODE = 2;

  @RegisterExtension public ServerFolder temp = new ServerFolder();

  private final Config config = ConfigDescriptor.getInstance().getConfig();

  private String configuredConnection;

  private ZooKeeperServer server;

  private ServerCnxnFactory factory;

  private ZooKeeperMetaStorage writer;

  private ZooKeeperMetaStorage reader;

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
    writer = new ZooKeeperMetaStorage();
    reader = new ZooKeeperMetaStorage();
  }

  @AfterEach
  public void stop() throws Exception {
    config.setZookeeperConnectionString(configuredConnection);
    for (ZooKeeperMetaStorage storage : new ZooKeeperMetaStorage[] {writer, reader}) {
      if (storage != null) {
        Field client = ZooKeeperMetaStorage.class.getDeclaredField("client");
        client.setAccessible(true);
        ((CuratorFramework) client.get(storage)).close();
      }
    }
    factory.shutdown();
    server.shutdown();
    server.getZKDatabase().close(); // shutdown() leaves the transaction log open
  }

  private String addUnit(boolean initial) throws Exception {
    writer.lockStorageUnit();
    try {
      String id = writer.addStorageUnit();
      StorageUnitMeta unit = new StorageUnitMeta(id, 0, id, true, initial);
      unit.setCreatedBy(RESHARDING_NODE);
      writer.updateStorageUnit(unit);
      return id;
    } finally {
      writer.releaseStorageUnit();
    }
  }

  private static FragmentMeta fragment(long start, long end, String unit, boolean initial) {
    FragmentMeta fragment = new FragmentMeta(null, null, start, end);
    fragment.setMasterStorageUnitId(unit);
    fragment.setCreatedBy(RESHARDING_NODE);
    fragment.setUpdatedBy(RESHARDING_NODE);
    fragment.setInitialFragment(initial);
    return fragment;
  }

  private static void await(String what, BooleanSupplier condition) throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < end, "timed out waiting for " + what);
      Thread.sleep(10);
    }
  }

  /** The node that creates the initial fragments loads the units twice while it initializes. */
  @Test
  @Timeout(value = 60, threadMode = SEPARATE_THREAD)
  public void unitChangeIsDeliveredOnceAfterTheUnitsWereLoadedTwice() throws Exception {
    List<String> delivered = new CopyOnWriteArrayList<>();
    reader.registerStorageUnitChangeHook((id, unit) -> delivered.add(id));
    reader.loadStorageUnit();
    reader.loadStorageUnit();

    String first = addUnit(false);
    String last = addUnit(false);
    await("the last unit", () -> delivered.contains(last));
    Thread.sleep(500); // a second listener would deliver at about the same time
    assertEquals(1, Collections.frequency(delivered, first));
    assertEquals(1, Collections.frequency(delivered, last));
  }

  /**
   * A listener first reports every fragment that was just loaded. A node that joined (or restarted)
   * after a resharding must not keep a second copy: the next resharding would end only one of them.
   */
  @Test
  @Timeout(value = 60, threadMode = SEPARATE_THREAD)
  public void nodeJoinedAfterAReshardingFollowsTheNextOne() throws Exception {
    writer.loadStorageUnit(); // creates the parent nodes, as the first node does
    writer.loadFragment();
    String unit0 = addUnit(true);
    String unit1 = addUnit(false);
    writer.addFragment(fragment(0, 1000, unit0, true));
    writer.addFragment(fragment(1000, Long.MAX_VALUE, unit1, false));

    Constructor<DefaultMetaCache> constructor = DefaultMetaCache.class.getDeclaredConstructor();
    constructor.setAccessible(true);
    IMetaCache cache = constructor.newInstance();
    cache.addStorageEngine(
        new StorageEngineMeta(
            0, "127.0.0.1", 6668, new HashMap<>(), StorageEngineType.filesystem, 0));
    RemoteMetaChanges changes =
        new RemoteMetaChanges(cache, () -> JOINED_NODE, Collections.emptyList());
    CountDownLatch initialized = new CountDownLatch(1);
    List<Long> handled = new CopyOnWriteArrayList<>();
    reader.registerStorageUnitChangeHook(changes::onStorageUnit);
    reader.registerFragmentChangeHook(
        (create, fragment) -> {
          try {
            initialized.await(); // the reports of the loaded fragments race with the cache
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          changes.onFragment(create, fragment);
          handled.add(fragment.getKeyInterval().getStartKey());
        });
    cache.initStorageUnit(reader.loadStorageUnit());
    cache.initFragment(reader.loadFragment());
    initialized.countDown();
    await("the reports of the loaded fragments", () -> handled.size() >= 2);
    assertEquals(Collections.singletonList(new KeyInterval(1000, Long.MAX_VALUE)), at(cache, 1001));

    String unit2 = addUnit(false);
    writer.updateFragment(fragment(1000, 2000, unit1, false));
    writer.addFragment(fragment(2000, Long.MAX_VALUE, unit2, false));
    await(
        "the new fragment", () -> at(cache, 2001).contains(new KeyInterval(2000, Long.MAX_VALUE)));
    assertEquals(Collections.singletonList(new KeyInterval(2000, Long.MAX_VALUE)), at(cache, 2001));
    assertEquals(Collections.singletonList(new KeyInterval(1000, 2000)), at(cache, 1001));
    assertEquals(Collections.singletonList(new KeyInterval(0, 1000)), at(cache, 1));
  }

  private static List<KeyInterval> at(IMetaCache cache, long key) {
    List<KeyInterval> intervals = new ArrayList<>();
    cache
        .getFragmentMapByColumnsIntervalAndKeyInterval(
            new ColumnsInterval("a", "b"), new KeyInterval(key, key))
        .values()
        .forEach(list -> list.forEach(fragment -> intervals.add(fragment.getKeyInterval())));
    return intervals;
  }
}
