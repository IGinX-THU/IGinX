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
import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.conf.Config;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.metadata.DefaultMetaManager;
import cn.edu.tsinghua.iginx.metadata.IMetaManager;
import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.IginxMeta;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.metadata.storage.etcd.ETCDMetaStorage;
import cn.edu.tsinghua.iginx.monitor.HotSpotMonitor;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import cn.edu.tsinghua.iginx.utils.Pair;
import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.options.GetOption;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

public class IMetaManagerTest {

  private static IMetaManager iMetaManager;

  @BeforeAll
  public static void beforeClass() {
    if (System.getenv("STORAGE") != null) {
      switch (System.getenv("STORAGE")) {
        case "zookeeper":
          ConfigDescriptor.getInstance().getConfig().setMetaStorage("zookeeper");
          ConfigDescriptor.getInstance()
              .getConfig()
              .setZookeeperConnectionString(System.getenv("ZOOKEEPER_CONNECTION_STRING"));
          System.out.println("use zookeeper as meta storage engine");
          break;
        case "etcd":
          ConfigDescriptor.getInstance().getConfig().setMetaStorage("etcd");
          ConfigDescriptor.getInstance()
              .getConfig()
              .setEtcdEndpoints(System.getenv("ETCD_ENDPOINTS"));
          System.out.println("use etcd as meta storage engine");
          break;
      }
    }
    ConfigDescriptor.getInstance().getConfig().setStorageEngineList("");
    iMetaManager = DefaultMetaManager.getInstance();
  }

  @AfterAll
  public static void afterClass() {
    iMetaManager = null;
  }

  @AfterEach
  public void tearDown() {}

  @Test
  public void storageEngineTest() {
    List<StorageEngineMeta> storageEngines = iMetaManager.getStorageEngineList();
    // 初始情况下没有存储数据后端
    assertEquals(0, storageEngines.size());
    // 增加一个数据后端
    Map<String, String> extraParams = new HashMap<>();
    extraParams.put("username", "root");
    extraParams.put("password", "root");
    extraParams.put("sessionPoolSize", "20");
    StorageEngineMeta engine1 =
        new StorageEngineMeta(
            0,
            "127.0.0.1",
            1001,
            extraParams,
            StorageEngineType.iotdb12,
            iMetaManager.getIginxId());
    iMetaManager.addStorageEngines(Collections.singletonList(engine1));
    // 查询数据后端
    storageEngines = iMetaManager.getStorageEngineList();
    assertEquals(1, storageEngines.size());
    assertEquals(1001, storageEngines.get(0).getPort());
    assertEquals(iMetaManager.getIginxId(), storageEngines.get(0).getCreatedBy());
  }

  @Test
  public void storageUnitAndFragmentTest() {
    // TODO: 测试优先级
  }

  @ParameterizedTest
  @MethodSource("provideColumnsIntervals")
  public void specialCharInColumnIntervalOfFragmentMeta(ColumnsInterval interval) throws Exception {
    FragmentMeta fragmentMeta =
        new FragmentMeta(interval, KeyInterval.getDefaultKeyInterval(), "test");
    iMetaManager.addFragment(fragmentMeta);
    try {
      long pointsCount = System.identityHashCode(fragmentMeta);
      iMetaManager.updateFragmentPoints(fragmentMeta, pointsCount);
      Map<FragmentMeta, Long> points = iMetaManager.loadFragmentPoints();
      assertEquals(pointsCount, points.get(fragmentMeta).longValue());
    } finally {
      iMetaManager.removeFragment(fragmentMeta);
    }
  }

  @ParameterizedTest
  @MethodSource("provideNonEmptyColumnsIntervals")
  public void fragmentHeatCanBeLoaded(ColumnsInterval interval) throws Exception {
    FragmentMeta fragmentMeta =
        new FragmentMeta(interval, KeyInterval.getDefaultKeyInterval(), "test");
    iMetaManager.addFragment(fragmentMeta);
    try {
      iMetaManager.updateFragmentHeat(
          Collections.singletonMap(fragmentMeta, 3L), Collections.singletonMap(fragmentMeta, 50L));
      assertFragmentHeat(fragmentMeta, 3L, 50L);
      // 再次上报时累加
      iMetaManager.updateFragmentHeat(
          Collections.singletonMap(fragmentMeta, 4L), Collections.singletonMap(fragmentMeta, 60L));
      assertFragmentHeat(fragmentMeta, 7L, 110L);
    } finally {
      iMetaManager.removeFragment(fragmentMeta);
    }
  }

  @Test
  public void clearMonitorsRemovesFragmentHeat() throws Exception {
    FragmentMeta fragmentMeta =
        new FragmentMeta(
            new ColumnsInterval("heat.a", "heat.b"), KeyInterval.getDefaultKeyInterval(), "test");
    Map<FragmentMeta, Long> localWriteHeat = HotSpotMonitor.getInstance().getWriteHotspotMap();
    Map<FragmentMeta, Long> localReadHeat = HotSpotMonitor.getInstance().getReadHotspotMap();
    iMetaManager.addFragment(fragmentMeta);
    try {
      localWriteHeat.put(fragmentMeta, 3L);
      localReadHeat.put(fragmentMeta, 50L);
      iMetaManager.updateFragmentHeat(localWriteHeat, localReadHeat);
      assertFragmentHeat(fragmentMeta, 3L, 50L);

      // 每个统计周期开始时都会清空，否则热度会跨周期累加
      iMetaManager.clearMonitors();
      assertFragmentHeat(fragmentMeta, null, null);
      assertTrue(localWriteHeat.isEmpty());
      assertTrue(localReadHeat.isEmpty());
    } finally {
      HotSpotMonitor.getInstance().clear();
      iMetaManager.removeFragment(fragmentMeta);
    }
  }

  /** 更新统计数据失败时也要释放锁，否则其他线程和其他节点会一直等待 */
  @Test
  public void failedStatisticsUpdateReleasesItsLock() throws Exception {
    Map<FragmentMeta, Long> invalid = Collections.singletonMap(null, 1L);
    iMetaManager.updateFragmentHeat(invalid, invalid);
    iMetaManager.updateFragmentRequests(invalid, invalid);

    FutureTask<Void> otherThread =
        new FutureTask<>(
            () -> {
              iMetaManager.updateFragmentHeat(Collections.emptyMap(), Collections.emptyMap());
              iMetaManager.updateFragmentRequests(Collections.emptyMap(), Collections.emptyMap());
              return null;
            });
    new Thread(otherThread).start();
    otherThread.get(15, TimeUnit.SECONDS);
  }

  /** clearMonitors 只由列表中的第一个节点执行，退出的节点如果留在列表中，就没有节点清除统计数据 */
  @Test
  @EnabledIfEnvironmentVariable(named = "STORAGE", matches = "etcd")
  public void exitedIginxLeavesTheList() throws Exception {
    Config config = ConfigDescriptor.getInstance().getConfig();
    int retryCount = config.getRetryCount();
    config.setRetryCount(1); // 另一个节点没有提供服务，不需要反复尝试连接它
    try {
      ETCDMetaStorage other = new ETCDMetaStorage();
      long id;
      try {
        id = other.registerIginx(new IginxMeta(0, "127.0.0.1", 1, new HashMap<>())).getId();
        waitUntilListed(id, true);
      } finally {
        other.close();
      }
      waitUntilListed(id, false);
      waitUntilListed(iMetaManager.getIginxId(), true);
    } finally {
      config.setRetryCount(retryCount);
    }
  }

  private static void waitUntilListed(long id, boolean expected) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (iMetaManager.getIginxList().stream().anyMatch(i -> i.getId() == id) != expected) {
      assertTrue(System.nanoTime() < end, "iginx " + id + " listed: " + !expected);
      TimeUnit.MILLISECONDS.sleep(100);
    }
  }

  /** IMetaManager 没有读取请求数和时间序列热度的接口，因此直接检查 etcd 中剩余的键 */
  @Test
  @EnabledIfEnvironmentVariable(named = "STORAGE", matches = "etcd")
  public void clearMonitorsRemovesStatisticsFromEtcd() throws Exception {
    FragmentMeta fragmentMeta =
        new FragmentMeta(
            new ColumnsInterval("requests.a", "requests.b"),
            KeyInterval.getDefaultKeyInterval(),
            "test");
    String[] prefixes = {
      STATISTICS_FRAGMENT_REQUESTS_PREFIX_WRITE,
      STATISTICS_FRAGMENT_REQUESTS_PREFIX_READ,
      STATISTICS_TIMESERIES_HEAT_PREFIX
    };
    iMetaManager.addFragment(fragmentMeta);
    try (Client client =
        Client.builder().endpoints(System.getenv("ETCD_ENDPOINTS").split(",")).build()) {
      iMetaManager.updateFragmentRequests(
          Collections.singletonMap(fragmentMeta, 3L), Collections.singletonMap(fragmentMeta, 50L));
      client
          .getKVClient()
          .put(bytes(STATISTICS_TIMESERIES_HEAT_PREFIX + "/requests.a"), bytes("5"))
          .get();
      for (String prefix : prefixes) {
        assertNotEquals(0, countKeys(client, prefix), prefix);
      }

      iMetaManager.clearMonitors();
      for (String prefix : prefixes) {
        assertEquals(0, countKeys(client, prefix), prefix);
      }
    } finally {
      iMetaManager.removeFragment(fragmentMeta);
    }
  }

  private static long countKeys(Client client, String prefix) throws Exception {
    GetOption option = GetOption.newBuilder().withPrefix(bytes(prefix)).withCountOnly(true).build();
    return client.getKVClient().get(bytes(prefix), option).get().getCount();
  }

  private static ByteSequence bytes(String value) {
    return ByteSequence.from(value, StandardCharsets.UTF_8);
  }

  private static void assertFragmentHeat(FragmentMeta fragmentMeta, Long write, Long read)
      throws Exception {
    Pair<Map<FragmentMeta, Long>, Map<FragmentMeta, Long>> heat = iMetaManager.loadFragmentHeat();
    assertEquals(write, heat.getK().get(fragmentMeta), "write heat");
    assertEquals(read, heat.getV().get(fragmentMeta), "read heat");
  }

  private static Stream<ColumnsInterval> provideColumnsIntervals() {
    return Stream.concat(
        Stream.of(
            new ColumnsInterval("start column", "end column"), // 正常情况
            new ColumnsInterval(null, null), // 两端为 null
            new ColumnsInterval("null", "null"), // 两端为 null
            new ColumnsInterval("start column", null), // 仅结束列为 null
            new ColumnsInterval(null, "end column"), // 仅开始列为 null
            new ColumnsInterval("", ""), // 空字符串
            new ColumnsInterval(" ", " "), // 空格
            new ColumnsInterval(
                "data.sensor\\.1.temp",
                "data.sensor\\.2.temp"), // Basic directory structure with escaped dots
            new ColumnsInterval(
                "sys.dev\\.a.metrics", "sys.dev\\.z.metrics"), // Mixed escaped and directory dot
            new ColumnsInterval(
                "log\\.2024\\.03.data",
                "log\\.2024\\.04.data"), // Multiple escaped dots in sequence
            new ColumnsInterval(
                "org.apache.commons\\.io.files",
                "org.apache.commons\\.lang.utils"), // Deeper directory structure
            new ColumnsInterval(
                "com.app\\.v1\\.0.config",
                "com.app\\.v2\\.0.config"), // Complex path with version numbers
            new ColumnsInterval("特殊字符.测试", "结束列.测试"), // Unicode 字符
            new ColumnsInterval("\\Dab.cd\\N-", "-ab\\\\.c\\.d") // 包含转义字符
            ),
        "-\\_:@#$~^{}\""
            .chars()
            .mapToObj(c -> new ColumnsInterval("start" + (char) c, "end" + (char) c)));
  }

  /** 读取热度时按区间相交查找分片，不含任何列的区间（起始列不小于结束列）查不到，因此交换颠倒的两端，并去掉两端相等的区间 */
  private static Stream<ColumnsInterval> provideNonEmptyColumnsIntervals() {
    return provideColumnsIntervals()
        .map(i -> i.isIntersect(i) ? i : new ColumnsInterval(i.getEndColumn(), i.getStartColumn()))
        .filter(i -> i.isIntersect(i));
  }
}
