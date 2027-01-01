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

import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.metadata.exception.MetaStorageException;
import cn.edu.tsinghua.iginx.metadata.storage.etcd.ETCDMetaStorage;
import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.options.DeleteOption;
import io.etcd.jetcd.options.GetOption;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Stream;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** 两个 {@link ETCDMetaStorage} 相当于两个 IGinX 节点，检查它们的锁通过 etcd 互斥 */
@EnabledIfEnvironmentVariable(named = "STORAGE", matches = "etcd")
public class ETCDMetaStorageLockTest {

  private static final String LOCK_PREFIX = "/lock/";

  /** ETCDMetaStorage 中锁的租约时间 */
  private static final long LEASE_SECONDS = 30;

  private static Client client;

  private Node first;

  private Node second;

  private interface Action {
    void run(ETCDMetaStorage storage) throws Exception;
  }

  /** 释放锁的线程必须是加锁的线程，因此每个节点固定使用一个线程 */
  private static final class Node {

    final ETCDMetaStorage storage = new ETCDMetaStorage();

    final ExecutorService thread =
        Executors.newSingleThreadExecutor(
            r -> {
              Thread t = new Thread(r, "lock-test-node");
              t.setDaemon(true);
              return t;
            });

    Future<?> start(Action action) {
      return thread.submit(
          () -> {
            action.run(storage);
            return null;
          });
    }

    void run(Action action) throws Exception {
      finish(start(action));
    }

    void close() throws MetaStorageException {
      thread.shutdownNow();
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
  public void openNodes() {
    first = new Node();
    second = new Node();
  }

  @AfterEach
  public void closeNodes() throws Exception {
    first.close();
    second.close();
    // 失败的用例可能没有释放锁，不能影响后面的用例
    ByteSequence key = bytes(LOCK_PREFIX);
    client.getKVClient().delete(key, DeleteOption.newBuilder().withPrefix(key).build()).get();
  }

  private static Stream<Arguments> locks() {
    return Stream.of(
        lock("storageUnit", ETCDMetaStorage::lockStorageUnit, ETCDMetaStorage::releaseStorageUnit),
        lock("fragment", ETCDMetaStorage::lockFragment, ETCDMetaStorage::releaseFragment),
        lock(
            "timeseriesHeatCounter",
            ETCDMetaStorage::lockTimeseriesHeatCounter,
            ETCDMetaStorage::releaseTimeseriesHeatCounter),
        lock(
            "fragmentRequestsCounter",
            ETCDMetaStorage::lockFragmentRequestsCounter,
            ETCDMetaStorage::releaseFragmentRequestsCounter),
        lock(
            "fragmentHeatCounter",
            ETCDMetaStorage::lockFragmentHeatCounter,
            ETCDMetaStorage::releaseFragmentHeatCounter),
        lock(
            "reshardStatus",
            ETCDMetaStorage::lockReshardStatus,
            ETCDMetaStorage::releaseReshardStatus),
        lock(
            "reshardCounter",
            ETCDMetaStorage::lockReshardCounter,
            ETCDMetaStorage::releaseReshardCounter),
        lock(
            "maxActiveEndKeyStatistics",
            ETCDMetaStorage::lockMaxActiveEndKeyStatistics,
            ETCDMetaStorage::releaseMaxActiveEndKeyStatistics));
  }

  private static Arguments lock(String name, Action lock, Action release) {
    return Arguments.of(name, lock, release);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("locks")
  public void secondNodeWaitsUntilFirstReleases(String name, Action lock, Action release)
      throws Exception {
    first.run(lock);
    Future<?> waiting = second.start(lock);
    assertWaiting(waiting, 1);

    first.run(release);
    finish(waiting);
    second.run(release);
    assertEquals(0, countLocks(), "every lock key must be removed");
  }

  /** 这些锁只在一个方法内部使用，由另一个客户端持有锁来检查 */
  private static Stream<Arguments> operationsWithLock() {
    return Stream.of(
        operation(IGINX_LOCK_NODE, ETCDMetaStorage::loadIginx),
        operation(IGINX_CONNECTION_LOCK_NODE, ETCDMetaStorage::refreshClusterIginxConnectivity),
        operation(USER_LOCK_NODE, storage -> storage.removeUser("lock_test_absent_user")),
        operation(PYFUNCTION_LOCK_NODE, ETCDMetaStorage::loadPyFunction),
        operation(TRANSFORM_JOB_LOCK_NODE, ETCDMetaStorage::loadTransformJobs),
        operation(REPLICA_NUM_LOCK_NODE, storage -> storage.setReplicaNum(1)));
  }

  private static Arguments operation(String lockName, Action action) {
    return Arguments.of(lockName, action);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("operationsWithLock")
  public void operationWaitsForItsLock(String lockName, Action action) throws Exception {
    long lease = client.getLeaseClient().grant(LEASE_SECONDS).get().getID();
    client.getLockClient().lock(bytes(lockName), lease).get();
    Future<?> waiting = first.start(action);
    assertWaiting(waiting, 1);

    client.getLeaseClient().revoke(lease).get();
    finish(waiting);
    assertEquals(0, countLocks(), "every lock key must be removed");
  }

  /** clearMonitors 依次获取这三把锁 */
  @Test
  public void monitorLocksDoNotBlockEachOther() throws Exception {
    first.run(
        storage -> {
          storage.lockFragmentRequestsCounter();
          storage.lockFragmentHeatCounter();
          storage.lockTimeseriesHeatCounter();
          storage.releaseFragmentRequestsCounter();
          storage.releaseFragmentHeatCounter();
          storage.releaseTimeseriesHeatCounter();
        });
  }

  @Test
  public void sameThreadCanLockAgain() throws Exception {
    first.run(ETCDMetaStorage::lockFragment);
    first.run(ETCDMetaStorage::lockFragment);
    first.run(ETCDMetaStorage::releaseFragment);
    Future<?> waiting = second.start(ETCDMetaStorage::lockFragment);
    assertWaiting(waiting, 1);

    first.run(ETCDMetaStorage::releaseFragment);
    finish(waiting);
  }

  @Test
  public void releaseWithoutLockFails() {
    ExecutionException failure =
        assertThrows(ExecutionException.class, () -> first.run(ETCDMetaStorage::releaseFragment));
    assertInstanceOf(MetaStorageException.class, failure.getCause());
  }

  /** 持有锁和排队的时间都超过租约时，仍然只有一个节点持有锁 */
  @Test
  public void lockOutlivesItsLease() throws Exception {
    first.run(ETCDMetaStorage::lockFragment);
    Future<?> waiting = second.start(ETCDMetaStorage::lockFragment);
    assertWaiting(waiting, LEASE_SECONDS + 10);

    first.run(ETCDMetaStorage::releaseFragment);
    finish(waiting);
    assertEquals(1, countLocks(), "the waiting node must hold the lock now");
    second.run(ETCDMetaStorage::releaseFragment);
  }

  /** 累加时先读后写，没有互斥就会丢失更新 */
  @Test
  public void concurrentUpdatesAreNotLost() throws Exception {
    FragmentMeta fragment =
        new FragmentMeta(
            new ColumnsInterval("lock.a", "lock.b"), KeyInterval.getDefaultKeyInterval(), "test");
    Map<FragmentMeta, Long> heat = Collections.singletonMap(fragment, 1L);
    int rounds = 20;
    Action action =
        storage -> {
          for (int i = 0; i < rounds; i++) {
            storage.lockFragmentHeatCounter();
            try {
              storage.updateFragmentHeat(heat, heat);
              storage.incrementFragmentHeatCounter();
            } finally {
              storage.releaseFragmentHeatCounter();
            }
          }
        };
    first.run(
        storage -> {
          storage.resetFragmentHeatCounter();
          storage.removeFragmentHeat();
        });

    Future<?> other = second.start(action);
    first.start(action).get(60, TimeUnit.SECONDS);
    other.get(60, TimeUnit.SECONDS);

    assertEquals(2 * rounds, first.storage.getFragmentHeatCounter(), "counter");
    assertEquals(2 * rounds, readNumber(STATISTICS_FRAGMENT_HEAT_PREFIX_WRITE), "write heat");
    assertEquals(2 * rounds, readNumber(STATISTICS_FRAGMENT_HEAT_PREFIX_READ), "read heat");
    first.run(ETCDMetaStorage::removeFragmentHeat);
  }

  private static void assertWaiting(Future<?> future, long seconds) {
    assertThrows(
        TimeoutException.class,
        () -> future.get(seconds, TimeUnit.SECONDS),
        "must wait while another node holds the lock");
  }

  /** 远小于租约时间，因此靠租约过期才得到锁时会失败 */
  private static void finish(Future<?> future) throws Exception {
    future.get(LEASE_SECONDS / 2, TimeUnit.SECONDS);
  }

  private static long countLocks() throws Exception {
    GetOption option =
        GetOption.newBuilder().withPrefix(bytes(LOCK_PREFIX)).withCountOnly(true).build();
    return client.getKVClient().get(bytes(LOCK_PREFIX), option).get().getCount();
  }

  private static long readNumber(String prefix) throws Exception {
    GetOption option = GetOption.newBuilder().withPrefix(bytes(prefix)).build();
    return Long.parseLong(
        client
            .getKVClient()
            .get(bytes(prefix), option)
            .get()
            .getKvs()
            .get(0)
            .getValue()
            .toString(StandardCharsets.UTF_8));
  }

  private static ByteSequence bytes(String value) {
    return ByteSequence.from(value, StandardCharsets.UTF_8);
  }
}
