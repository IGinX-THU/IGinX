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
package cn.edu.tsinghua.iginx.metadata.storage.etcd;

import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.KeyValue;
import io.etcd.jetcd.lease.LeaseKeepAliveResponse;
import io.etcd.jetcd.op.Op;
import io.etcd.jetcd.options.PutOption;
import io.etcd.jetcd.support.CloseableClient;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 本节点在 etcd 中的记录：节点的信息，以及它能连接的节点和数据源。它们绑定在同一个租约上，节点运行时一直存在，退出后自动消失，相当于 ZooKeeper 的临时节点。
 *
 * <p>与 etcd 失去联系或进程停顿的时间超过租约时，仍在运行的节点也会丢失租约，而 jetcd 0.5.11 不会恢复它：etcd 回复租约不存在时调用 onError，超过本地期限时只调用
 * onCompleted，之后都不再续约。这时申请新的租约，重新写入全部记录，因此节点的 id 和连接不变。租约到期后 etcd 中已经没有这些记录，所以在内存中保留它们的内容。
 */
final class EtcdNodeRegistration implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(EtcdNodeRegistration.class);

  /** 节点异常退出后，其他节点最多还能看到它这么久；与 etcd 失去联系的时间在此之内时，其他节点不会察觉。 */
  static final long LEASE_SECONDS = 30;

  private static final long RETRY_SECONDS = 1;

  private static final long REVOKE_TIMEOUT_SECONDS = 5;

  private static final long NO_LEASE = 0;

  private final Client client;

  /** 节点的信息的键，其他记录与它一起写入 */
  private final ByteSequence key;

  /** jetcd 的回调持有它自己的锁，不能在其中访问 etcd，因此恢复都在这个线程池中执行。 */
  private final ScheduledExecutorService scheduler;

  // guarded by this: 绑定在租约上的全部记录
  private final Map<ByteSequence, ByteSequence> records = new LinkedHashMap<>();

  // guarded by this: 正在续约的租约
  private long lease = NO_LEASE;

  // guarded by this
  private CloseableClient renewal;

  // guarded by this
  private boolean closed = false;

  EtcdNodeRegistration(
      Client client, ByteSequence key, ByteSequence value, ScheduledExecutorService scheduler) {
    this.client = client;
    this.key = key;
    this.scheduler = scheduler;
    records.put(key, value);
  }

  synchronized void register() throws ExecutionException, InterruptedException {
    stopRenewal();
    long granted = client.getLeaseClient().grant(LEASE_SECONDS).get().getID();
    PutOption option = PutOption.newBuilder().withLeaseId(granted).build();
    // 一次写入全部记录：原来的租约可能还没有到期，仍然绑定在它上面的记录之后会消失
    Op[] puts =
        records.entrySet().stream()
            .map(record -> Op.put(record.getKey(), record.getValue(), option))
            .toArray(Op[]::new);
    client.getKVClient().txn().Then(puts).commit().get();
    lease = granted;
    renewal = client.getLeaseClient().keepAlive(granted, new RenewalObserver(granted));
  }

  /** 本节点写入的记录，没有时返回 null。租约丢失后、重新登记前，它不在 etcd 中。 */
  synchronized ByteSequence get(ByteSequence record) {
    return records.get(record);
  }

  /** 写入一条记录，content 为 null 时删除它。记录与节点的信息一起消失，也一起恢复。 */
  synchronized void update(ByteSequence record, ByteSequence content)
      throws ExecutionException, InterruptedException {
    ByteSequence previous = records.get(record);
    remember(record, content);
    try {
      if (content == null) {
        client.getKVClient().delete(record).get();
      } else if (!putWithLease(record, content)) {
        register();
      }
    } catch (Exception e) {
      // 不知道 etcd 是否已经执行，因此恢复原来的内容，并使用新的租约重新写入全部记录
      remember(record, previous);
      stopRenewal();
      check();
      throw e;
    }
  }

  // called with this held
  private void remember(ByteSequence record, ByteSequence content) {
    if (content == null) {
      records.remove(record);
    } else {
      records.put(record, content);
    }
  }

  /** 租约已经丢失时返回 false。etcd 中的租约可能已经到期，而 jetcd 还没有发现。 */
  private boolean putWithLease(ByteSequence record, ByteSequence content)
      throws ExecutionException, InterruptedException {
    if (lease == NO_LEASE) {
      return false;
    }
    PutOption option = PutOption.newBuilder().withLeaseId(lease).build();
    try {
      client.getKVClient().put(record, content, option).get();
      return true;
    } catch (ExecutionException e) {
      // jetcd 的 KV 不转换这个错误，gRPC 的异常被包装在多层 ExecutionException 中
      if (Status.fromThrowable(e).getCode() == Status.Code.NOT_FOUND) {
        return false;
      }
      throw e;
    }
  }

  /** 节点的信息可能已经不在 etcd 中：检查，并在需要时重新登记。不会阻塞。 */
  void check() {
    schedule(this::restore, 0);
  }

  private void schedule(Runnable task, long delaySeconds) {
    try {
      scheduler.schedule(task, delaySeconds, TimeUnit.SECONDS);
    } catch (RejectedExecutionException e) {
      LOGGER.debug("{} is not restored: the meta storage is closed", name());
    }
  }

  private synchronized void restore() {
    if (closed) {
      return;
    }
    try {
      if (isRegistered()) {
        return;
      }
      LOGGER.warn("{} is lost while this node is running, register it again", name());
      register();
      LOGGER.info("{} is registered again", name());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (Exception e) {
      LOGGER.warn("cannot register {} again yet: ", name(), e);
      schedule(this::restore, RETRY_SECONDS);
    }
  }

  private boolean isRegistered() throws ExecutionException, InterruptedException {
    if (lease == NO_LEASE) {
      return false;
    }
    List<KeyValue> entries = client.getKVClient().get(key).get().getKvs();
    return !entries.isEmpty() && entries.get(0).getLease() == lease;
  }

  private synchronized void onRenewalStopped(long stopped) {
    if (stopped == lease) {
      stopRenewal();
      restore();
    }
  }

  // called with this held
  private void stopRenewal() {
    lease = NO_LEASE;
    if (renewal != null) {
      renewal.close();
      renewal = null;
    }
  }

  /** 节点正常退出：不等租约到期，立即删除它的信息。 */
  @Override
  public synchronized void close() {
    closed = true;
    long current = lease;
    stopRenewal();
    if (current == NO_LEASE) {
      return;
    }
    try {
      client.getLeaseClient().revoke(current).get(REVOKE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    } catch (Exception e) {
      if (e instanceof InterruptedException) Thread.currentThread().interrupt();
      LOGGER.warn("cannot remove {} now, it expires in {} s: ", name(), LEASE_SECONDS, e);
    }
  }

  private String name() {
    return key.toString(StandardCharsets.UTF_8);
  }

  private final class RenewalObserver implements StreamObserver<LeaseKeepAliveResponse> {

    private final long renewed;

    RenewalObserver(long renewed) {
      this.renewed = renewed;
    }

    @Override
    public void onNext(LeaseKeepAliveResponse response) {}

    @Override
    public void onError(Throwable throwable) {
      LOGGER.warn("the lease of {} is lost: ", name(), throwable);
      schedule(() -> onRenewalStopped(renewed), 0);
    }

    @Override
    public void onCompleted() {
      LOGGER.warn("the lease of {} was not renewed in time", name());
      schedule(() -> onRenewalStopped(renewed), 0);
    }
  }
}
