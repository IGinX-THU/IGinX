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

import static cn.edu.tsinghua.iginx.metadata.storage.constant.Constant.*;
import static cn.edu.tsinghua.iginx.metadata.utils.ColumnsIntervalUtils.fromString;
import static cn.edu.tsinghua.iginx.metadata.utils.ReshardStatus.*;

import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.exception.SessionException;
import cn.edu.tsinghua.iginx.metadata.cache.IMetaCache;
import cn.edu.tsinghua.iginx.metadata.entity.*;
import cn.edu.tsinghua.iginx.metadata.exception.MetaStorageException;
import cn.edu.tsinghua.iginx.metadata.hook.*;
import cn.edu.tsinghua.iginx.metadata.storage.IMetaStorage;
import cn.edu.tsinghua.iginx.metadata.storage.StorageConnectionIds;
import cn.edu.tsinghua.iginx.metadata.utils.ReshardStatus;
import cn.edu.tsinghua.iginx.session.Session;
import cn.edu.tsinghua.iginx.utils.JsonUtils;
import cn.edu.tsinghua.iginx.utils.Pair;
import io.etcd.jetcd.*;
import io.etcd.jetcd.kv.GetResponse;
import io.etcd.jetcd.kv.TxnResponse;
import io.etcd.jetcd.op.Cmp;
import io.etcd.jetcd.op.CmpTarget;
import io.etcd.jetcd.op.Op;
import io.etcd.jetcd.options.DeleteOption;
import io.etcd.jetcd.options.GetOption;
import io.etcd.jetcd.options.PutOption;
import io.etcd.jetcd.support.CloseableClient;
import io.etcd.jetcd.support.Observers;
import io.etcd.jetcd.watch.WatchEvent;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.stream.LongStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ETCDMetaStorage implements IMetaStorage {

  private static final Logger LOGGER = LoggerFactory.getLogger(ETCDMetaStorage.class);

  private static final String IGINX_ID = "/id/iginx";

  private static final String STORAGE_ID = "/id/storage";

  private static final String STORAGE_UNIT_ID = "/id/unit";

  private static final String FRAGMENT_REQUESTS_COUNTER_LOCK_NODE =
      "/lock/counter/fragment/requests";

  private static final long LOCK_LEASE_SECONDS = 30; // 锁的租约时间，持有锁期间会一直续约

  private static ETCDMetaStorage INSTANCE = null;

  private final ClusterLock storageUnitLock = new ClusterLock(STORAGE_UNIT_LOCK_NODE);
  private final ClusterLock fragmentLock = new ClusterLock(FRAGMENT_LOCK_NODE);
  private final ClusterLock timeseriesHeatCounterLock =
      new ClusterLock(TIMESERIES_HEAT_COUNTER_LOCK_NODE);
  private final ClusterLock fragmentRequestsCounterLock =
      new ClusterLock(FRAGMENT_REQUESTS_COUNTER_LOCK_NODE);
  private final ClusterLock fragmentHeatCounterLock =
      new ClusterLock(FRAGMENT_HEAT_COUNTER_LOCK_NODE);
  private final ClusterLock reshardStatusLock = new ClusterLock(RESHARD_STATUS_LOCK_NODE);
  private final ClusterLock reshardCounterLock = new ClusterLock(RESHARD_COUNTER_LOCK_NODE);
  private final ClusterLock maxActiveEndKeyStatisticsLock =
      new ClusterLock(ACTIVE_END_TIME_COUNTER_LOCK_NODE);

  private Client client;

  /** Re-creates failed watches (see {@link EtcdPrefixWatch}). */
  private final ScheduledExecutorService watchScheduler =
      Executors.newSingleThreadScheduledExecutor(
          r -> {
            Thread thread = new Thread(r, "etcd-meta-watch");
            thread.setDaemon(true);
            return thread;
          });

  /** 单独的线程：watchScheduler 可能被其他节点的连接检查长时间占用，而租约丢失后需要立即恢复 */
  private final ScheduledExecutorService registrationScheduler =
      Executors.newSingleThreadScheduledExecutor(
          r -> {
            Thread thread = new Thread(r, "etcd-node-registration");
            thread.setDaemon(true);
            return thread;
          });

  /** 通过本实例登记的节点，以 etcd 中的键为索引 */
  private final Map<ByteSequence, EtcdNodeRegistration> registrations = new ConcurrentHashMap<>();

  private EtcdPrefixWatch iginxWatcher;
  private IginxChangeHook iginxChangeHook = null;
  private EtcdPrefixWatch storageWatcher;
  private StorageChangeHook storageChangeHook = null;
  private EtcdPrefixWatch storageUnitWatcher;
  private StorageUnitChangeHook storageUnitChangeHook = null;
  private EtcdPrefixWatch fragmentWatcher;
  private FragmentChangeHook fragmentChangeHook = null;
  private EtcdPrefixWatch userWatcher;
  private UserChangeHook userChangeHook = null;
  private EtcdPrefixWatch pyFunctionWatcher;
  private PyFunctionChangeHook pyFunctionChangeHook = null;
  private TransformJobChangeHook transformJobChangeHook = null;

  private EtcdPrefixWatch reshardStatusWatcher;
  private ReshardStatusChangeHook reshardStatusChangeHook = null;
  private EtcdPrefixWatch reshardCounterWatcher;
  private ReshardCounterChangeHook reshardCounterChangeHook = null;
  private EtcdPrefixWatch maxActiveEndTimeStatisticsWatcher;
  private MaxActiveEndKeyStatisticsChangeHook maxActiveEndKeyStatisticsChangeHook = null;

  private final int IGINX_NODE_LENGTH = 7;

  private final int STORAGE_ENGINE_NODE_LENGTH = 10;

  private String generateID(String prefix, long idLength, long val) {
    return String.format(prefix + "%0" + idLength + "d", val);
  }

  public ETCDMetaStorage() {
    this(createClient());
  }

  private static Client createClient() {
    io.etcd.jetcd.ClientBuilder builder =
        Client.builder()
            .endpoints(ConfigDescriptor.getInstance().getConfig().getEtcdEndpoints().split(","));
    cn.edu.tsinghua.iginx.security.SecurityConfig security =
        cn.edu.tsinghua.iginx.security.SecurityConfig.getInstance();
    if (security.get("etcd.user") != null) {
      builder
          .user(
              ByteSequence.from(security.get("etcd.user"), java.nio.charset.StandardCharsets.UTF_8))
          .password(
              ByteSequence.from(
                  security.get("etcd.password"), java.nio.charset.StandardCharsets.UTF_8));
    }
    return builder.build();
  }

  /** Uses the given client; the instance closes it in {@link #close()}. */
  ETCDMetaStorage(Client client) {
    this.client = client;

    // 注册 iginx 的监听
    this.iginxWatcher =
        watchPrefix(
            IGINX_INFO_NODE_PREFIX,
            event -> {
              EtcdNodeRegistration own = registrations.get(event.getKeyValue().getKey());
              if (own != null && event.getEventType() == WatchEvent.EventType.DELETE) {
                // 本节点仍在运行，不能把自己移出节点列表，而是重新登记
                own.check();
                return;
              }
              if (ETCDMetaStorage.this.iginxChangeHook == null) {
                return;
              }
              IginxMeta iginx;
              switch (event.getEventType()) {
                case PUT:
                  iginx =
                      JsonUtils.fromJson(
                          event.getKeyValue().getValue().getBytes(), IginxMeta.class);
                  LOGGER.info(
                      "new iginx comes to cluster: id = {} ,ip = {} , port = {}",
                      iginx.getId(),
                      iginx.getIp(),
                      iginx.getPort());
                  ETCDMetaStorage.this.iginxChangeHook.onChange(iginx.getId(), iginx);
                  break;
                case DELETE:
                  iginx =
                      JsonUtils.fromJson(event.getPrevKV().getValue().getBytes(), IginxMeta.class);
                  LOGGER.info(
                      "iginx leave from cluster: id = {} ,ip = {} , port = {}",
                      iginx.getId(),
                      iginx.getIp(),
                      iginx.getPort());
                  iginxChangeHook.onChange(iginx.getId(), null);
                  break;
                default:
                  LOGGER.error("unexpected watchEvent: {}", event.getEventType());
                  break;
              }
            });

    // 注册 storage 的监听
    this.storageWatcher =
        watchPrefix(
            STORAGE_ENGINE_NODE_PREFIX,
            event -> {
              if (ETCDMetaStorage.this.storageChangeHook == null) {
                return;
              }
              StorageEngineMeta storageEngine;
              switch (event.getEventType()) {
                case PUT:
                  storageEngine =
                      JsonUtils.fromJson(
                          event.getKeyValue().getValue().getBytes(), StorageEngineMeta.class);
                  LOGGER.info("storage engine meta updated {}", storageEngine.getId());
                  storageChangeHook.onChange(storageEngine.getId(), storageEngine);
                  break;
                case DELETE:
                  storageEngine =
                      JsonUtils.fromJson(
                          event.getPrevKV().getValue().getBytes(), StorageEngineMeta.class);
                  LOGGER.info(
                      "storage engine leave from cluster: id = {} ,ip = {} , port = {}",
                      storageEngine.getId(),
                      storageEngine.getIp(),
                      storageEngine.getPort());
                  storageChangeHook.onChange(storageEngine.getId(), null);
                  break;
                default:
                  LOGGER.error("unexpected watchEvent: {}", event.getEventType());
                  break;
              }
            });

    // 注册 storage unit 的监听
    this.storageUnitWatcher =
        watchState(
            STORAGE_UNIT_NODE_PREFIX,
            event -> {
              if (ETCDMetaStorage.this.storageUnitChangeHook == null) {
                return;
              }
              StorageUnitMeta storageUnit;
              switch (event.getEventType()) {
                case PUT:
                  storageUnit =
                      JsonUtils.fromJson(
                          event.getKeyValue().getValue().getBytes(), StorageUnitMeta.class);
                  storageUnitChangeHook.onChange(storageUnit.getId(), storageUnit);
                  break;
                case DELETE:
                default:
                  LOGGER.error("unexpected watchEvent: {}", event.getEventType());
                  break;
              }
            });

    // 注册 fragment 的监听
    this.fragmentWatcher =
        watchState(
            FRAGMENT_NODE_PREFIX,
            event -> {
              if (ETCDMetaStorage.this.fragmentChangeHook == null) {
                return;
              }
              FragmentMeta fragment;
              switch (event.getEventType()) {
                case PUT:
                  fragment =
                      JsonUtils.fromJson(
                          event.getKeyValue().getValue().getBytes(), FragmentMeta.class);
                  boolean isCreate = event.getPrevKV().getVersion() == 0; // 上一次如果是 0，意味着就是创建
                  fragmentChangeHook.onChange(isCreate, fragment);
                  break;
                case DELETE:
                default:
                  LOGGER.error("unexpected watchEvent: {}", event.getEventType());
                  break;
              }
            });

    // 注册 user 的监听
    this.userWatcher =
        watchState(
            USER_NODE_PREFIX,
            event -> {
              if (ETCDMetaStorage.this.userChangeHook == null) {
                return;
              }
              UserMeta userMeta;
              switch (event.getEventType()) {
                case PUT:
                  userMeta =
                      JsonUtils.fromJson(event.getKeyValue().getValue().getBytes(), UserMeta.class);
                  userMeta.setRevision(event.getKeyValue().getModRevision());
                  userMeta.setIncarnation(event.getKeyValue().getCreateRevision());
                  userChangeHook.onChange(userMeta.getUsername(), userMeta, userMeta.getRevision());
                  break;
                case DELETE:
                  userMeta =
                      JsonUtils.fromJson(event.getPrevKV().getValue().getBytes(), UserMeta.class);
                  userChangeHook.onChange(
                      userMeta.getUsername(), null, event.getKeyValue().getModRevision());
                  break;
                default:
                  LOGGER.error("unexpected watchEvent: {}", event.getEventType());
                  break;
              }
            });

    // 注册 python function 的监听
    this.pyFunctionWatcher =
        watchState(
            PYFUNCTION_NODE_PREFIX,
            event -> {
              if (ETCDMetaStorage.this.pyFunctionChangeHook == null) {
                return;
              }
              PyFunctionMeta functionMeta;
              switch (event.getEventType()) {
                case PUT:
                  functionMeta =
                      JsonUtils.fromJson(
                          event.getKeyValue().getValue().getBytes(), PyFunctionMeta.class);
                  pyFunctionChangeHook.onChange(functionMeta.getName(), functionMeta);
                  break;
                case DELETE:
                  functionMeta =
                      JsonUtils.fromJson(
                          event.getPrevKV().getValue().getBytes(), PyFunctionMeta.class);
                  pyFunctionChangeHook.onChange(functionMeta.getName(), null);
                  break;
                default:
                  LOGGER.error("unexpected watchEvent: {}", event.getEventType());
                  break;
              }
            });

    // 注册 reshardStatus 的监听
    this.reshardStatusWatcher =
        watchPrefix(
            RESHARD_STATUS_NODE_PREFIX,
            event -> {
              if (ETCDMetaStorage.this.reshardStatusChangeHook == null) {
                return;
              }
              ReshardStatus status;
              switch (event.getEventType()) {
                case PUT:
                  status =
                      JsonUtils.fromJson(
                          event.getKeyValue().getValue().getBytes(), ReshardStatus.class);
                  reshardStatusChangeHook.onChange(status);
                  break;
                case DELETE:
                  status =
                      JsonUtils.fromJson(
                          event.getPrevKV().getValue().getBytes(), ReshardStatus.class);
                  reshardStatusChangeHook.onChange(status);
                  break;
                default:
                  LOGGER.error("unexpected watchEvent: {}", event.getEventType());
                  break;
              }
            });

    // 注册 reshardCounter 的监听
    this.reshardCounterWatcher =
        watchPrefix(
            RESHARD_COUNTER_NODE_PREFIX,
            event -> {
              if (ETCDMetaStorage.this.reshardCounterChangeHook == null) {
                return;
              }
              int counter;
              switch (event.getEventType()) {
                case PUT:
                  counter =
                      JsonUtils.fromJson(event.getKeyValue().getValue().getBytes(), Integer.class);
                  reshardCounterChangeHook.onChange(counter);
                  break;
                case DELETE:
                  counter =
                      JsonUtils.fromJson(event.getPrevKV().getValue().getBytes(), Integer.class);
                  reshardCounterChangeHook.onChange(counter);
                  break;
                default:
                  LOGGER.error("unexpected watchEvent: {}", event.getEventType());
                  break;
              }
            });

    // 注册 maxActiveEndTimeStatistics 的监听
    this.maxActiveEndTimeStatisticsWatcher =
        watchPrefix(
            MAX_ACTIVE_END_TIME_STATISTICS_NODE_PREFIX,
            event -> {
              if (ETCDMetaStorage.this.maxActiveEndKeyStatisticsChangeHook == null) {
                return;
              }
              long endTime;
              switch (event.getEventType()) {
                case PUT:
                  endTime =
                      JsonUtils.fromJson(event.getKeyValue().getValue().getBytes(), Long.class);
                  maxActiveEndKeyStatisticsChangeHook.onChange(endTime);
                  break;
                case DELETE:
                  endTime = JsonUtils.fromJson(event.getPrevKV().getValue().getBytes(), Long.class);
                  maxActiveEndKeyStatisticsChangeHook.onChange(endTime);
                  break;
                default:
                  LOGGER.error("unexpected watchEvent: {}", event.getEventType());
                  break;
              }
            });
  }

  /** Watches a prefix whose hook reacts to each change once, e.g. by counting or connecting. */
  private EtcdPrefixWatch watchPrefix(String prefix, Consumer<WatchEvent> handler) {
    return watchPrefix(prefix, handler, false);
  }

  /** Watches a prefix whose hook applies the state of the key; a failed change is retried. */
  private EtcdPrefixWatch watchState(String prefix, Consumer<WatchEvent> handler) {
    return watchPrefix(prefix, handler, true);
  }

  private EtcdPrefixWatch watchPrefix(
      String prefix, Consumer<WatchEvent> handler, boolean retryFailed) {
    EtcdPrefixWatch watch =
        new EtcdPrefixWatch(client, prefix, handler, retryFailed, watchScheduler);
    watch.start();
    return watch;
  }

  public static ETCDMetaStorage getInstance() {
    if (INSTANCE == null) {
      synchronized (ETCDMetaStorage.class) {
        if (INSTANCE == null) {
          INSTANCE = new ETCDMetaStorage();
        }
      }
    }
    return INSTANCE;
  }

  private long nextId(String category) throws InterruptedException, ExecutionException {
    return client
        .getKVClient()
        .put(
            ByteSequence.from(category.getBytes()),
            ByteSequence.EMPTY,
            PutOption.newBuilder().withPrevKV().build())
        .get()
        .getPrevKv()
        .getVersion();
  }

  @Override
  public Map<Long, IginxMeta> loadIginx() throws MetaStorageException {
    try (StorageMutex ignored = new StorageMutex(IGINX_LOCK_NODE)) {
      Map<Long, IginxMeta> iginxMap = new HashMap<>();
      GetResponse response =
          this.client
              .getKVClient()
              .get(
                  ByteSequence.from(IGINX_INFO_NODE_PREFIX.getBytes()),
                  GetOption.newBuilder()
                      .withPrefix(ByteSequence.from(IGINX_INFO_NODE_PREFIX.getBytes()))
                      .build())
              .get();
      response
          .getKvs()
          .forEach(
              e -> {
                IginxMeta iginx = JsonUtils.fromJson(e.getValue().getBytes(), IginxMeta.class);
                iginxMap.put(iginx.getId(), iginx);
              });
      return iginxMap;
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when load iginx: ", e);
      throw new MetaStorageException(e);
    }
  }

  @Override
  public IginxMeta registerIginx(IginxMeta iginx) throws MetaStorageException {
    try (StorageMutex ignored = new StorageMutex(IGINX_LOCK_NODE)) {
      // 申请一个 id
      long id = nextId(IGINX_ID);
      iginx = new IginxMeta(id, iginx.getIp(), iginx.getPort(), iginx.getExtraParams());
      ByteSequence key =
          ByteSequence.from(generateID(IGINX_INFO_NODE_PREFIX, IGINX_NODE_LENGTH, id).getBytes());
      EtcdNodeRegistration registration =
          new EtcdNodeRegistration(
              client, key, ByteSequence.from(JsonUtils.toJson(iginx)), registrationScheduler);
      registration.register();
      registrations.put(key, registration);
      return iginx;
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when register iginx meta: ", e);
      throw new MetaStorageException(e);
    }
  }

  @Override
  public void registerIginxChangeHook(IginxChangeHook hook) {
    this.iginxChangeHook = hook;
  }

  /**
   * 一次加锁。每次加锁使用单独的租约，构造函数在 etcd 授予锁之后才返回。
   *
   * <p>从申请租约到释放锁期间一直续约，因此排队和持有的时间都可以超过 {@link #LOCK_LEASE_SECONDS}，与 ZooKeeper
   * 的临时节点一致。进程退出后不再续约，其他节点最多等待一个租约的时间。
   *
   * <p>撤销租约会删除锁的键，因此不需要另外调用 unlock。与 etcd 失去联系的时间超过租约时，锁可能已经被其他节点获取，这时释放锁会抛出异常。
   */
  private final class StorageMutex implements AutoCloseable {
    private final String name;
    private final long lease;
    private final CloseableClient renewal;

    StorageMutex(String name) throws MetaStorageException {
      this.name = name;
      try {
        // 先申请租约还能让 jetcd 更新过期的认证令牌：加锁时令牌过期，etcd 返回的错误 jetcd 无法识别，会直接失败
        lease = client.getLeaseClient().grant(LOCK_LEASE_SECONDS).get().getID();
        renewal = client.getLeaseClient().keepAlive(lease, Observers.observer(response -> {}));
        try {
          client.getLockClient().lock(ByteSequence.from(name, StandardCharsets.UTF_8), lease).get();
        } catch (Exception failure) {
          try {
            close();
          } catch (MetaStorageException cleanup) {
            failure.addSuppressed(cleanup);
          }
          throw failure;
        }
      } catch (Exception failure) {
        if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
        throw new MetaStorageException("Cannot acquire " + name, failure);
      }
    }

    @Override
    public void close() throws MetaStorageException {
      renewal.close();
      try {
        client.getLeaseClient().revoke(lease).get();
      } catch (Exception failure) {
        if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
        throw new MetaStorageException(
            "Cannot release " + name + ", its lease may have expired while it was held", failure);
      }
    }
  }

  /** 加锁和释放在不同方法中的锁。必须由加锁的线程释放，同一线程可以重复加锁，与 ZooKeeper 的 InterProcessMutex 一致。 */
  private final class ClusterLock {
    private final String name;
    private final ReentrantLock local = new ReentrantLock();
    private StorageMutex held; // guarded by local

    ClusterLock(String name) {
      this.name = name;
    }

    void acquire() throws MetaStorageException {
      local.lock();
      if (local.getHoldCount() > 1) return;
      try {
        held = new StorageMutex(name);
      } finally {
        if (held == null) local.unlock();
      }
    }

    void release() throws MetaStorageException {
      if (!local.isHeldByCurrentThread()) {
        throw new MetaStorageException("Cannot release " + name + ", this thread does not hold it");
      }
      try {
        if (local.getHoldCount() == 1) {
          StorageMutex mutex = held;
          held = null;
          mutex.close();
        }
      } finally {
        local.unlock();
      }
    }
  }

  @Override
  public Map<Long, StorageEngineMeta> loadStorageEngine(List<StorageEngineMeta> localStorageEngines)
      throws MetaStorageException {
    try (StorageMutex engines = new StorageMutex(STORAGE_ENGINE_LOCK_NODE)) {
      Map<Long, StorageEngineMeta> storageEngines = new HashMap<>();
      GetResponse response =
          this.client
              .getKVClient()
              .get(
                  ByteSequence.from(STORAGE_ENGINE_NODE_PREFIX.getBytes()),
                  GetOption.newBuilder()
                      .withPrefix(ByteSequence.from(STORAGE_ENGINE_NODE_PREFIX.getBytes()))
                      .build())
              .get();
      if (response.getCount() != 0L) { // 服务器上已经有了，本地的不作数
        response
            .getKvs()
            .forEach(
                e -> {
                  StorageEngineMeta storageEngine =
                      JsonUtils.fromJson(e.getValue().getBytes(), StorageEngineMeta.class);
                  storageEngines.put(storageEngine.getId(), storageEngine);
                  LOGGER.info("storage engine meta updated {}", storageEngine.getId());
                  storageChangeHook.onChange(storageEngine.getId(), storageEngine);
                });
      } else { // 服务器上还没有，将本地的注册到服务器上
        for (StorageEngineMeta storageEngine : localStorageEngines) {
          long id = nextId(STORAGE_ID); // 给每个数据后端分配 id
          storageEngine.setId(id);
          storageEngines.put(storageEngine.getId(), storageEngine);
          this.client
              .getKVClient()
              .put(
                  ByteSequence.from(
                      generateID(STORAGE_ENGINE_NODE_PREFIX, STORAGE_ENGINE_NODE_LENGTH, id)
                          .getBytes()),
                  ByteSequence.from(JsonUtils.toJson(storageEngine)))
              .get();
        }
      }
      return storageEngines;
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when load storage: ", e);
      throw new MetaStorageException(e);
    }
  }

  private EtcdNodeRegistration registration(long iginxId) throws MetaStorageException {
    String key = generateID(IGINX_INFO_NODE_PREFIX, IGINX_NODE_LENGTH, iginxId);
    EtcdNodeRegistration registration = registrations.get(ByteSequence.from(key.getBytes()));
    if (registration == null) {
      throw new MetaStorageException("IGinX " + iginxId + " is not registered by this node");
    }
    return registration;
  }

  private ByteSequence storageConnectionKey(long iginxId) {
    return ByteSequence.from(
        generateID(STORAGE_CONNECTION_NODE_PREFIX, IGINX_NODE_LENGTH, iginxId).getBytes());
  }

  private static long[] connectionIds(ByteSequence record) {
    return record == null ? new long[0] : JsonUtils.fromJson(record.getBytes(), long[].class);
  }

  // 本节点的连接以 EtcdNodeRegistration 中的为准：租约丢失后、重新登记前，etcd 中没有它的记录。
  // 调用下面两个方法时持有 STORAGE_CONNECTION_LOCK_NODE。

  private void mergeStorageConnections(long iginxId, LongStream added)
      throws MetaStorageException, ExecutionException, InterruptedException {
    EtcdNodeRegistration node = registration(iginxId);
    ByteSequence key = storageConnectionKey(iginxId);
    long[] ids = mergeConnectionIds(connectionIds(node.get(key)), added);
    if (ids.length > 0) {
      node.update(key, ByteSequence.from(JsonUtils.toJson(ids)));
    }
  }

  /** 返回本节点原来是否连接这个数据源 */
  private boolean removeOwnConnection(long iginxId, long storageEngineId)
      throws MetaStorageException, ExecutionException, InterruptedException {
    EtcdNodeRegistration node = registration(iginxId);
    ByteSequence key = storageConnectionKey(iginxId);
    long[] ids = connectionIds(node.get(key));
    if (!StorageConnectionIds.contains(ids, storageEngineId)) return false;
    long[] remaining = StorageConnectionIds.without(ids, storageEngineId);
    node.update(key, remaining.length == 0 ? null : ByteSequence.from(JsonUtils.toJson(remaining)));
    return true;
  }

  /** 其他节点退出或重新登记时不持有锁，因此只修改读取之后没有变化的记录，否则会把它绑定到原来的租约上 */
  private void removeConnectionOfOther(KeyValue record, long storageEngineId)
      throws ExecutionException, InterruptedException {
    while (record != null) {
      long[] ids = connectionIds(record.getValue());
      if (!StorageConnectionIds.contains(ids, storageEngineId)) return;
      long[] remaining = StorageConnectionIds.without(ids, storageEngineId);
      ByteSequence key = record.getKey();
      Op change =
          remaining.length == 0
              ? Op.delete(key, DeleteOption.DEFAULT)
              : Op.put(
                  key,
                  ByteSequence.from(JsonUtils.toJson(remaining)),
                  PutOption.newBuilder().withLeaseId(record.getLease()).build());
      TxnResponse response =
          client
              .getKVClient()
              .txn()
              .If(new Cmp(key, Cmp.Op.EQUAL, CmpTarget.modRevision(record.getModRevision())))
              .Then(change)
              .Else(Op.get(key, GetOption.DEFAULT))
              .commit()
              .get();
      if (response.isSucceeded()) return;
      List<KeyValue> current = response.getGetResponses().get(0).getKvs();
      record = current.isEmpty() ? null : current.get(0);
    }
  }

  static long[] mergeConnectionIds(long[] existing, LongStream added) {
    return StorageConnectionIds.merge(existing, added);
  }

  @Override
  public long addStorageEngine(long iginxId, StorageEngineMeta storageEngine)
      throws MetaStorageException {
    try (StorageMutex engines = new StorageMutex(STORAGE_ENGINE_LOCK_NODE);
        StorageMutex connections = new StorageMutex(STORAGE_CONNECTION_LOCK_NODE)) {
      long id = nextId(STORAGE_ID);
      storageEngine.setId(id);
      this.client
          .getKVClient()
          .put(
              ByteSequence.from(
                  generateID(STORAGE_ENGINE_NODE_PREFIX, STORAGE_ENGINE_NODE_LENGTH, id)
                      .getBytes()),
              ByteSequence.from(JsonUtils.toJson(storageEngine)))
          .get();

      mergeStorageConnections(iginxId, LongStream.of(id));
      return id;
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when add storage: ", e);
      throw new MetaStorageException(e);
    }
  }

  @Override
  public boolean replaceReadOnlyStorage(StorageEngineMeta replacement) throws MetaStorageException {
    try (StorageMutex ignored = new StorageMutex(STORAGE_ENGINE_LOCK_NODE)) {
      ByteSequence key =
          ByteSequence.from(
              generateID(
                      STORAGE_ENGINE_NODE_PREFIX, STORAGE_ENGINE_NODE_LENGTH, replacement.getId())
                  .getBytes(java.nio.charset.StandardCharsets.UTF_8));
      GetResponse response = client.getKVClient().get(key).get();
      if (response.getCount() == 0) return false;
      StorageEngineMeta prior =
          JsonUtils.fromJson(
              response.getKvs().get(0).getValue().getBytes(), StorageEngineMeta.class);
      if (!prior.isHasData()
          || !prior.isReadOnly()
          || prior.getMountRevision() + 1 != replacement.getMountRevision()) return false;
      client.getKVClient().put(key, ByteSequence.from(JsonUtils.toJson(replacement))).get();
      return true;
    } catch (ExecutionException | InterruptedException ex) {
      if (ex instanceof InterruptedException) Thread.currentThread().interrupt();
      throw new MetaStorageException(
          "Failed to publish read-only mount " + replacement.getId(), ex);
    }
  }

  @Override
  public void removeDummyStorageEngine(long iginxId, long storageEngineId, boolean forAllIginx)
      throws MetaStorageException {
    try (StorageMutex engines = new StorageMutex(STORAGE_ENGINE_LOCK_NODE);
        StorageMutex connections = new StorageMutex(STORAGE_CONNECTION_LOCK_NODE)) {
      String nodeName =
          generateID(STORAGE_ENGINE_NODE_PREFIX, STORAGE_ENGINE_NODE_LENGTH, storageEngineId);
      if (forAllIginx) {
        this.client.getKVClient().delete(ByteSequence.from(nodeName.getBytes())).get();
      }

      boolean removed = removeOwnConnection(iginxId, storageEngineId), connected = false;
      ByteSequence local = storageConnectionKey(iginxId);
      ByteSequence prefix =
          ByteSequence.from(STORAGE_CONNECTION_NODE_PREFIX.getBytes(StandardCharsets.UTF_8));
      KV kv = client.getKVClient();
      for (KeyValue record :
          kv.get(prefix, GetOption.newBuilder().withPrefix(prefix).build()).get().getKvs()) {
        if (local.equals(record.getKey())) continue;
        if (forAllIginx) removeConnectionOfOther(record, storageEngineId);
        else if (StorageConnectionIds.contains(connectionIds(record.getValue()), storageEngineId))
          connected = true;
      }
      if (!forAllIginx && removed && !connected)
        kv.delete(ByteSequence.from(nodeName.getBytes(StandardCharsets.UTF_8))).get();
    } catch (Exception e) {
      LOGGER.error("got error when removing dummy storage engine: ", e);
      throw new MetaStorageException(e);
    }
  }

  @Override
  public void registerStorageChangeHook(StorageChangeHook hook) {
    this.storageChangeHook = hook;
  }

  @Override
  public void refreshAchievableIginx(IginxMeta iginx) throws MetaStorageException {
    try (StorageMutex nodes = new StorageMutex(IGINX_LOCK_NODE);
        StorageMutex connections = new StorageMutex(IGINX_CONNECTION_LOCK_NODE)) {
      List<Long> achievableIds = new ArrayList<>();
      GetResponse response =
          this.client
              .getKVClient()
              .get(
                  ByteSequence.from(IGINX_INFO_NODE_PREFIX.getBytes()),
                  GetOption.newBuilder()
                      .withPrefix(ByteSequence.from(IGINX_INFO_NODE_PREFIX.getBytes()))
                      .build())
              .get();
      response
          .getKvs()
          .forEach(
              e -> {
                IginxMeta iginxMeta = JsonUtils.fromJson(e.getValue().getBytes(), IginxMeta.class);
                if (iginx.getIp().equals(iginxMeta.getIp())
                    && iginx.getPort() == iginxMeta.getPort()) {
                  return;
                }
                // 尝试与集群中其他iginx建立连接
                Session session = new Session(iginxMeta.iginxMetaInfo());
                try {
                  session.openSession();
                  LOGGER.info(
                      "connect to iginx(id = {} ,ip = {} , port = {})",
                      iginxMeta.getId(),
                      iginxMeta.getIp(),
                      iginxMeta.getPort());
                  achievableIds.add(iginxMeta.getId());
                  session.closeSession();
                } catch (SessionException exception) {
                  LOGGER.info(
                      "open session of iginx(id = {} ,ip = {} , port = {}) failed, because: ",
                      iginxMeta.getId(),
                      iginxMeta.getIp(),
                      iginxMeta.getPort(),
                      exception);
                }
              });

      long[] ids = achievableIds.stream().mapToLong(Long::longValue).toArray();
      registration(iginx.getId())
          .update(
              ByteSequence.from(
                  generateID(IGINX_CONNECTION_NODE_PREFIX, IGINX_NODE_LENGTH, iginx.getId())
                      .getBytes()),
              ByteSequence.from(JsonUtils.toJson(ids)));
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when connect to other iginx: ", e);
      throw new MetaStorageException(e);
    }
  }

  @Override
  public Map<Long, Set<Long>> refreshClusterIginxConnectivity() throws MetaStorageException {
    try (StorageMutex ignored = new StorageMutex(IGINX_CONNECTION_LOCK_NODE)) {
      Map<Long, Set<Long>> connectionMap = new HashMap<>();
      GetResponse response =
          this.client
              .getKVClient()
              .get(
                  ByteSequence.from(IGINX_CONNECTION_NODE_PREFIX.getBytes()),
                  GetOption.newBuilder()
                      .withPrefix(ByteSequence.from(IGINX_CONNECTION_NODE_PREFIX.getBytes()))
                      .build())
              .get();
      response
          .getKvs()
          .forEach(
              e -> {
                String keyName = e.getKey().toString(StandardCharsets.UTF_8);
                long fromId =
                    Long.parseLong(keyName.substring(IGINX_CONNECTION_NODE_PREFIX.length()));
                long[] toIds = JsonUtils.fromJson(e.getValue().getBytes(), long[].class);
                for (long toId : toIds) {
                  connectionMap.computeIfAbsent(fromId, k -> new HashSet<>()).add(toId);
                }
              });
      return connectionMap;
    } catch (Exception e) {
      throw new MetaStorageException("get error when update cluster storage connections", e);
    }
  }

  @Override
  public void addStorageConnection(long iginxId, List<StorageEngineMeta> storageEngines)
      throws MetaStorageException {
    try (StorageMutex engines = new StorageMutex(STORAGE_ENGINE_LOCK_NODE);
        StorageMutex connections = new StorageMutex(STORAGE_CONNECTION_LOCK_NODE)) {
      for (StorageEngineMeta storageEngine : storageEngines) {
        GetResponse response =
            this.client
                .getKVClient()
                .get(
                    ByteSequence.from(
                        generateID(
                                STORAGE_ENGINE_NODE_PREFIX,
                                STORAGE_ENGINE_NODE_LENGTH,
                                storageEngine.getId())
                            .getBytes()))
                .get();
        if (response.getCount() != 1) {
          throw new MetaStorageException(
              "Storage engine no longer exists: " + storageEngine.getId());
        } else {
          LOGGER.info("connect to storage engine {}", storageEngine.getId());
        }
      }
      mergeStorageConnections(iginxId, storageEngines.stream().mapToLong(StorageEngineMeta::getId));
    } catch (Exception e) {
      throw new MetaStorageException("get error when add storage connection", e);
    }
  }

  @Override
  public Map<Long, Set<Long>> refreshClusterStorageConnections() throws MetaStorageException {
    try (StorageMutex connections = new StorageMutex(STORAGE_CONNECTION_LOCK_NODE)) {
      Map<Long, Set<Long>> connectionMap = new HashMap<>();
      GetResponse response =
          this.client
              .getKVClient()
              .get(
                  ByteSequence.from(STORAGE_CONNECTION_NODE_PREFIX.getBytes()),
                  GetOption.newBuilder()
                      .withPrefix(ByteSequence.from(STORAGE_CONNECTION_NODE_PREFIX.getBytes()))
                      .build())
              .get();
      response
          .getKvs()
          .forEach(
              e -> {
                String keyName = e.getKey().toString(StandardCharsets.UTF_8);
                long fromId =
                    Long.parseLong(keyName.substring(STORAGE_CONNECTION_NODE_PREFIX.length()));
                long[] toIds = JsonUtils.fromJson(e.getValue().getBytes(), long[].class);
                for (long toId : toIds) {
                  connectionMap.computeIfAbsent(fromId, k -> new HashSet<>()).add(toId);
                }
              });
      return connectionMap;
    } catch (Exception e) {
      throw new MetaStorageException("get error when update cluster storage connections", e);
    }
  }

  @Override
  public Map<String, StorageUnitMeta> loadStorageUnit() throws MetaStorageException {
    try {
      Map<String, StorageUnitMeta> storageUnitMap = new HashMap<>();
      GetResponse response =
          this.client
              .getKVClient()
              .get(
                  ByteSequence.from(STORAGE_UNIT_NODE_PREFIX.getBytes()),
                  GetOption.newBuilder()
                      .withPrefix(ByteSequence.from(STORAGE_UNIT_NODE_PREFIX.getBytes()))
                      .build())
              .get();
      List<KeyValue> kvs = response.getKvs();
      kvs.sort(Comparator.comparing(e -> e.getKey().toString(StandardCharsets.UTF_8)));
      for (KeyValue kv : kvs) {
        StorageUnitMeta storageUnit =
            JsonUtils.fromJson(kv.getValue().getBytes(), StorageUnitMeta.class);
        if (!storageUnit.isMaster()) { // 需要加入到主节点的子节点列表中
          StorageUnitMeta masterStorageUnit = storageUnitMap.get(storageUnit.getMasterId());
          if (masterStorageUnit == null) { // 子节点先于主节点加入系统中，不应该发生，报错
            LOGGER.error(
                "unexpected storage unit {}, because it does not has a master storage unit",
                new String(kv.getValue().getBytes()));
          } else {
            masterStorageUnit.addReplica(storageUnit);
          }
        }
        storageUnitMap.put(storageUnit.getId(), storageUnit);
      }
      return storageUnitMap;
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when load storage unit: ", e);
      throw new MetaStorageException(e);
    }
  }

  @Override
  public void lockStorageUnit() throws MetaStorageException {
    storageUnitLock.acquire();
  }

  @Override
  public String addStorageUnit() throws MetaStorageException {
    try {
      return generateID("unit", STORAGE_ENGINE_NODE_LENGTH, nextId(STORAGE_UNIT_ID));
    } catch (InterruptedException | ExecutionException e) {
      throw new MetaStorageException("add storage unit error: ", e);
    }
  }

  @Override
  public void updateStorageUnit(StorageUnitMeta storageUnitMeta) throws MetaStorageException {
    try {
      client
          .getKVClient()
          .put(
              ByteSequence.from((STORAGE_UNIT_NODE_PREFIX + storageUnitMeta.getId()).getBytes()),
              ByteSequence.from(JsonUtils.toJson(storageUnitMeta)))
          .get();
    } catch (InterruptedException | ExecutionException e) {
      throw new MetaStorageException("update storage unit error: ", e);
    }
  }

  @Override
  public void releaseStorageUnit() throws MetaStorageException {
    storageUnitLock.release();
  }

  @Override
  public void registerStorageUnitChangeHook(StorageUnitChangeHook hook) {
    this.storageUnitChangeHook = hook;
  }

  @Override
  public Map<ColumnsInterval, List<FragmentMeta>> loadFragment() throws MetaStorageException {
    try {
      Map<ColumnsInterval, List<FragmentMeta>> fragmentsMap = new HashMap<>();
      GetResponse response =
          this.client
              .getKVClient()
              .get(
                  ByteSequence.from(FRAGMENT_NODE_PREFIX.getBytes()),
                  GetOption.newBuilder()
                      .withPrefix(ByteSequence.from(FRAGMENT_NODE_PREFIX.getBytes()))
                      .build())
              .get();
      for (KeyValue kv : response.getKvs()) {
        FragmentMeta fragment = JsonUtils.fromJson(kv.getValue().getBytes(), FragmentMeta.class);
        fragmentsMap
            .computeIfAbsent(fragment.getColumnsInterval(), e -> new ArrayList<>())
            .add(fragment);
      }
      return fragmentsMap;
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when load fragments: ", e);
      throw new MetaStorageException(e);
    }
  }

  @Override
  public void lockFragment() throws MetaStorageException {
    fragmentLock.acquire();
  }

  @Override
  public List<FragmentMeta> getFragmentListByColumnNameAndKeyInterval(
      String columnName, KeyInterval keyInterval) {
    try {
      List<FragmentMeta> fragments = new ArrayList<>();
      GetResponse response =
          this.client
              .getKVClient()
              .get(
                  ByteSequence.from(FRAGMENT_NODE_PREFIX.getBytes()),
                  GetOption.newBuilder()
                      .withPrefix(ByteSequence.from(FRAGMENT_NODE_PREFIX.getBytes()))
                      .build())
              .get();
      for (KeyValue kv : response.getKvs()) {
        FragmentMeta fragment = JsonUtils.fromJson(kv.getValue().getBytes(), FragmentMeta.class);
        if (fragment.getKeyInterval().isIntersect(keyInterval)
            && fragment.getColumnsInterval().isContain(columnName)) {
          fragments.add(fragment);
        }
      }
      fragments.sort(
          (o1, o2) -> {
            long s1 = o1.getKeyInterval().getStartKey();
            long s2 = o2.getKeyInterval().getStartKey();
            return Long.compare(s2, s1);
          });
      return fragments;
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when get fragments by columnName and keyInterval: ", e);
    }
    return new ArrayList<>();
  }

  @Override
  public Map<ColumnsInterval, List<FragmentMeta>> getFragmentMapByColumnsIntervalAndKeyInterval(
      ColumnsInterval columnsInterval, KeyInterval keyInterval) {
    try {
      Map<ColumnsInterval, List<FragmentMeta>> fragmentsMap = new HashMap<>();
      GetResponse response =
          this.client
              .getKVClient()
              .get(
                  ByteSequence.from(FRAGMENT_NODE_PREFIX.getBytes()),
                  GetOption.newBuilder()
                      .withPrefix(ByteSequence.from(FRAGMENT_NODE_PREFIX.getBytes()))
                      .build())
              .get();
      for (KeyValue kv : response.getKvs()) {
        FragmentMeta fragment = JsonUtils.fromJson(kv.getValue().getBytes(), FragmentMeta.class);
        if (fragment.getKeyInterval().isIntersect(keyInterval)
            && fragment.getColumnsInterval().isIntersect(columnsInterval)) {
          fragmentsMap
              .computeIfAbsent(fragment.getColumnsInterval(), e -> new ArrayList<>())
              .add(fragment);
        }
      }
      fragmentsMap
          .values()
          .forEach(
              e ->
                  e.sort(
                      (o1, o2) -> {
                        long s1 = o1.getKeyInterval().getStartKey();
                        long s2 = o2.getKeyInterval().getStartKey();
                        return Long.compare(s1, s2);
                      }));
      return fragmentsMap;
    } catch (ExecutionException | InterruptedException e) {
      if (e instanceof InterruptedException) Thread.currentThread().interrupt();
      throw new IllegalStateException("Cannot restore evicted fragment metadata from etcd", e);
    }
  }

  @Override
  public void updateFragment(FragmentMeta fragmentMeta) throws MetaStorageException {
    try {
      client
          .getKVClient()
          .put(
              ByteSequence.from(
                  (FRAGMENT_NODE_PREFIX
                          + fragmentMeta.getColumnsInterval().toString()
                          + "/"
                          + fragmentMeta.getKeyInterval().toString())
                      .getBytes()),
              ByteSequence.from(JsonUtils.toJson(fragmentMeta)))
          .get();
    } catch (InterruptedException | ExecutionException e) {
      throw new MetaStorageException("update storage unit error: ", e);
    }
  }

  @Override
  public void updateFragmentByColumnsInterval(
      ColumnsInterval columnsInterval, FragmentMeta fragmentMeta) throws MetaStorageException {
    try {
      client
          .getKVClient()
          .delete(
              ByteSequence.from(
                  (FRAGMENT_NODE_PREFIX
                          + columnsInterval.toString()
                          + "/"
                          + fragmentMeta.getKeyInterval().toString())
                      .getBytes()));
      GetResponse response =
          this.client
              .getKVClient()
              .get(
                  ByteSequence.from((FRAGMENT_NODE_PREFIX + columnsInterval.toString()).getBytes()),
                  GetOption.newBuilder()
                      .withPrefix(
                          ByteSequence.from(
                              (FRAGMENT_NODE_PREFIX + columnsInterval.toString()).getBytes()))
                      .build())
              .get();
      if (response.getKvs().isEmpty()) {
        client
            .getKVClient()
            .delete(
                ByteSequence.from((FRAGMENT_NODE_PREFIX + columnsInterval.toString()).getBytes()));
      }
      client
          .getKVClient()
          .put(
              ByteSequence.from(
                  (FRAGMENT_NODE_PREFIX
                          + fragmentMeta.getColumnsInterval().toString()
                          + "/"
                          + fragmentMeta.getKeyInterval().toString())
                      .getBytes()),
              ByteSequence.from(JsonUtils.toJson(fragmentMeta)))
          .get();
    } catch (InterruptedException | ExecutionException e) {
      throw new MetaStorageException("update storage unit error: ", e);
    }
  }

  @Override
  public void removeFragment(FragmentMeta fragmentMeta) throws MetaStorageException {
    try {
      client
          .getKVClient()
          .delete(
              ByteSequence.from(
                  (FRAGMENT_NODE_PREFIX
                          + fragmentMeta.getColumnsInterval().toString()
                          + "/"
                          + fragmentMeta.getKeyInterval().toString())
                      .getBytes()));
      // 删除不需要的统计数据
      client
          .getKVClient()
          .delete(
              ByteSequence.from(
                  (STATISTICS_FRAGMENT_REQUESTS_PREFIX_WRITE
                          + "/"
                          + fragmentMeta.getColumnsInterval().toString()
                          + "/"
                          + fragmentMeta.getKeyInterval().toString())
                      .getBytes()));
      client
          .getKVClient()
          .delete(
              ByteSequence.from(
                  (STATISTICS_FRAGMENT_REQUESTS_PREFIX_READ
                          + "/"
                          + fragmentMeta.getColumnsInterval().toString()
                          + "/"
                          + fragmentMeta.getKeyInterval().toString())
                      .getBytes()));
      client
          .getKVClient()
          .delete(
              ByteSequence.from(
                  (STATISTICS_FRAGMENT_POINTS_PREFIX
                          + "/"
                          + fragmentMeta.getColumnsInterval().toString()
                          + "/"
                          + fragmentMeta.getKeyInterval().toString())
                      .getBytes()));
    } catch (Exception e) {
      throw new MetaStorageException("get error when remove fragment", e);
    }
  }

  @Override
  public void addFragment(FragmentMeta fragmentMeta) throws MetaStorageException {
    updateFragment(fragmentMeta);
  }

  @Override
  public void releaseFragment() throws MetaStorageException {
    fragmentLock.release();
  }

  @Override
  public void registerFragmentChangeHook(FragmentChangeHook hook) {
    this.fragmentChangeHook = hook;
  }

  @Override
  public List<UserMeta> loadUser(UserMeta userMeta) throws MetaStorageException {
    Map<String, UserMeta> users = new HashMap<>();
    try (StorageMutex ignored = new StorageMutex(USER_LOCK_NODE)) {
      GetResponse response =
          this.client
              .getKVClient()
              .get(
                  ByteSequence.from(USER_NODE_PREFIX.getBytes()),
                  GetOption.newBuilder()
                      .withPrefix(ByteSequence.from(USER_NODE_PREFIX.getBytes()))
                      .build())
              .get();
      if (response.getCount() != 0L) { // 服务器上已经有了，本地的不作数
        response
            .getKvs()
            .forEach(
                e -> {
                  UserMeta user = JsonUtils.fromJson(e.getValue().getBytes(), UserMeta.class);
                  user.setRevision(e.getModRevision());
                  user.setIncarnation(e.getCreateRevision());
                  users.put(user.getUsername(), user);
                });
        return new ArrayList<>(users.values());
      }
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when load user: ", e);
      throw new MetaStorageException(e);
    }
    // 服务器上没有用户信息，添加本地用户信息
    addUser(userMeta);
    users.put(userMeta.getUsername(), userMeta);
    return new ArrayList<>(users.values());
  }

  @Override
  public void registerUserChangeHook(UserChangeHook hook) {
    userChangeHook = hook;
  }

  @Override
  public void addUser(UserMeta userMeta) throws MetaStorageException {
    updateUser(userMeta);
  }

  @Override
  public void updateUser(UserMeta userMeta) throws MetaStorageException {
    try (StorageMutex ignored = new StorageMutex(USER_LOCK_NODE)) {
      io.etcd.jetcd.kv.PutResponse response =
          this.client
              .getKVClient()
              .put(
                  ByteSequence.from((USER_NODE_PREFIX + userMeta.getUsername()).getBytes()),
                  ByteSequence.from(JsonUtils.toJson(userMeta)),
                  PutOption.newBuilder().withPrevKV().build())
              .get();
      userMeta.setRevision(response.getHeader().getRevision());
      userMeta.setIncarnation(
          response.getPrevKv().getCreateRevision() == 0
              ? userMeta.getRevision()
              : response.getPrevKv().getCreateRevision());
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when add/update user: ", e);
      throw new MetaStorageException(e);
    }
    if (userChangeHook != null) {
      userChangeHook.onChange(userMeta.getUsername(), userMeta, userMeta.getRevision());
    }
  }

  @Override
  public long removeUser(String username) throws MetaStorageException {
    long revision;
    try (StorageMutex ignored = new StorageMutex(USER_LOCK_NODE)) {
      io.etcd.jetcd.kv.DeleteResponse response =
          this.client
              .getKVClient()
              .delete(ByteSequence.from((USER_NODE_PREFIX + username).getBytes()))
              .get();
      revision = response.getHeader().getRevision();
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when remove user: ", e);
      throw new MetaStorageException(e);
    }
    if (userChangeHook != null) {
      userChangeHook.onChange(username, null, revision);
    }
    return revision;
  }

  @Override
  public void registerTimeseriesChangeHook(TimeSeriesChangeHook hook) {}

  @Override
  public void registerVersionChangeHook(VersionChangeHook hook) {}

  @Override
  public boolean election() {
    return false;
  }

  @Override
  public void updateTimeseriesData(Map<String, Double> timeseriesData, long iginxid, long version)
      throws Exception {}

  @Override
  public Map<String, Double> getColumnsData() {
    return null;
  }

  @Override
  public void registerPolicy(long iginxId, int num) throws Exception {}

  @Override
  public int updateVersion() {
    return 0;
  }

  @Override
  public void updateTimeseriesLoad(Map<String, Long> timeseriesLoadMap) throws Exception {
    for (Map.Entry<String, Long> timeseriesLoadEntry : timeseriesLoadMap.entrySet()) {
      String path = STATISTICS_TIMESERIES_HEAT_PREFIX + "/" + timeseriesLoadEntry.getKey();
      if (this.client
              .getKVClient()
              .get(
                  ByteSequence.from(path.getBytes()),
                  GetOption.newBuilder().withPrefix(ByteSequence.from(path.getBytes())).build())
              .get()
          == null) {
        this.client
            .getKVClient()
            .put(
                ByteSequence.from(path.getBytes()),
                ByteSequence.from(JsonUtils.toJson(timeseriesLoadEntry.getValue())))
            .get();
      }
    }
    Map<String, Long> currentTimeseriesLoadMap = loadTimeseriesHeat();
    for (Map.Entry<String, Long> timeseriesLoadEntry : timeseriesLoadMap.entrySet()) {
      String path = STATISTICS_TIMESERIES_HEAT_PREFIX + "/" + timeseriesLoadEntry.getKey();
      this.client
          .getKVClient()
          .put(
              ByteSequence.from(path.getBytes()),
              ByteSequence.from(
                  JsonUtils.toJson(
                      timeseriesLoadEntry.getValue()
                          + currentTimeseriesLoadMap.getOrDefault(
                              timeseriesLoadEntry.getKey(), 0L))))
          .get();
    }
  }

  @Override
  public Map<String, Long> loadTimeseriesHeat() throws MetaStorageException, Exception {
    Map<String, Long> timeseriesHeatMap = new HashMap<>();
    GetResponse response =
        this.client
            .getKVClient()
            .get(
                ByteSequence.from(STATISTICS_TIMESERIES_HEAT_PREFIX.getBytes()),
                GetOption.newBuilder()
                    .withPrefix(ByteSequence.from(STATISTICS_TIMESERIES_HEAT_PREFIX.getBytes()))
                    .build())
            .get();
    for (KeyValue kv : response.getKvs()) {
      byte[] data = JsonUtils.fromJson(kv.getValue().getBytes(), byte[].class);
      long heat = JsonUtils.fromJson(data, Long.class);
      timeseriesHeatMap.put(kv.getKey().toString(), heat);
    }
    return timeseriesHeatMap;
  }

  /** etcd 的键没有父子关系，删除前缀本身不会删除其下的键 */
  private void deleteByPrefix(String prefix) throws InterruptedException, ExecutionException {
    ByteSequence key = ByteSequence.from(prefix.getBytes(StandardCharsets.UTF_8));
    client.getKVClient().delete(key, DeleteOption.newBuilder().withPrefix(key).build()).get();
  }

  @Override
  public void removeTimeseriesHeat() throws MetaStorageException {
    try {
      deleteByPrefix(STATISTICS_TIMESERIES_HEAT_PREFIX);
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when removing timeseries heat: ", e);
    }
  }

  @Override
  public void lockTimeseriesHeatCounter() throws MetaStorageException {
    timeseriesHeatCounterLock.acquire();
  }

  @Override
  public void incrementTimeseriesHeatCounter() throws MetaStorageException {
    try {
      if (client
              .getKVClient()
              .get(ByteSequence.from(STATISTICS_TIMESERIES_HEAT_COUNTER_PREFIX.getBytes()))
              .get()
          == null) {
        client
            .getKVClient()
            .put(
                ByteSequence.from(STATISTICS_TIMESERIES_HEAT_COUNTER_PREFIX.getBytes()),
                ByteSequence.from(JsonUtils.toJson(1)))
            .get();
      } else {
        client
            .getKVClient()
            .put(
                ByteSequence.from(STATISTICS_TIMESERIES_HEAT_COUNTER_PREFIX.getBytes()),
                ByteSequence.from(JsonUtils.toJson(1 + getTimeseriesHeatCounter())))
            .get();
      }
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when updating timeseries heat counter: ", e);
    }
  }

  @Override
  public void resetTimeseriesHeatCounter() throws MetaStorageException {
    try {
      client
          .getKVClient()
          .put(
              ByteSequence.from(STATISTICS_TIMESERIES_HEAT_COUNTER_PREFIX.getBytes()),
              ByteSequence.from(JsonUtils.toJson(0)))
          .get();
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when resetting timeseries heat counter: ", e);
    }
  }

  @Override
  public void releaseTimeseriesHeatCounter() throws MetaStorageException {
    timeseriesHeatCounterLock.release();
  }

  @Override
  public int getTimeseriesHeatCounter() throws MetaStorageException {
    try {
      // etcd keys are byte strings, not a ZooKeeper parent/child listing.
      GetResponse response =
          client
              .getKVClient()
              .get(
                  ByteSequence.from(
                      STATISTICS_TIMESERIES_HEAT_COUNTER_PREFIX.getBytes(StandardCharsets.UTF_8)))
              .get();
      if (response.getKvs().isEmpty()) return 0;
      return JsonUtils.fromJson(response.getKvs().get(0).getValue().getBytes(), Integer.class);
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when get timeseries heat counter: ", e);
    }
  }

  @Override
  public void updateFragmentRequests(
      Map<FragmentMeta, Long> writeRequestsMap, Map<FragmentMeta, Long> readRequestsMap)
      throws Exception {
    for (Map.Entry<FragmentMeta, Long> writeRequestsEntry : writeRequestsMap.entrySet()) {
      if (writeRequestsEntry.getValue() > 0) {
        String requestsPath =
            STATISTICS_FRAGMENT_REQUESTS_PREFIX_WRITE
                + "/"
                + writeRequestsEntry.getKey().getColumnsInterval().toString()
                + "/"
                + writeRequestsEntry.getKey().getKeyInterval().toString();
        String pointsPath =
            STATISTICS_FRAGMENT_POINTS_PREFIX
                + "/"
                + writeRequestsEntry.getKey().getColumnsInterval().toString()
                + "/"
                + writeRequestsEntry.getKey().getKeyInterval().toString();
        GetResponse response =
            client.getKVClient().get(ByteSequence.from(requestsPath.getBytes())).get();
        if (response == null || response.getCount() <= 0) {
          client
              .getKVClient()
              .put(
                  ByteSequence.from(requestsPath.getBytes()),
                  ByteSequence.from(JsonUtils.toJson(writeRequestsEntry.getValue())))
              .get();
        } else {
          long requests =
              JsonUtils.fromJson(response.getKvs().get(0).getValue().getBytes(), Long.class);
          client
              .getKVClient()
              .put(
                  ByteSequence.from(requestsPath.getBytes()),
                  ByteSequence.from(JsonUtils.toJson(requests + writeRequestsEntry.getValue())))
              .get();
        }

        response = client.getKVClient().get(ByteSequence.from(pointsPath.getBytes())).get();
        if (response == null || response.getCount() <= 0) {
          client
              .getKVClient()
              .put(
                  ByteSequence.from(pointsPath.getBytes()),
                  ByteSequence.from(JsonUtils.toJson(writeRequestsEntry.getValue())))
              .get();
        } else {
          long points =
              JsonUtils.fromJson(response.getKvs().get(0).getValue().getBytes(), Long.class);
          client
              .getKVClient()
              .put(
                  ByteSequence.from(pointsPath.getBytes()),
                  ByteSequence.from(JsonUtils.toJson(points + writeRequestsEntry.getValue())))
              .get();
        }
      }
    }
    for (Map.Entry<FragmentMeta, Long> readRequestsEntry : readRequestsMap.entrySet()) {
      String path =
          STATISTICS_FRAGMENT_REQUESTS_PREFIX_READ
              + "/"
              + readRequestsEntry.getKey().getColumnsInterval().toString()
              + "/"
              + readRequestsEntry.getKey().getKeyInterval().toString();
      GetResponse response = client.getKVClient().get(ByteSequence.from(path.getBytes())).get();
      if (response == null || response.getCount() <= 0) {
        client
            .getKVClient()
            .put(
                ByteSequence.from(path.getBytes()),
                ByteSequence.from(JsonUtils.toJson(readRequestsEntry.getValue())))
            .get();
      } else {
        long requests =
            JsonUtils.fromJson(response.getKvs().get(0).getValue().getBytes(), Long.class);
        client
            .getKVClient()
            .put(
                ByteSequence.from(path.getBytes()),
                ByteSequence.from(JsonUtils.toJson(requests + readRequestsEntry.getValue())))
            .get();
      }
    }
  }

  @Override
  public void removeFragmentRequests() throws MetaStorageException {
    try {
      deleteByPrefix(STATISTICS_FRAGMENT_REQUESTS_PREFIX_WRITE);
      deleteByPrefix(STATISTICS_FRAGMENT_REQUESTS_PREFIX_READ);
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when removing fragment requests: ", e);
    }
  }

  @Override
  public void lockFragmentRequestsCounter() throws MetaStorageException {
    fragmentRequestsCounterLock.acquire();
  }

  @Override
  public void incrementFragmentRequestsCounter() throws MetaStorageException {
    try {
      client
          .getKVClient()
          .put(
              ByteSequence.from(STATISTICS_FRAGMENT_REQUESTS_COUNTER_PREFIX.getBytes()),
              ByteSequence.from(JsonUtils.toJson(1 + getFragmentRequestsCounter())))
          .get();
    } catch (Exception e) {
      throw new MetaStorageException(
          "encounter error when updating fragment requests counter: ", e);
    }
  }

  @Override
  public void resetFragmentRequestsCounter() throws MetaStorageException {
    try {
      client
          .getKVClient()
          .put(
              ByteSequence.from(STATISTICS_FRAGMENT_REQUESTS_COUNTER_PREFIX.getBytes()),
              ByteSequence.from(JsonUtils.toJson(0)))
          .get();
    } catch (Exception e) {
      throw new MetaStorageException(
          "encounter error when resetting fragment requests counter: ", e);
    }
  }

  @Override
  public void releaseFragmentRequestsCounter() throws MetaStorageException {
    fragmentRequestsCounterLock.release();
  }

  @Override
  public int getFragmentRequestsCounter() throws MetaStorageException {
    try {
      // etcd keys are byte strings, not a ZooKeeper parent/child listing.
      GetResponse response =
          client
              .getKVClient()
              .get(
                  ByteSequence.from(
                      STATISTICS_FRAGMENT_REQUESTS_COUNTER_PREFIX.getBytes(StandardCharsets.UTF_8)))
              .get();
      if (response.getKvs().isEmpty()) return 0;
      return JsonUtils.fromJson(response.getKvs().get(0).getValue().getBytes(), Integer.class);
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when get fragment requests counter: ", e);
    }
  }

  @Override
  public Map<FragmentMeta, Long> loadFragmentPoints(IMetaCache cache) throws Exception {
    Map<FragmentMeta, Long> writePointsMap = new HashMap<>();
    GetResponse response =
        client
            .getKVClient()
            .get(
                ByteSequence.from(STATISTICS_FRAGMENT_POINTS_PREFIX.getBytes()),
                GetOption.newBuilder()
                    .withPrefix(ByteSequence.from(STATISTICS_FRAGMENT_POINTS_PREFIX.getBytes()))
                    .build())
            .get();
    Map<String, List<KeyValue>> timeSeriesRangeListMap = new HashMap<>();
    for (KeyValue kv : response.getKvs()) {
      String[] tuples = kv.getKey().toString().split("/");
      String timeSeriesRangeStr = tuples[tuples.length - 2];
      List<KeyValue> keyValues =
          timeSeriesRangeListMap.computeIfAbsent(timeSeriesRangeStr, k -> new ArrayList<>());
      keyValues.add(kv);
    }
    for (Map.Entry<String, List<KeyValue>> entry : timeSeriesRangeListMap.entrySet()) {
      ColumnsInterval columnsInterval = fromString(entry.getKey());
      List<FragmentMeta> fragmentMetas =
          cache.getFragmentMapByExactColumnsInterval(columnsInterval);
      for (KeyValue kv : entry.getValue()) {
        String[] tuples = kv.getKey().toString().split("/");
        long startTime = Long.parseLong(tuples[tuples.length - 1]);
        for (FragmentMeta fragmentMeta : fragmentMetas) {
          if (fragmentMeta.getKeyInterval().getStartKey() == startTime) {
            long points = JsonUtils.fromJson(kv.getValue().getBytes(), Long.class);
            writePointsMap.put(fragmentMeta, points);
          }
        }
      }
    }
    return writePointsMap;
  }

  @Override
  public void deleteFragmentPoints(ColumnsInterval columnsInterval, KeyInterval keyInterval)
      throws Exception {
    try {
      client
          .getKVClient()
          .delete(
              ByteSequence.from(
                  (STATISTICS_FRAGMENT_POINTS_PREFIX
                          + "/"
                          + columnsInterval.toString()
                          + "/"
                          + keyInterval.toString())
                      .getBytes()))
          .get();
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when removing fragment points: ", e);
    }
  }

  @Override
  public void updateFragmentPoints(FragmentMeta fragmentMeta, long points) throws Exception {
    String path =
        STATISTICS_FRAGMENT_POINTS_PREFIX
            + "/"
            + fragmentMeta.getColumnsInterval().toString()
            + "/"
            + fragmentMeta.getKeyInterval().toString();
    client
        .getKVClient()
        .put(ByteSequence.from(path.getBytes()), ByteSequence.from(JsonUtils.toJson(points)))
        .get();
  }

  @Override
  public void updateFragmentHeat(
      Map<FragmentMeta, Long> writeHotspotMap, Map<FragmentMeta, Long> readHotspotMap)
      throws Exception {
    for (Map.Entry<FragmentMeta, Long> writeHotspotEntry : writeHotspotMap.entrySet()) {
      String path =
          STATISTICS_FRAGMENT_HEAT_PREFIX_WRITE
              + "/"
              + writeHotspotEntry.getKey().getColumnsInterval().toString()
              + "/"
              + writeHotspotEntry.getKey().getKeyInterval().toString();
      GetResponse response = client.getKVClient().get(ByteSequence.from(path.getBytes())).get();
      if (response == null || response.getCount() <= 0) {
        client
            .getKVClient()
            .put(
                ByteSequence.from(path.getBytes()),
                ByteSequence.from(JsonUtils.toJson(writeHotspotEntry.getValue())))
            .get();
      } else {
        long heat = JsonUtils.fromJson(response.getKvs().get(0).getValue().getBytes(), Long.class);
        client
            .getKVClient()
            .put(
                ByteSequence.from(path.getBytes()),
                ByteSequence.from(JsonUtils.toJson(heat + writeHotspotEntry.getValue())))
            .get();
      }
    }
    for (Map.Entry<FragmentMeta, Long> readHotspotEntry : readHotspotMap.entrySet()) {
      String path =
          STATISTICS_FRAGMENT_HEAT_PREFIX_READ
              + "/"
              + readHotspotEntry.getKey().getColumnsInterval().toString()
              + "/"
              + readHotspotEntry.getKey().getKeyInterval().toString();
      GetResponse response = client.getKVClient().get(ByteSequence.from(path.getBytes())).get();
      if (response == null || response.getCount() <= 0) {
        client
            .getKVClient()
            .put(
                ByteSequence.from(path.getBytes()),
                ByteSequence.from(JsonUtils.toJson(readHotspotEntry.getValue())))
            .get();
      } else {
        long heat = JsonUtils.fromJson(response.getKvs().get(0).getValue().getBytes(), Long.class);
        client
            .getKVClient()
            .put(
                ByteSequence.from(path.getBytes()),
                ByteSequence.from(JsonUtils.toJson(heat + readHotspotEntry.getValue())))
            .get();
      }
    }
  }

  @Override
  public Pair<Map<FragmentMeta, Long>, Map<FragmentMeta, Long>> loadFragmentHeat(IMetaCache cache)
      throws Exception {
    Map<FragmentMeta, Long> writeHotspotMap = new HashMap<>();
    Map<FragmentMeta, Long> readHotspotMap = new HashMap<>();
    GetResponse writeResponse =
        client
            .getKVClient()
            .get(
                ByteSequence.from(STATISTICS_FRAGMENT_HEAT_PREFIX_WRITE.getBytes()),
                GetOption.newBuilder()
                    .withPrefix(ByteSequence.from(STATISTICS_FRAGMENT_HEAT_PREFIX_WRITE.getBytes()))
                    .build())
            .get();
    GetResponse readResponse =
        client
            .getKVClient()
            .get(
                ByteSequence.from(STATISTICS_FRAGMENT_HEAT_PREFIX_READ.getBytes()),
                GetOption.newBuilder()
                    .withPrefix(ByteSequence.from(STATISTICS_FRAGMENT_HEAT_PREFIX_READ.getBytes()))
                    .build())
            .get();
    Map<String, List<KeyValue>> timeSeriesWriteRangeListMap = new HashMap<>();
    Map<String, List<KeyValue>> timeSeriesReadRangeListMap = new HashMap<>();
    if (writeResponse != null) {
      for (KeyValue kv : writeResponse.getKvs()) {
        String[] tuples = kv.getKey().toString().split("/");
        List<KeyValue> keyValues =
            timeSeriesWriteRangeListMap.computeIfAbsent(
                tuples[tuples.length - 2], k -> new ArrayList<>());
        keyValues.add(kv);
      }
    }
    if (readResponse != null) {
      for (KeyValue kv : readResponse.getKvs()) {
        String[] tuples = kv.getKey().toString().split("/");
        List<KeyValue> keyValues =
            timeSeriesReadRangeListMap.computeIfAbsent(
                tuples[tuples.length - 2], k -> new ArrayList<>());
        keyValues.add(kv);
      }
    }
    for (Map.Entry<String, List<KeyValue>> entry : timeSeriesWriteRangeListMap.entrySet()) {
      ColumnsInterval columnsInterval = fromString(entry.getKey());
      Map<ColumnsInterval, List<FragmentMeta>> fragmentMapOfTimeSeriesInterval =
          cache.getFragmentMapByColumnsInterval(columnsInterval);
      List<FragmentMeta> fragmentMetas = fragmentMapOfTimeSeriesInterval.get(columnsInterval);

      if (fragmentMetas != null) {
        for (KeyValue kv : entry.getValue()) {
          String[] tuples = kv.getKey().toString().split("/");
          long startTime = Long.parseLong(tuples[tuples.length - 1]);
          for (FragmentMeta fragmentMeta : fragmentMetas) {
            if (fragmentMeta.getKeyInterval().getStartKey() == startTime) {
              long heat = JsonUtils.fromJson(kv.getValue().getBytes(), Long.class);
              writeHotspotMap.put(fragmentMeta, heat);
            }
          }
        }
      }
    }
    for (Map.Entry<String, List<KeyValue>> entry : timeSeriesReadRangeListMap.entrySet()) {
      ColumnsInterval columnsInterval = fromString(entry.getKey());
      Map<ColumnsInterval, List<FragmentMeta>> fragmentMapOfTimeSeriesInterval =
          cache.getFragmentMapByColumnsInterval(columnsInterval);
      List<FragmentMeta> fragmentMetas = fragmentMapOfTimeSeriesInterval.get(columnsInterval);

      if (fragmentMetas != null) {
        for (KeyValue kv : entry.getValue()) {
          String[] tuples = kv.getKey().toString().split("/");
          long startTime = Long.parseLong(tuples[tuples.length - 1]);
          for (FragmentMeta fragmentMeta : fragmentMetas) {
            if (fragmentMeta.getKeyInterval().getStartKey() == startTime) {
              long heat = JsonUtils.fromJson(kv.getValue().getBytes(), Long.class);
              readHotspotMap.put(fragmentMeta, heat);
            }
          }
        }
      }
    }
    return new Pair<>(writeHotspotMap, readHotspotMap);
  }

  @Override
  public void removeFragmentHeat() throws MetaStorageException {
    try {
      deleteByPrefix(STATISTICS_FRAGMENT_HEAT_PREFIX_WRITE);
      deleteByPrefix(STATISTICS_FRAGMENT_HEAT_PREFIX_READ);
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when removing fragment heat: ", e);
    }
  }

  @Override
  public void lockFragmentHeatCounter() throws MetaStorageException {
    fragmentHeatCounterLock.acquire();
  }

  @Override
  public void incrementFragmentHeatCounter() throws MetaStorageException {
    try {
      client
          .getKVClient()
          .put(
              ByteSequence.from(STATISTICS_FRAGMENT_HEAT_COUNTER_PREFIX.getBytes()),
              ByteSequence.from(JsonUtils.toJson(getFragmentHeatCounter() + 1)))
          .get();
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when updating fragment heat counter: ", e);
    }
  }

  @Override
  public void resetFragmentHeatCounter() throws MetaStorageException {
    try {
      client
          .getKVClient()
          .put(
              ByteSequence.from(STATISTICS_FRAGMENT_HEAT_COUNTER_PREFIX.getBytes()),
              ByteSequence.from(JsonUtils.toJson(0)))
          .get();
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when resetting fragment heat counter: ", e);
    }
  }

  @Override
  public void releaseFragmentHeatCounter() throws MetaStorageException {
    fragmentHeatCounterLock.release();
  }

  @Override
  public int getFragmentHeatCounter() throws MetaStorageException {
    try {
      // etcd keys are byte strings, not a ZooKeeper parent/child listing.
      GetResponse response =
          client
              .getKVClient()
              .get(
                  ByteSequence.from(
                      STATISTICS_FRAGMENT_HEAT_COUNTER_PREFIX.getBytes(StandardCharsets.UTF_8)))
              .get();
      if (response.getKvs().isEmpty()) return 0;
      return JsonUtils.fromJson(response.getKvs().get(0).getValue().getBytes(), Integer.class);
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when get fragment heat counter: ", e);
    }
  }

  @Override
  public boolean proposeToReshard() throws MetaStorageException {
    ReshardStatus currStatus = getReshardStatus();
    if (currStatus == null || (currStatus.equals(NON_RESHARDING) || currStatus.equals(JUDGING))) {
      updateReshardStatus(EXECUTING);
      return true;
    }
    return false;
  }

  private ReshardStatus getReshardStatus() throws MetaStorageException {
    try {
      // etcd keys are byte strings, not a ZooKeeper parent/child listing.
      GetResponse response =
          client
              .getKVClient()
              .get(ByteSequence.from(RESHARD_STATUS_NODE_PREFIX.getBytes(StandardCharsets.UTF_8)))
              .get();
      if (response.getKvs().isEmpty()) return null;
      return JsonUtils.fromJson(
          response.getKvs().get(0).getValue().getBytes(), ReshardStatus.class);
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when get reshard status: ", e);
    }
  }

  @Override
  public void lockReshardStatus() throws MetaStorageException {
    reshardStatusLock.acquire();
  }

  @Override
  public void updateReshardStatus(ReshardStatus status) throws MetaStorageException {
    try {
      client
          .getKVClient()
          .put(
              ByteSequence.from(RESHARD_STATUS_NODE_PREFIX.getBytes()),
              ByteSequence.from(JsonUtils.toJson(status)))
          .get();
    } catch (Exception e) {
      throw new MetaStorageException("update reshard status mutex error: ", e);
    }
  }

  @Override
  public void releaseReshardStatus() throws MetaStorageException {
    reshardStatusLock.release();
  }

  @Override
  public void removeReshardStatus() throws MetaStorageException {
    try {
      client.getKVClient().delete(ByteSequence.from(RESHARD_STATUS_NODE_PREFIX.getBytes())).get();
    } catch (Exception e) {
      throw new MetaStorageException("remove reshard status mutex error: ", e);
    }
  }

  @Override
  public void registerReshardStatusHook(ReshardStatusChangeHook hook) {
    this.reshardStatusChangeHook = hook;
  }

  @Override
  public void lockReshardCounter() throws MetaStorageException {
    reshardCounterLock.acquire();
  }

  @Override
  public void incrementReshardCounter() throws MetaStorageException {
    try {
      client
          .getKVClient()
          .put(
              ByteSequence.from(RESHARD_COUNTER_NODE_PREFIX.getBytes()),
              ByteSequence.from(JsonUtils.toJson(getReshardCounter() + 1)))
          .get();
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when updating reshard counter: ", e);
    }
  }

  @Override
  public void resetReshardCounter() throws MetaStorageException {
    try {
      client
          .getKVClient()
          .put(
              ByteSequence.from(RESHARD_COUNTER_NODE_PREFIX.getBytes()),
              ByteSequence.from(JsonUtils.toJson(0)))
          .get();
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when resetting reshard counter: ", e);
    }
  }

  private int getReshardCounter() throws MetaStorageException {
    try {
      // etcd keys are byte strings, not a ZooKeeper parent/child listing.
      GetResponse response =
          client
              .getKVClient()
              .get(ByteSequence.from(RESHARD_COUNTER_NODE_PREFIX.getBytes(StandardCharsets.UTF_8)))
              .get();
      if (response.getKvs().isEmpty()) return 0;
      return JsonUtils.fromJson(response.getKvs().get(0).getValue().getBytes(), Integer.class);
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when get reshard counter: ", e);
    }
  }

  @Override
  public void releaseReshardCounter() throws MetaStorageException {
    reshardCounterLock.release();
  }

  @Override
  public void removeReshardCounter() throws MetaStorageException {
    try {
      client.getKVClient().delete(ByteSequence.from(RESHARD_COUNTER_NODE_PREFIX.getBytes())).get();
    } catch (Exception e) {
      throw new MetaStorageException("remove reshard counter mutex error: ", e);
    }
  }

  @Override
  public void registerReshardCounterChangeHook(ReshardCounterChangeHook hook) {
    this.reshardCounterChangeHook = hook;
  }

  @Override
  public void registerPyFunctionChangeHook(PyFunctionChangeHook hook) {
    pyFunctionChangeHook = hook;
  }

  @Override
  public List<PyFunctionMeta> loadPyFunction() throws MetaStorageException {
    try (StorageMutex ignored = new StorageMutex(PYFUNCTION_LOCK_NODE)) {
      Map<String, PyFunctionMeta> taskMetaMap = new HashMap<>();
      GetResponse response =
          this.client
              .getKVClient()
              .get(
                  ByteSequence.from(PYFUNCTION_NODE_PREFIX.getBytes()),
                  GetOption.newBuilder()
                      .withPrefix(ByteSequence.from(PYFUNCTION_NODE_PREFIX.getBytes()))
                      .build())
              .get();
      if (response.getCount() != 0L) {
        response
            .getKvs()
            .forEach(
                e -> {
                  PyFunctionMeta taskMeta =
                      JsonUtils.fromJson(e.getValue().getBytes(), PyFunctionMeta.class);
                  taskMetaMap.put(taskMeta.getName(), taskMeta);
                });
      }
      return new ArrayList<>(taskMetaMap.values());
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when load python functions: ", e);
      throw new MetaStorageException(e);
    }
  }

  @Override
  public void addPyFunction(PyFunctionMeta pyFunctionMeta) throws MetaStorageException {
    updatePyFunction(pyFunctionMeta);
  }

  @Override
  public void updatePyFunction(PyFunctionMeta pyFunctionMeta) throws MetaStorageException {
    try (StorageMutex ignored = new StorageMutex(PYFUNCTION_LOCK_NODE)) {
      this.client
          .getKVClient()
          .put(
              ByteSequence.from((PYFUNCTION_NODE_PREFIX + pyFunctionMeta.getName()).getBytes()),
              ByteSequence.from(JsonUtils.toJson(pyFunctionMeta)))
          .get();
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when add/update python functions: ", e);
      throw new MetaStorageException(e);
    }
    if (pyFunctionChangeHook != null) {
      pyFunctionChangeHook.onChange(pyFunctionMeta.getName(), pyFunctionMeta);
    }
  }

  @Override
  public void dropPyFunction(String name) throws MetaStorageException {
    try (StorageMutex ignored = new StorageMutex(PYFUNCTION_LOCK_NODE)) {
      this.client
          .getKVClient()
          .delete(ByteSequence.from((PYFUNCTION_NODE_PREFIX + name).getBytes()))
          .get();
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when remove python functions: ", e);
      throw new MetaStorageException(e);
    }
    if (pyFunctionChangeHook != null) {
      pyFunctionChangeHook.onChange(name, null);
    }
  }

  @Override
  public List<TransformJobMeta> loadTransformJobs() throws MetaStorageException {
    try (StorageMutex ignored = new StorageMutex(TRANSFORM_JOB_LOCK_NODE)) {
      Map<String, TransformJobMeta> jobMetaMap = new HashMap<>();
      GetResponse response =
          this.client
              .getKVClient()
              .get(
                  ByteSequence.from(TRANSFORM_JOB_NODE_PREFIX.getBytes()),
                  GetOption.newBuilder()
                      .withPrefix(ByteSequence.from(TRANSFORM_JOB_NODE_PREFIX.getBytes()))
                      .build())
              .get();
      if (response.getCount() != 0L) {
        response
            .getKvs()
            .forEach(
                e -> {
                  TransformJobMeta jobMeta =
                      JsonUtils.fromJson(e.getValue().getBytes(), TransformJobMeta.class);
                  jobMetaMap.put(jobMeta.getName(), jobMeta);
                });
      }
      return new ArrayList<>(jobMetaMap.values());
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when load transform jobs: ", e);
      throw new MetaStorageException(e);
    }
  }

  @Override
  public void registerTransformJobChangeHook(TransformJobChangeHook hook) {
    transformJobChangeHook = hook;
  }

  @Override
  public void storeTransformJob(TransformJobMeta jobMeta) throws MetaStorageException {
    updateTransformJob(jobMeta);
  }

  @Override
  public void updateTransformJob(TransformJobMeta descriptor) throws MetaStorageException {
    try (StorageMutex ignored = new StorageMutex(TRANSFORM_JOB_LOCK_NODE)) {
      this.client
          .getKVClient()
          .put(
              ByteSequence.from((TRANSFORM_JOB_NODE_PREFIX + descriptor.getName()).getBytes()),
              ByteSequence.from(JsonUtils.toJson(descriptor)))
          .get();
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when storing transform job: ", e);
      throw new MetaStorageException(e);
    }
    if (transformJobChangeHook != null) {
      transformJobChangeHook.onChange(descriptor.getName(), descriptor);
    }
  }

  @Override
  public void dropTransformJob(String name) throws MetaStorageException {
    try (StorageMutex ignored = new StorageMutex(TRANSFORM_JOB_LOCK_NODE)) {
      this.client
          .getKVClient()
          .delete(ByteSequence.from((TRANSFORM_JOB_NODE_PREFIX + name).getBytes()))
          .get();
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when remove transform job: ", e);
      throw new MetaStorageException(e);
    }
    if (transformJobChangeHook != null) {
      transformJobChangeHook.onChange(name, null);
    }
  }

  @Override
  public void lockMaxActiveEndKeyStatistics() throws MetaStorageException {
    maxActiveEndKeyStatisticsLock.acquire();
  }

  @Override
  public void addOrUpdateMaxActiveEndKeyStatistics(long endKey) throws MetaStorageException {
    try {
      client
          .getKVClient()
          .put(
              ByteSequence.from(MAX_ACTIVE_END_TIME_STATISTICS_NODE.getBytes()),
              ByteSequence.from(JsonUtils.toJson(endKey)))
          .get();
    } catch (Exception e) {
      throw new MetaStorageException(
          "encounter error when adding or updating max active end time statistics: ", e);
    }
  }

  @Override
  public long getMaxActiveEndKeyStatistics() throws MetaStorageException {
    return getMaxActiveEndKeyStatisticsOrDefault(0L);
  }

  @Override
  public long getMaxActiveEndKeyStatisticsOrDefault(long absent) throws MetaStorageException {
    try {
      // etcd keys are byte strings, not a ZooKeeper parent/child listing.
      GetResponse response =
          client
              .getKVClient()
              .get(
                  ByteSequence.from(
                      MAX_ACTIVE_END_TIME_STATISTICS_NODE.getBytes(StandardCharsets.UTF_8)))
              .get();
      if (response.getKvs().isEmpty()) return absent;
      return JsonUtils.fromJson(response.getKvs().get(0).getValue().getBytes(), Long.class);
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when get max active end time: ", e);
    }
  }

  @Override
  public void releaseMaxActiveEndKeyStatistics() throws MetaStorageException {
    maxActiveEndKeyStatisticsLock.release();
  }

  @Override
  public void registerMaxActiveEndKeyStatisticsChangeHook(MaxActiveEndKeyStatisticsChangeHook hook)
      throws MetaStorageException {
    this.maxActiveEndKeyStatisticsChangeHook = hook;
  }

  public void close() throws MetaStorageException {
    for (EtcdPrefixWatch watch :
        Arrays.asList(
            iginxWatcher,
            storageWatcher,
            storageUnitWatcher,
            fragmentWatcher,
            userWatcher,
            pyFunctionWatcher,
            reshardStatusWatcher,
            reshardCounterWatcher,
            maxActiveEndTimeStatisticsWatcher)) {
      if (watch != null) {
        watch.close();
      }
    }
    this.iginxWatcher = null;
    this.storageWatcher = null;
    this.storageUnitWatcher = null;
    this.fragmentWatcher = null;
    this.userWatcher = null;
    this.pyFunctionWatcher = null;
    this.reshardStatusWatcher = null;
    this.reshardCounterWatcher = null;
    this.maxActiveEndTimeStatisticsWatcher = null;
    watchScheduler.shutdownNow();

    registrationScheduler.shutdownNow();
    registrations.values().forEach(EtcdNodeRegistration::close);
    registrations.clear();

    this.client.close();
    this.client = null;
  }

  @Override
  public int setReplicaNum(int replicaNum) throws MetaStorageException {
    int ret = replicaNum;
    try (StorageMutex ignored = new StorageMutex(REPLICA_NUM_LOCK_NODE)) {
      GetResponse response =
          this.client.getKVClient().get(ByteSequence.from(REPLICA_NUM_NODE.getBytes())).get();
      if (response.getKvs().isEmpty()) {
        // 系统第一次启动，还没写入过replicaNum，将replicaNum持久化到etcd
        this.client
            .getKVClient()
            .put(
                ByteSequence.from(REPLICA_NUM_NODE.getBytes()),
                ByteSequence.from(String.valueOf(replicaNum).getBytes(StandardCharsets.UTF_8)))
            .get();
      } else if (response.getCount() == 1) {
        // 从etcd中读取之前设置好的replicaNum
        byte[] data = response.getKvs().get(0).getValue().getBytes();
        ret = JsonUtils.fromJson(data, Integer.class);
      } else {
        throw new MetaStorageException("The kv count for REPLICA_NUM_NODE should be 1.");
      }
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when load replica number: ", e);
      throw new MetaStorageException(e);
    }
    return ret;
  }
}
