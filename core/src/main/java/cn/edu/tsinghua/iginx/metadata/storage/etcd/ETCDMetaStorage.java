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
import io.etcd.jetcd.lease.LeaseKeepAliveResponse;
import io.etcd.jetcd.options.GetOption;
import io.etcd.jetcd.options.PutOption;
import io.etcd.jetcd.watch.WatchEvent;
import io.grpc.stub.StreamObserver;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.locks.Lock;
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

  private static final long MAX_LOCK_TIME = 30; // 最长锁住 30 秒

  private static final long HEART_BEAT_INTERVAL = 5; // 和 etcd 之间的心跳包的时间间隔

  private static ETCDMetaStorage INSTANCE = null;

  private final Lock iginxLeaseLock = new ReentrantLock();
  private final Lock iginxConnectionLock = new ReentrantLock();
  private final Lock storageUnitLeaseLock = new ReentrantLock();
  private final Lock fragmentLeaseLock = new ReentrantLock();
  private final Lock userLeaseLock = new ReentrantLock();
  private final Lock pyFunctionLeaseLock = new ReentrantLock();
  private final Lock transformJobLeaseLock = new ReentrantLock();
  private final Lock fragmentRequestsCounterLeaseLock = new ReentrantLock();
  private final Lock fragmentHeatCounterLeaseLock = new ReentrantLock();
  private final Lock timeseriesHeatCounterLeaseLock = new ReentrantLock();
  private final Lock reshardStatusLeaseLock = new ReentrantLock();
  private final Lock reshardCounterLeaseLock = new ReentrantLock();
  private final Lock maxActiveEndTimeStatisticsLeaseLock = new ReentrantLock();
  private final Lock replicaNumLeaseLock = new ReentrantLock();

  private Client client;

  /** Re-creates failed watches (see {@link EtcdPrefixWatch}). */
  private final ScheduledExecutorService watchScheduler =
      Executors.newSingleThreadScheduledExecutor(
          r -> {
            Thread thread = new Thread(r, "etcd-meta-watch");
            thread.setDaemon(true);
            return thread;
          });

  private EtcdPrefixWatch iginxWatcher;
  private IginxChangeHook iginxChangeHook = null;
  private long iginxLease = -1L;
  private long iginxConnectionLease = -1L;
  private EtcdPrefixWatch storageWatcher;
  private StorageChangeHook storageChangeHook = null;
  private EtcdPrefixWatch storageUnitWatcher;
  private StorageUnitChangeHook storageUnitChangeHook = null;
  private long storageUnitLease = -1L;
  private EtcdPrefixWatch fragmentWatcher;
  private FragmentChangeHook fragmentChangeHook = null;
  private long fragmentLease = -1L;
  private EtcdPrefixWatch userWatcher;
  private UserChangeHook userChangeHook = null;
  private long userLease = -1L;
  private EtcdPrefixWatch pyFunctionWatcher;
  private PyFunctionChangeHook pyFunctionChangeHook = null;
  private TransformJobChangeHook transformJobChangeHook = null;
  private long pyFunctionLease = -1L;

  private long transformJobLease = -1L;

  private long fragmentRequestsCounterLease = -1L;

  private long fragmentHeatCounterLease = -1L;

  private long timeseriesHeatCounterLease = -1L;

  private EtcdPrefixWatch reshardStatusWatcher;
  private ReshardStatusChangeHook reshardStatusChangeHook = null;
  private long reshardStatusLease = -1L;
  private EtcdPrefixWatch reshardCounterWatcher;
  private ReshardCounterChangeHook reshardCounterChangeHook = null;
  private long reshardCounterLease = -1L;
  private EtcdPrefixWatch maxActiveEndTimeStatisticsWatcher;
  private MaxActiveEndKeyStatisticsChangeHook maxActiveEndKeyStatisticsChangeHook = null;
  private long maxActiveEndTimeStatisticsLease = -1L;

  private long replicaNumLease = -1L;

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

  private void lockIginx() throws MetaStorageException {
    try {
      iginxLeaseLock.lock();
      iginxLease = client.getLeaseClient().grant(MAX_LOCK_TIME).get().getID();
      client.getLockClient().lock(ByteSequence.from(IGINX_LOCK_NODE.getBytes()), iginxLease);
    } catch (Exception e) {
      iginxLeaseLock.unlock();
      throw new MetaStorageException("acquire iginx mutex error: ", e);
    }
  }

  private void releaseIginx() throws MetaStorageException {
    try {
      client.getLockClient().unlock(ByteSequence.from(IGINX_LOCK_NODE.getBytes())).get();
      client.getLeaseClient().revoke(iginxLease).get();
      iginxLease = -1L;
    } catch (Exception e) {
      throw new MetaStorageException("release iginx error: ", e);
    } finally {
      iginxLeaseLock.unlock();
    }
  }

  @Override
  public Map<Long, IginxMeta> loadIginx() throws MetaStorageException {
    try {
      lockIginx();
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
    } finally {
      if (iginxLease != -1) {
        releaseIginx();
      }
    }
  }

  @Override
  public IginxMeta registerIginx(IginxMeta iginx) throws MetaStorageException {
    try {
      lockIginx();
      // 申请一个 id
      long id = nextId(IGINX_ID);
      Lease lease = this.client.getLeaseClient();
      long iginxLeaseId = lease.grant(HEART_BEAT_INTERVAL).get().getID();
      lease.keepAlive(
          iginxLeaseId,
          new StreamObserver<LeaseKeepAliveResponse>() {
            @Override
            public void onNext(LeaseKeepAliveResponse leaseKeepAliveResponse) {
              LOGGER.debug("send heart beat to etcd succeed.");
            }

            @Override
            public void onError(Throwable throwable) {
              LOGGER.error("got error when send heart beat to etcd: ", throwable);
            }

            @Override
            public void onCompleted() {}
          });
      iginx = new IginxMeta(id, iginx.getIp(), iginx.getPort(), iginx.getExtraParams());
      this.client
          .getKVClient()
          .put(
              ByteSequence.from(
                  generateID(IGINX_INFO_NODE_PREFIX, IGINX_NODE_LENGTH, id).getBytes()),
              ByteSequence.from(JsonUtils.toJson(iginx)))
          .get();
      return iginx;
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when register iginx meta: ", e);
      throw new MetaStorageException(e);
    } finally {
      if (iginxLease != -1) {
        releaseIginx();
      }
    }
  }

  @Override
  public void registerIginxChangeHook(IginxChangeHook hook) {
    this.iginxChangeHook = hook;
  }

  // Each acquisition owns a separate lease. Wait for etcd to grant the lock before
  // reading the current IDs, and release exactly that lease on every exit path.
  private final class StorageMutex implements AutoCloseable {
    private final long lease;

    StorageMutex(String name) throws MetaStorageException {
      try {
        lease = client.getLeaseClient().grant(MAX_LOCK_TIME).get().getID();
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
      try {
        client.getLeaseClient().revoke(lease).get();
      } catch (Exception failure) {
        if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
        throw new MetaStorageException("Cannot revoke storage lock lease", failure);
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

  private void mergeStorageConnections(long iginxId, LongStream added)
      throws ExecutionException, InterruptedException {
    // A prefix range starting at our key also includes other nodes' connections.
    ByteSequence key =
        ByteSequence.from(
            generateID(STORAGE_CONNECTION_NODE_PREFIX, IGINX_NODE_LENGTH, iginxId).getBytes());
    KV kv = client.getKVClient();
    GetResponse response = kv.get(key).get();
    long[] existing =
        response.getKvs().isEmpty()
            ? new long[0]
            : JsonUtils.fromJson(response.getKvs().get(0).getValue().getBytes(), long[].class);
    long[] ids = mergeConnectionIds(existing, added);
    if (!Arrays.equals(existing, ids)) {
      kv.put(key, ByteSequence.from(JsonUtils.toJson(ids))).get();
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

      String local = generateID(STORAGE_CONNECTION_NODE_PREFIX, IGINX_NODE_LENGTH, iginxId);
      ByteSequence prefix =
          ByteSequence.from(STORAGE_CONNECTION_NODE_PREFIX.getBytes(StandardCharsets.UTF_8));
      KV kv = client.getKVClient();
      boolean removed = false, connected = false;
      for (KeyValue record :
          kv.get(prefix, GetOption.newBuilder().withPrefix(prefix).build()).get().getKvs()) {
        long[] ids = JsonUtils.fromJson(record.getValue().getBytes(), long[].class);
        if (!StorageConnectionIds.contains(ids, storageEngineId)) continue;
        if (!forAllIginx && !local.equals(record.getKey().toString(StandardCharsets.UTF_8))) {
          connected = true;
          continue;
        }
        long[] remaining = StorageConnectionIds.without(ids, storageEngineId);
        if (remaining.length == 0) kv.delete(record.getKey()).get();
        else
          kv.put(
                  record.getKey(),
                  ByteSequence.from(JsonUtils.toJson(remaining)),
                  PutOption.newBuilder().withLeaseId(record.getLease()).build())
              .get();
        removed = true;
      }
      if (!forAllIginx && removed && !connected)
        kv.delete(ByteSequence.from(nodeName.getBytes(StandardCharsets.UTF_8))).get();
    } catch (Exception e) {
      LOGGER.error("got error when removing dummy storage engine: ", e);
      throw new MetaStorageException(e);
    }
  }

  // The record of a repair is /repair/unit/<unit>, an acknowledgement /repair/unit/<unit>.<iginx>.
  // Not under /unit: the storage units are loaded and watched by that prefix, and a key that
  // only begins like it would be taken for one of them.
  // Both are bound to a lease that the iginx running the repair keeps alive, so they go when it
  // does, as the ephemeral nodes of ZooKeeper do. The member list is no help here: with etcd an
  // iginx never leaves it.
  private static final String STORAGE_UNIT_REPAIR_NODE_PREFIX = "/repair/unit/";

  private static final String STORAGE_UNIT_REPAIR_LOCK_NODE = "/lock/unit-repair";

  private static final long STORAGE_UNIT_REPAIR_LEASE_SECONDS = 20;

  private long repairLease = -1L;

  private io.etcd.jetcd.support.CloseableClient repairLeaseKeeper;

  /** The lease of the repairs this node runs; a new one if the last one ran out. */
  private synchronized long repairLease() throws ExecutionException, InterruptedException {
    Lease leases = client.getLeaseClient();
    if (repairLease != -1L
        && leases.timeToLive(repairLease, io.etcd.jetcd.options.LeaseOption.DEFAULT).get().getTTl()
            > 0) {
      return repairLease;
    }
    if (repairLeaseKeeper != null) {
      repairLeaseKeeper.close();
    }
    repairLease = leases.grant(STORAGE_UNIT_REPAIR_LEASE_SECONDS).get().getID();
    repairLeaseKeeper =
        leases.keepAlive(
            repairLease,
            new StreamObserver<LeaseKeepAliveResponse>() {
              @Override
              public void onNext(LeaseKeepAliveResponse response) {}

              @Override
              public void onError(Throwable throwable) {
                LOGGER.warn("cannot keep the lease of the replica repairs alive: ", throwable);
              }

              @Override
              public void onCompleted() {}
            });
    return repairLease;
  }

  @Override
  public boolean beginStorageUnitRepair(String storageUnitId, long iginxId)
      throws MetaStorageException {
    try (StorageMutex units = new StorageMutex(STORAGE_UNIT_REPAIR_LOCK_NODE)) {
      ByteSequence key =
          ByteSequence.from((STORAGE_UNIT_REPAIR_NODE_PREFIX + storageUnitId).getBytes());
      if (!client.getKVClient().get(key).get().getKvs().isEmpty()) {
        return false;
      }
      client
          .getKVClient()
          .put(
              key,
              ByteSequence.from(JsonUtils.toJson(iginxId)),
              PutOption.newBuilder().withLeaseId(repairLease()).build())
          .get();
      return true;
    } catch (ExecutionException | InterruptedException e) {
      throw new MetaStorageException(e);
    }
  }

  @Override
  public void ackStorageUnitRepair(String storageUnitId, long iginxId) throws MetaStorageException {
    try {
      String record = STORAGE_UNIT_REPAIR_NODE_PREFIX + storageUnitId;
      List<KeyValue> kvs =
          client.getKVClient().get(ByteSequence.from(record.getBytes())).get().getKvs();
      if (kvs.isEmpty()) {
        return; // the repair is over
      }
      // It names the record it answers and goes with it: the next repair of the unit gets no
      // acknowledgement that was given to this one.
      client
          .getKVClient()
          .put(
              ByteSequence.from((record + "." + iginxId).getBytes()),
              ByteSequence.from(Long.toString(kvs.get(0).getCreateRevision()).getBytes()),
              PutOption.newBuilder().withLeaseId(kvs.get(0).getLease()).build())
          .get();
    } catch (ExecutionException | InterruptedException e) {
      throw new MetaStorageException(e);
    }
  }

  @Override
  public Pair<Long, Set<Long>> getStorageUnitRepair(String storageUnitId)
      throws MetaStorageException {
    try {
      String record = STORAGE_UNIT_REPAIR_NODE_PREFIX + storageUnitId;
      ByteSequence prefix = ByteSequence.from(record.getBytes());
      Long initiator = null;
      String attempt = null;
      Map<Long, String> answers = new HashMap<>();
      for (KeyValue kv :
          client
              .getKVClient()
              .get(prefix, GetOption.newBuilder().withPrefix(prefix).build())
              .get()
              .getKvs()) {
        String key = kv.getKey().toString(StandardCharsets.UTF_8);
        if (key.equals(record)) {
          initiator = JsonUtils.fromJson(kv.getValue().getBytes(), Long.class);
          attempt = Long.toString(kv.getCreateRevision());
        } else if (key.startsWith(record + ".")) {
          answers.put(
              Long.parseLong(key.substring(record.length() + 1)),
              kv.getValue().toString(StandardCharsets.UTF_8));
        }
      }
      if (initiator == null) {
        return null;
      }
      Set<Long> acknowledged = new HashSet<>();
      for (Map.Entry<Long, String> answer : answers.entrySet()) {
        if (answer.getValue().equals(attempt)) {
          acknowledged.add(answer.getKey());
        }
      }
      return new Pair<>(initiator, acknowledged);
    } catch (ExecutionException | InterruptedException e) {
      throw new MetaStorageException(e);
    }
  }

  @Override
  public Set<String> listStorageUnitRepairs() throws MetaStorageException {
    try {
      ByteSequence prefix = ByteSequence.from(STORAGE_UNIT_REPAIR_NODE_PREFIX.getBytes());
      Set<String> units = new HashSet<>();
      for (KeyValue kv :
          client
              .getKVClient()
              .get(prefix, GetOption.newBuilder().withPrefix(prefix).build())
              .get()
              .getKvs()) {
        String name =
            kv.getKey()
                .toString(StandardCharsets.UTF_8)
                .substring(STORAGE_UNIT_REPAIR_NODE_PREFIX.length());
        if (name.indexOf('.') < 0) {
          units.add(name);
        }
      }
      return units;
    } catch (ExecutionException | InterruptedException e) {
      throw new MetaStorageException(e);
    }
  }

  @Override
  public void endStorageUnitRepair(String storageUnitId) throws MetaStorageException {
    try {
      String record = STORAGE_UNIT_REPAIR_NODE_PREFIX + storageUnitId;
      client.getKVClient().delete(ByteSequence.from(record.getBytes())).get();
      ByteSequence acks = ByteSequence.from((record + ".").getBytes());
      client
          .getKVClient()
          .delete(acks, io.etcd.jetcd.options.DeleteOption.newBuilder().withPrefix(acks).build())
          .get();
    } catch (ExecutionException | InterruptedException e) {
      throw new MetaStorageException(e);
    }
  }

  @Override
  public void removeStorageConnection(long iginxId, long storageEngineId)
      throws MetaStorageException {
    try (StorageMutex connections = new StorageMutex(STORAGE_CONNECTION_LOCK_NODE)) {
      ByteSequence key =
          ByteSequence.from(
              generateID(STORAGE_CONNECTION_NODE_PREFIX, IGINX_NODE_LENGTH, iginxId).getBytes());
      KV kv = client.getKVClient();
      GetResponse response = kv.get(key).get();
      if (response.getKvs().isEmpty()) {
        return;
      }
      KeyValue record = response.getKvs().get(0);
      long[] ids = JsonUtils.fromJson(record.getValue().getBytes(), long[].class);
      if (!StorageConnectionIds.contains(ids, storageEngineId)) {
        return;
      }
      long[] remaining = StorageConnectionIds.without(ids, storageEngineId);
      if (remaining.length == 0) kv.delete(key).get();
      else
        kv.put(
                key,
                ByteSequence.from(JsonUtils.toJson(remaining)),
                PutOption.newBuilder().withLeaseId(record.getLease()).build())
            .get();
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when remove storage connection: ", e);
      throw new MetaStorageException(e);
    }
  }

  @Override
  public void registerStorageChangeHook(StorageChangeHook hook) {
    this.storageChangeHook = hook;
  }

  private void lockIginxConnection() throws MetaStorageException {
    try {
      iginxConnectionLock.lock();
      iginxConnectionLease = client.getLeaseClient().grant(MAX_LOCK_TIME).get().getID();
      client
          .getLockClient()
          .lock(ByteSequence.from(IGINX_CONNECTION_LOCK_NODE.getBytes()), iginxConnectionLease);
    } catch (Exception e) {
      iginxConnectionLock.unlock();
      throw new MetaStorageException("acquire iginx connection mutex error: ", e);
    }
  }

  private void releaseIginxConnection() throws MetaStorageException {
    try {
      client.getLockClient().unlock(ByteSequence.from(IGINX_CONNECTION_LOCK_NODE.getBytes())).get();
      client.getLeaseClient().revoke(iginxConnectionLease).get();
      iginxConnectionLease = -1L;
    } catch (Exception e) {
      throw new MetaStorageException("release iginx connection error: ", e);
    } finally {
      iginxConnectionLock.unlock();
    }
  }

  @Override
  public void updateAchievableIginx(IginxMeta iginx, Set<Long> reachable)
      throws MetaStorageException {
    try {
      lockIginxConnection();
      long[] ids = reachable.stream().mapToLong(Long::longValue).sorted().toArray();
      this.client
          .getKVClient()
          .put(
              ByteSequence.from(
                  generateID(IGINX_CONNECTION_NODE_PREFIX, IGINX_NODE_LENGTH, iginx.getId())
                      .getBytes()),
              ByteSequence.from(JsonUtils.toJson(ids)))
          .get();
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when update achievable iginx: ", e);
      throw new MetaStorageException(e);
    } finally {
      if (iginxConnectionLease != -1) {
        releaseIginxConnection();
      }
    }
  }

  @Override
  public void refreshAchievableIginx(IginxMeta iginx) throws MetaStorageException {
    try {
      lockIginx();
      lockIginxConnection();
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
      this.client
          .getKVClient()
          .put(
              ByteSequence.from(
                  generateID(IGINX_CONNECTION_NODE_PREFIX, IGINX_NODE_LENGTH, iginx.getId())
                      .getBytes()),
              ByteSequence.from(JsonUtils.toJson(ids)))
          .get();
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when connect to other iginx: ", e);
      throw new MetaStorageException(e);
    } finally {
      if (iginxLease != -1) {
        releaseIginx();
      }
      if (iginxConnectionLease != -1) {
        releaseIginxConnection();
      }
    }
  }

  @Override
  public Map<Long, Set<Long>> refreshClusterIginxConnectivity() throws MetaStorageException {
    try {
      lockIginxConnection();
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
    } finally {
      if (iginxConnectionLease != -1) {
        releaseIginxConnection();
      }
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
    try {
      storageUnitLeaseLock.lock();
      storageUnitLease = client.getLeaseClient().grant(MAX_LOCK_TIME).get().getID();
      client
          .getLockClient()
          .lock(ByteSequence.from(STORAGE_UNIT_LOCK_NODE.getBytes()), storageUnitLease)
          .get()
          .getKey();
    } catch (Exception e) {
      storageUnitLeaseLock.unlock();
      throw new MetaStorageException("acquire storage unit mutex error: ", e);
    }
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
  public boolean changeStorageUnitState(
      String storageUnitId, Set<StorageUnitState> from, StorageUnitState to)
      throws MetaStorageException {
    ByteSequence key = ByteSequence.from((STORAGE_UNIT_NODE_PREFIX + storageUnitId).getBytes());
    try {
      GetResponse response = client.getKVClient().get(key).get();
      if (response.getKvs().isEmpty()) {
        return false;
      }
      StorageUnitMeta stored =
          JsonUtils.fromJson(response.getKvs().get(0).getValue().getBytes(), StorageUnitMeta.class);
      if (stored == null || !from.contains(stored.state())) {
        return false;
      }
      stored.setState(to);
      client.getKVClient().put(key, ByteSequence.from(JsonUtils.toJson(stored))).get();
      return true;
    } catch (InterruptedException | ExecutionException e) {
      throw new MetaStorageException("change state of storage unit error: ", e);
    }
  }

  @Override
  public void releaseStorageUnit() throws MetaStorageException {
    try {
      client.getLockClient().unlock(ByteSequence.from(STORAGE_UNIT_LOCK_NODE.getBytes())).get();
      client.getLeaseClient().revoke(storageUnitLease).get();
      storageUnitLease = -1L;
    } catch (Exception e) {
      throw new MetaStorageException("release storage mutex error: ", e);
    } finally {
      storageUnitLeaseLock.unlock();
    }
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
    try {
      fragmentLeaseLock.lock();
      fragmentLease = client.getLeaseClient().grant(MAX_LOCK_TIME).get().getID();
      client
          .getLockClient()
          .lock(ByteSequence.from(FRAGMENT_LOCK_NODE.getBytes()), fragmentLease)
          .get();
    } catch (Exception e) {
      fragmentLeaseLock.unlock();
      throw new MetaStorageException("acquire fragment mutex error: ", e);
    }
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
    try {
      client.getLockClient().unlock(ByteSequence.from(FRAGMENT_LOCK_NODE.getBytes())).get();
      client.getLeaseClient().revoke(fragmentLease).get();
      fragmentLease = -1L;
    } catch (Exception e) {
      throw new MetaStorageException("release fragment mutex error: ", e);
    } finally {
      fragmentLeaseLock.unlock();
    }
  }

  @Override
  public void registerFragmentChangeHook(FragmentChangeHook hook) {
    this.fragmentChangeHook = hook;
  }

  private void lockUser() throws MetaStorageException {
    try {
      userLeaseLock.lock();
      userLease = client.getLeaseClient().grant(MAX_LOCK_TIME).get().getID();
      client.getLockClient().lock(ByteSequence.from(USER_LOCK_NODE.getBytes()), userLease);
    } catch (Exception e) {
      userLeaseLock.unlock();
      throw new MetaStorageException("acquire user mutex error: ", e);
    }
  }

  private void releaseUser() throws MetaStorageException {
    try {
      client.getLockClient().unlock(ByteSequence.from(USER_LOCK_NODE.getBytes())).get();
      client.getLeaseClient().revoke(userLease).get();
      userLease = -1L;
    } catch (Exception e) {
      throw new MetaStorageException("release user mutex error: ", e);
    } finally {
      userLeaseLock.unlock();
    }
  }

  @Override
  public List<UserMeta> loadUser(UserMeta userMeta) throws MetaStorageException {
    Map<String, UserMeta> users = new HashMap<>();
    try {
      lockUser();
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
    } finally {
      if (userLease != -1) {
        releaseUser();
      }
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
    try {
      lockUser();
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
    } finally {
      if (userLease != -1) {
        releaseUser();
      }
    }
    if (userChangeHook != null) {
      userChangeHook.onChange(userMeta.getUsername(), userMeta, userMeta.getRevision());
    }
  }

  @Override
  public long removeUser(String username) throws MetaStorageException {
    long revision;
    try {
      lockUser();
      io.etcd.jetcd.kv.DeleteResponse response =
          this.client
              .getKVClient()
              .delete(ByteSequence.from((USER_NODE_PREFIX + username).getBytes()))
              .get();
      revision = response.getHeader().getRevision();
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when remove user: ", e);
      throw new MetaStorageException(e);
    } finally {
      if (userLease != -1) {
        releaseUser();
      }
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

  @Override
  public void removeTimeseriesHeat() throws MetaStorageException {
    try {
      client.getKVClient().delete(ByteSequence.from(STATISTICS_TIMESERIES_HEAT_PREFIX.getBytes()));
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when removing timeseries heat: ", e);
    }
  }

  @Override
  public void lockTimeseriesHeatCounter() throws MetaStorageException {
    try {
      timeseriesHeatCounterLeaseLock.lock();
      timeseriesHeatCounterLease = client.getLeaseClient().grant(MAX_LOCK_TIME).get().getID();
      client
          .getLockClient()
          .lock(
              ByteSequence.from(TIMESERIES_HEAT_COUNTER_LOCK_NODE.getBytes()),
              timeseriesHeatCounterLease);
    } catch (Exception e) {
      timeseriesHeatCounterLeaseLock.unlock();
      throw new MetaStorageException("acquire fragment mutex error: ", e);
    }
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
    try {
      client
          .getLockClient()
          .unlock(ByteSequence.from(TIMESERIES_HEAT_COUNTER_LOCK_NODE.getBytes()))
          .get();
      client.getLeaseClient().revoke(timeseriesHeatCounterLease).get();
      timeseriesHeatCounterLease = -1L;
    } catch (Exception e) {
      throw new MetaStorageException("release fragment mutex error: ", e);
    } finally {
      timeseriesHeatCounterLeaseLock.unlock();
    }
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
                  ByteSequence.from(JsonUtils.toJson(writeRequestsEntry.getValue())));
        } else {
          long requests =
              JsonUtils.fromJson(response.getKvs().get(0).getValue().getBytes(), Long.class);
          client
              .getKVClient()
              .put(
                  ByteSequence.from(requestsPath.getBytes()),
                  ByteSequence.from(JsonUtils.toJson(requests + writeRequestsEntry.getValue())));
        }

        response = client.getKVClient().get(ByteSequence.from(pointsPath.getBytes())).get();
        if (response == null || response.getCount() <= 0) {
          client
              .getKVClient()
              .put(
                  ByteSequence.from(pointsPath.getBytes()),
                  ByteSequence.from(JsonUtils.toJson(writeRequestsEntry.getValue())));
        } else {
          long points =
              JsonUtils.fromJson(response.getKvs().get(0).getValue().getBytes(), Long.class);
          client
              .getKVClient()
              .put(
                  ByteSequence.from(pointsPath.getBytes()),
                  ByteSequence.from(JsonUtils.toJson(points + writeRequestsEntry.getValue())));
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
                ByteSequence.from(JsonUtils.toJson(readRequestsEntry.getValue())));
      } else {
        long requests =
            JsonUtils.fromJson(response.getKvs().get(0).getValue().getBytes(), Long.class);
        client
            .getKVClient()
            .put(
                ByteSequence.from(path.getBytes()),
                ByteSequence.from(JsonUtils.toJson(requests + readRequestsEntry.getValue())));
      }
    }
  }

  @Override
  public void removeFragmentRequests() throws MetaStorageException {
    try {
      client
          .getKVClient()
          .delete(ByteSequence.from(STATISTICS_FRAGMENT_REQUESTS_PREFIX_WRITE.getBytes()))
          .get();
      client
          .getKVClient()
          .delete(ByteSequence.from(STATISTICS_FRAGMENT_REQUESTS_PREFIX_READ.getBytes()))
          .get();
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when removing fragment requests: ", e);
    }
  }

  @Override
  public void lockFragmentRequestsCounter() throws MetaStorageException {
    try {
      fragmentRequestsCounterLeaseLock.lock();
      fragmentRequestsCounterLease = client.getLeaseClient().grant(MAX_LOCK_TIME).get().getID();
      client
          .getLockClient()
          .lock(
              ByteSequence.from(TIMESERIES_HEAT_COUNTER_LOCK_NODE.getBytes()),
              fragmentRequestsCounterLease);
    } catch (Exception e) {
      fragmentRequestsCounterLeaseLock.unlock();
      throw new MetaStorageException(
          "encounter error when acquiring fragment requests counter mutex: ", e);
    }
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
              ByteSequence.from(JsonUtils.toJson(0)));
    } catch (Exception e) {
      throw new MetaStorageException(
          "encounter error when resetting fragment requests counter: ", e);
    }
  }

  @Override
  public void releaseFragmentRequestsCounter() throws MetaStorageException {
    try {
      client
          .getLockClient()
          .unlock(ByteSequence.from(FRAGMENT_REQUESTS_COUNTER_LOCK_NODE.getBytes()))
          .get();
      client.getLeaseClient().revoke(timeseriesHeatCounterLease).get();
      fragmentRequestsCounterLease = -1L;
    } catch (Exception e) {
      throw new MetaStorageException(
          "encounter error when resetting fragment requests counter: ", e);
    } finally {
      fragmentRequestsCounterLeaseLock.unlock();
    }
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
                ByteSequence.from(JsonUtils.toJson(writeHotspotEntry.getValue())));
      } else {
        long heat = JsonUtils.fromJson(response.getKvs().get(0).getValue().getBytes(), Long.class);
        client
            .getKVClient()
            .put(
                ByteSequence.from(path.getBytes()),
                ByteSequence.from(JsonUtils.toJson(heat + writeHotspotEntry.getValue())));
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
                ByteSequence.from(JsonUtils.toJson(readHotspotEntry.getValue())));
      } else {
        long heat = JsonUtils.fromJson(response.getKvs().get(0).getValue().getBytes(), Long.class);
        client
            .getKVClient()
            .put(
                ByteSequence.from(path.getBytes()),
                ByteSequence.from(JsonUtils.toJson(heat + readHotspotEntry.getValue())));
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
            .get(ByteSequence.from(STATISTICS_FRAGMENT_HEAT_PREFIX_WRITE.getBytes()))
            .get();
    GetResponse readResponse =
        client
            .getKVClient()
            .get(ByteSequence.from(STATISTICS_FRAGMENT_HEAT_PREFIX_READ.getBytes()))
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
      client
          .getKVClient()
          .delete(ByteSequence.from(STATISTICS_FRAGMENT_HEAT_PREFIX_WRITE.getBytes()))
          .get();
    } catch (Exception e) {
      throw new MetaStorageException("encounter error when removing fragment heat: ", e);
    }
  }

  @Override
  public void lockFragmentHeatCounter() throws MetaStorageException {
    try {
      fragmentHeatCounterLeaseLock.lock();
      fragmentHeatCounterLease = client.getLeaseClient().grant(MAX_LOCK_TIME).get().getID();
      client
          .getLockClient()
          .lock(
              ByteSequence.from(FRAGMENT_HEAT_COUNTER_LOCK_NODE.getBytes()),
              fragmentHeatCounterLease);
    } catch (Exception e) {
      fragmentHeatCounterLeaseLock.unlock();
      throw new MetaStorageException("acquire fragment heat counter mutex error: ", e);
    }
  }

  @Override
  public void incrementFragmentHeatCounter() throws MetaStorageException {
    client
        .getKVClient()
        .put(
            ByteSequence.from(STATISTICS_FRAGMENT_HEAT_COUNTER_PREFIX.getBytes()),
            ByteSequence.from(JsonUtils.toJson(getFragmentHeatCounter() + 1)));
  }

  @Override
  public void resetFragmentHeatCounter() throws MetaStorageException {
    client
        .getKVClient()
        .put(
            ByteSequence.from(STATISTICS_FRAGMENT_HEAT_COUNTER_PREFIX.getBytes()),
            ByteSequence.from(JsonUtils.toJson(0)));
  }

  @Override
  public void releaseFragmentHeatCounter() throws MetaStorageException {
    try {
      client
          .getLockClient()
          .unlock(ByteSequence.from(FRAGMENT_HEAT_COUNTER_LOCK_NODE.getBytes()))
          .get();
      client.getLeaseClient().revoke(fragmentHeatCounterLease).get();
      fragmentHeatCounterLease = -1L;
    } catch (Exception e) {
      throw new MetaStorageException("release fragment heat counter mutex error: ", e);
    } finally {
      fragmentHeatCounterLeaseLock.unlock();
    }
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
    try {
      reshardStatusLeaseLock.lock();
      reshardStatusLease = client.getLeaseClient().grant(MAX_LOCK_TIME).get().getID();
      client
          .getLockClient()
          .lock(ByteSequence.from(RESHARD_STATUS_LOCK_NODE.getBytes()), reshardStatusLease);
    } catch (Exception e) {
      reshardStatusLeaseLock.unlock();
      throw new MetaStorageException("acquire reshard status mutex error: ", e);
    }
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
    try {
      client.getLockClient().unlock(ByteSequence.from(RESHARD_STATUS_LOCK_NODE.getBytes())).get();
      client.getLeaseClient().revoke(reshardStatusLease).get();
      reshardStatusLease = -1L;
    } catch (Exception e) {
      throw new MetaStorageException("release reshard status mutex error: ", e);
    } finally {
      reshardStatusLeaseLock.unlock();
    }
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
    try {
      reshardCounterLeaseLock.lock();
      reshardCounterLease = client.getLeaseClient().grant(MAX_LOCK_TIME).get().getID();
      client
          .getLockClient()
          .lock(ByteSequence.from(RESHARD_COUNTER_LOCK_NODE.getBytes()), reshardCounterLease);
    } catch (Exception e) {
      reshardCounterLeaseLock.unlock();
      throw new MetaStorageException("acquire reshard counter mutex error: ", e);
    }
  }

  @Override
  public void incrementReshardCounter() throws MetaStorageException {
    client
        .getKVClient()
        .put(
            ByteSequence.from(RESHARD_COUNTER_NODE_PREFIX.getBytes()),
            ByteSequence.from(JsonUtils.toJson(getReshardCounter() + 1)));
  }

  @Override
  public void resetReshardCounter() throws MetaStorageException {
    client
        .getKVClient()
        .put(
            ByteSequence.from(RESHARD_COUNTER_NODE_PREFIX.getBytes()),
            ByteSequence.from(JsonUtils.toJson(0)));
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
    try {
      client.getLockClient().unlock(ByteSequence.from(RESHARD_COUNTER_LOCK_NODE.getBytes())).get();
      client.getLeaseClient().revoke(reshardCounterLease).get();
      reshardCounterLease = -1L;
    } catch (Exception e) {
      throw new MetaStorageException("release reshard counter mutex error: ", e);
    } finally {
      reshardCounterLeaseLock.unlock();
    }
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

  private void lockPyFunction() throws MetaStorageException {
    try {
      pyFunctionLeaseLock.lock();
      pyFunctionLease = client.getLeaseClient().grant(MAX_LOCK_TIME).get().getID();
      client
          .getLockClient()
          .lock(ByteSequence.from(PYFUNCTION_LOCK_NODE.getBytes()), pyFunctionLease);
    } catch (Exception e) {
      pyFunctionLeaseLock.unlock();
      throw new MetaStorageException("acquire python function mutex error: ", e);
    }
  }

  private void releasePyFunction() throws MetaStorageException {
    try {
      client.getLockClient().unlock(ByteSequence.from(PYFUNCTION_LOCK_NODE.getBytes())).get();
      client.getLeaseClient().revoke(pyFunctionLease).get();
      pyFunctionLease = -1L;
    } catch (Exception e) {
      throw new MetaStorageException("release user mutex error: ", e);
    } finally {
      pyFunctionLeaseLock.unlock();
    }
  }

  @Override
  public void registerPyFunctionChangeHook(PyFunctionChangeHook hook) {
    pyFunctionChangeHook = hook;
  }

  @Override
  public List<PyFunctionMeta> loadPyFunction() throws MetaStorageException {
    try {
      lockPyFunction();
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
    } finally {
      if (pyFunctionLease != -1) {
        releasePyFunction();
      }
    }
  }

  @Override
  public void addPyFunction(PyFunctionMeta pyFunctionMeta) throws MetaStorageException {
    updatePyFunction(pyFunctionMeta);
  }

  @Override
  public void updatePyFunction(PyFunctionMeta pyFunctionMeta) throws MetaStorageException {
    try {
      lockPyFunction();
      this.client
          .getKVClient()
          .put(
              ByteSequence.from((PYFUNCTION_NODE_PREFIX + pyFunctionMeta.getName()).getBytes()),
              ByteSequence.from(JsonUtils.toJson(pyFunctionMeta)))
          .get();
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when add/update python functions: ", e);
      throw new MetaStorageException(e);
    } finally {
      if (pyFunctionLease != -1) {
        releasePyFunction();
      }
    }
    if (pyFunctionChangeHook != null) {
      pyFunctionChangeHook.onChange(pyFunctionMeta.getName(), pyFunctionMeta);
    }
  }

  @Override
  public void dropPyFunction(String name) throws MetaStorageException {
    try {
      lockPyFunction();
      this.client
          .getKVClient()
          .delete(ByteSequence.from((PYFUNCTION_NODE_PREFIX + name).getBytes()))
          .get();
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when remove python functions: ", e);
      throw new MetaStorageException(e);
    } finally {
      if (pyFunctionLease != -1) {
        releasePyFunction();
      }
    }
    if (pyFunctionChangeHook != null) {
      pyFunctionChangeHook.onChange(name, null);
    }
  }

  @Override
  public List<TransformJobMeta> loadTransformJobs() throws MetaStorageException {
    try {
      lockTransformJob();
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
    } finally {
      if (transformJobLease != -1) {
        releaseTransformJob();
      }
    }
  }

  @Override
  public void registerTransformJobChangeHook(TransformJobChangeHook hook) {
    transformJobChangeHook = hook;
  }

  private void lockTransformJob() throws MetaStorageException {
    try {
      transformJobLeaseLock.lock();
      transformJobLease = client.getLeaseClient().grant(MAX_LOCK_TIME).get().getID();
      client
          .getLockClient()
          .lock(ByteSequence.from(TRANSFORM_JOB_LOCK_NODE.getBytes()), transformJobLease);
    } catch (Exception e) {
      transformJobLeaseLock.unlock();
      throw new MetaStorageException("acquire transform job mutex error: ", e);
    }
  }

  private void releaseTransformJob() throws MetaStorageException {
    try {
      client.getLockClient().unlock(ByteSequence.from(TRANSFORM_JOB_LOCK_NODE.getBytes())).get();
      client.getLeaseClient().revoke(transformJobLease).get();
      transformJobLease = -1L;
    } catch (Exception e) {
      throw new MetaStorageException("release transform job mutex error: ", e);
    } finally {
      transformJobLeaseLock.unlock();
    }
  }

  @Override
  public void storeTransformJob(TransformJobMeta jobMeta) throws MetaStorageException {
    updateTransformJob(jobMeta);
  }

  @Override
  public void updateTransformJob(TransformJobMeta descriptor) throws MetaStorageException {
    try {
      lockTransformJob();
      this.client
          .getKVClient()
          .put(
              ByteSequence.from((TRANSFORM_JOB_NODE_PREFIX + descriptor.getName()).getBytes()),
              ByteSequence.from(JsonUtils.toJson(descriptor)))
          .get();
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when storing transform job: ", e);
      throw new MetaStorageException(e);
    } finally {
      if (transformJobLease != -1) {
        releaseTransformJob();
      }
    }
    if (transformJobChangeHook != null) {
      transformJobChangeHook.onChange(descriptor.getName(), descriptor);
    }
  }

  @Override
  public void dropTransformJob(String name) throws MetaStorageException {
    try {
      lockTransformJob();
      this.client
          .getKVClient()
          .delete(ByteSequence.from((TRANSFORM_JOB_NODE_PREFIX + name).getBytes()))
          .get();
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("got error when remove transform job: ", e);
      throw new MetaStorageException(e);
    } finally {
      if (transformJobLease != -1) {
        releaseTransformJob();
      }
    }
    if (transformJobChangeHook != null) {
      transformJobChangeHook.onChange(name, null);
    }
  }

  @Override
  public void lockMaxActiveEndKeyStatistics() throws MetaStorageException {
    try {
      maxActiveEndTimeStatisticsLeaseLock.lock();
      maxActiveEndTimeStatisticsLease = client.getLeaseClient().grant(MAX_LOCK_TIME).get().getID();
      client
          .getLockClient()
          .lock(
              ByteSequence.from(ACTIVE_END_TIME_COUNTER_LOCK_NODE.getBytes()),
              maxActiveEndTimeStatisticsLease);
    } catch (Exception e) {
      maxActiveEndTimeStatisticsLeaseLock.unlock();
      throw new MetaStorageException("acquire max active end time mutex error: ", e);
    }
  }

  @Override
  public void addOrUpdateMaxActiveEndKeyStatistics(long endKey) throws MetaStorageException {
    try {
      client
          .getKVClient()
          .put(
              ByteSequence.from(MAX_ACTIVE_END_TIME_STATISTICS_NODE.getBytes()),
              ByteSequence.from(JsonUtils.toJson(endKey)));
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
    try {
      client
          .getLockClient()
          .unlock(ByteSequence.from(ACTIVE_END_TIME_COUNTER_LOCK_NODE.getBytes()))
          .get();
      client.getLeaseClient().revoke(maxActiveEndTimeStatisticsLease).get();
      maxActiveEndTimeStatisticsLease = -1L;
    } catch (Exception e) {
      throw new MetaStorageException("release user mutex error: ", e);
    } finally {
      maxActiveEndTimeStatisticsLeaseLock.unlock();
    }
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

    this.client.close();
    this.client = null;
  }

  private void lockReplicaNum() throws MetaStorageException {
    try {
      replicaNumLeaseLock.lock();
      replicaNumLease = client.getLeaseClient().grant(MAX_LOCK_TIME).get().getID();
      client
          .getLockClient()
          .lock(ByteSequence.from(REPLICA_NUM_LOCK_NODE.getBytes()), replicaNumLease);
    } catch (Exception e) {
      replicaNumLeaseLock.unlock();
      throw new MetaStorageException("acquire replica number mutex error: ", e);
    }
  }

  private void releaseReplicaNum() throws MetaStorageException {
    try {
      client.getLockClient().unlock(ByteSequence.from(REPLICA_NUM_LOCK_NODE.getBytes())).get();
      client.getLeaseClient().revoke(replicaNumLease).get();
      replicaNumLease = -1L;
    } catch (Exception e) {
      throw new MetaStorageException("release replica number mutex error: ", e);
    } finally {
      replicaNumLeaseLock.unlock();
    }
  }

  @Override
  public int setReplicaNum(int replicaNum) throws MetaStorageException {
    int ret = replicaNum;
    try {
      lockReplicaNum();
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
    } finally {
      if (replicaNumLease != -1) {
        releaseReplicaNum();
      }
    }
    return ret;
  }
}
