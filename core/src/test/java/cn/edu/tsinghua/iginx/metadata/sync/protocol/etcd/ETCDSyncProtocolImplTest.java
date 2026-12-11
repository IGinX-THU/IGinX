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
package cn.edu.tsinghua.iginx.metadata.sync.protocol.etcd;

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.metadata.sync.proposal.ProposalListener;
import cn.edu.tsinghua.iginx.metadata.sync.proposal.SyncProposal;
import cn.edu.tsinghua.iginx.metadata.sync.proposal.SyncVote;
import cn.edu.tsinghua.iginx.metadata.sync.proposal.VoteListener;
import cn.edu.tsinghua.iginx.metadata.sync.protocol.SyncProtocol;
import cn.edu.tsinghua.iginx.utils.JsonUtils;
import com.google.protobuf.ByteString;
import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.KV;
import io.etcd.jetcd.Lease;
import io.etcd.jetcd.Lock;
import io.etcd.jetcd.Txn;
import io.etcd.jetcd.Watch;
import io.etcd.jetcd.api.Compare;
import io.etcd.jetcd.api.Event;
import io.etcd.jetcd.api.KeyValue;
import io.etcd.jetcd.api.RangeResponse;
import io.etcd.jetcd.api.RequestOp;
import io.etcd.jetcd.api.ResponseHeader;
import io.etcd.jetcd.api.ResponseOp;
import io.etcd.jetcd.kv.GetResponse;
import io.etcd.jetcd.kv.PutResponse;
import io.etcd.jetcd.kv.TxnResponse;
import io.etcd.jetcd.lease.LeaseGrantResponse;
import io.etcd.jetcd.lease.LeaseRevokeResponse;
import io.etcd.jetcd.lock.LockResponse;
import io.etcd.jetcd.lock.UnlockResponse;
import io.etcd.jetcd.op.Cmp;
import io.etcd.jetcd.op.Op;
import io.etcd.jetcd.options.GetOption;
import io.etcd.jetcd.options.WatchOption;
import io.etcd.jetcd.watch.WatchResponse;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import org.junit.After;
import org.junit.Test;

public class ETCDSyncProtocolImplTest {

  private final ExecutorService watchExecutor = Executors.newSingleThreadExecutor();

  @After
  public void tearDown() {
    watchExecutor.shutdownNow();
  }

  @Test(timeout = 15000)
  public void testProposalWatchDeferredUntilListenerRegisteredAndReplaysFromAnchoredRevision()
      throws Exception {
    FakeEtcdCluster etcd = new FakeEtcdCluster(watchExecutor);
    Client client = etcd.newClient(false);
    String category = "cat-defer";

    SyncProtocol protocol = new ETCDSyncProtocolImpl(category, client);
    try {
      // Only voteWatcher is registered while ProposalListener is still null.
      assertEquals(1, etcd.getRegisteredWatcherCount());
      long anchoredRevision = etcd.getCurrentRevision() + 1;

      SyncProposal proposal = new SyncProposal(7L, "payload".getBytes(StandardCharsets.UTF_8));
      long created = System.currentTimeMillis();
      proposal.setCreateTime(created);
      etcd.put(
          "/protocol/" + category + "/k1/proposal_" + created,
          new String(JsonUtils.toJson(proposal), StandardCharsets.UTF_8));

      CompletableFuture<SyncProposal> received = new CompletableFuture<>();
      protocol.registerProposalListener(
          new ProposalListener() {
            @Override
            public void onCreate(String key, SyncProposal syncProposal) {
              if ("k1".equals(key)) {
                received.complete(syncProposal);
              }
            }

            @Override
            public void onUpdate(String key, SyncProposal before, SyncProposal after) {}
          });

      assertEquals(2, etcd.getRegisteredWatcherCount());
      assertEquals(anchoredRevision, etcd.getLastWatchStartRevision());

      SyncProposal observed = received.get(5, TimeUnit.SECONDS);
      assertEquals(7L, observed.getProposer());
      assertArrayEquals(proposal.getContent(), observed.getContent());
    } finally {
      protocol.close();
    }
  }

  @Test(timeout = 15000)
  public void testVoteWrittenBeforeVoteWatchActivatesIsReplayed() throws Exception {
    FakeEtcdCluster etcd = new FakeEtcdCluster(watchExecutor);
    Client client = etcd.newClient(true);
    String category = "cat-vote-replay";

    SyncProtocol protocol = new ETCDSyncProtocolImpl(category, client);
    CompletableFuture<SyncVote> received = new CompletableFuture<>();
    SyncProposal proposal = new SyncProposal(1L, "initial".getBytes(StandardCharsets.UTF_8));
    try {
      assertTrue(
          protocol.startProposal(
              "k2",
              proposal,
              new VoteListener() {
                @Override
                public void receive(String key, SyncVote vote) {
                  if ("k2".equals(key)) {
                    received.complete(vote);
                  }
                }

                @Override
                public void end(String key) {}
              }));

      SyncVote vote = new SyncVote(2L, "vote2".getBytes(StandardCharsets.UTF_8));
      etcd.put(
          "/vote/" + category + "/k2/proposal_" + proposal.getCreateTime() + "/voter_2",
          new String(JsonUtils.toJson(vote), StandardCharsets.UTF_8));

      etcd.activateHeldWatches();
      SyncVote observed = received.get(5, TimeUnit.SECONDS);
      assertEquals(2L, observed.getVoter());
      assertArrayEquals(vote.getContent(), observed.getContent());
    } finally {
      protocol.close();
    }
  }

  @Test(timeout = 30000)
  public void testTwoNodeDecisionWithReadyBarrierCompletesUnderStartupSkew() throws Exception {
    for (int round = 0; round < 5; round++) {
      FakeEtcdCluster etcd = new FakeEtcdCluster(watchExecutor);
      String category = "cat-two-node-" + round;
      String key = "key" + round;
      byte[] initialContent = "hello".getBytes(StandardCharsets.UTF_8);
      byte[] finalContent = "world".getBytes(StandardCharsets.UTF_8);
      Map<Long, byte[]> voteContents = new ConcurrentHashMap<>();
      voteContents.put(1L, "vote1".getBytes(StandardCharsets.UTF_8));
      voteContents.put(2L, "vote2".getBytes(StandardCharsets.UTF_8));

      CountDownLatch ready = new CountDownLatch(2);
      CountDownLatch completed = new CountDownLatch(2);
      AtomicReference<Throwable> failure = new AtomicReference<>();

      class Participant extends Thread {
        private final long id;
        private final long startupDelayMs;

        Participant(long id, long startupDelayMs) {
          this.id = id;
          this.startupDelayMs = startupDelayMs;
        }

        @Override
        public void run() {
          try {
            if (startupDelayMs > 0) {
              Thread.sleep(startupDelayMs);
            }
            SyncProtocol protocol = new ETCDSyncProtocolImpl(category, etcd.newClient(false));
            try {
              protocol.registerProposalListener(
                  new ProposalListener() {
                    @Override
                    public void onCreate(String proposalKey, SyncProposal syncProposal) {
                      assertEquals(key, proposalKey);
                      assertArrayEquals(initialContent, syncProposal.getContent());
                      try {
                        protocol.voteFor(proposalKey, new SyncVote(id, voteContents.get(id)));
                      } catch (Exception e) {
                        throw new RuntimeException(e);
                      }
                    }

                    @Override
                    public void onUpdate(
                        String proposalKey, SyncProposal before, SyncProposal after) {
                      assertEquals(key, proposalKey);
                      assertArrayEquals(initialContent, before.getContent());
                      assertArrayEquals(finalContent, after.getContent());
                      completed.countDown();
                    }
                  });

              ready.countDown();
              assertTrue("Participants did not become ready", ready.await(10, TimeUnit.SECONDS));

              SyncProposal proposal = new SyncProposal(id, initialContent);
              protocol.startProposal(
                  key,
                  proposal,
                  new VoteListener() {
                    private final Set<Long> voters = new HashSet<>();
                    private final ReentrantLock voteLock = new ReentrantLock();

                    @Override
                    public void receive(String voteKey, SyncVote vote) {
                      assertEquals(key, voteKey);
                      assertArrayEquals(voteContents.get(vote.getVoter()), vote.getContent());
                      voteLock.lock();
                      try {
                        voters.add(vote.getVoter());
                        if (voters.size() == 2) {
                          proposal.setContent(finalContent);
                          protocol.endProposal(key, proposal);
                        }
                      } catch (Exception e) {
                        throw new RuntimeException(e);
                      } finally {
                        voteLock.unlock();
                      }
                    }

                    @Override
                    public void end(String voteKey) {}
                  });

              assertTrue(
                  "Decision was not delivered to every participant",
                  completed.await(10, TimeUnit.SECONDS));
            } finally {
              protocol.close();
            }
          } catch (Throwable e) {
            failure.compareAndSet(null, e);
            ready.countDown();
            while (completed.getCount() > 0) {
              completed.countDown();
            }
          }
        }
      }

      // Deliberately skew node 2 startup to mirror scheduling skew on CI runners.
      Participant nodeA = new Participant(1L, 0L);
      Participant nodeB = new Participant(2L, 40L);
      nodeA.start();
      nodeB.start();
      nodeA.join(15000);
      nodeB.join(15000);
      assertFalse("Participant A did not stop", nodeA.isAlive());
      assertFalse("Participant B did not stop", nodeB.isAlive());
      if (failure.get() != null) {
        throw new AssertionError("Participant failed in round " + round, failure.get());
      }
    }
  }

  private static final class FakeEtcdCluster {
    private final ExecutorService executor;
    private final Map<String, KeyValue> store = new HashMap<>();
    private final List<EventRecord> history = new ArrayList<>();
    private final List<RegisteredWatch> watches = new ArrayList<>();
    private final List<Runnable> heldRegistrations = new ArrayList<>();
    private final Map<String, ReentrantLock> locks = new ConcurrentHashMap<>();
    private final AtomicLong leaseIds = new AtomicLong(100L);
    private long revision = 10L;
    private int registeredWatcherCount = 0;
    private long lastWatchStartRevision = 0L;

    FakeEtcdCluster(ExecutorService executor) {
      this.executor = executor;
    }

    synchronized long getCurrentRevision() {
      return revision;
    }

    synchronized int getRegisteredWatcherCount() {
      return registeredWatcherCount;
    }

    synchronized long getLastWatchStartRevision() {
      return lastWatchStartRevision;
    }

    void activateHeldWatches() {
      List<Runnable> toRun;
      synchronized (this) {
        toRun = new ArrayList<>(heldRegistrations);
        heldRegistrations.clear();
      }
      toRun.forEach(Runnable::run);
    }

    PutResponse put(String key, String value) {
      EventRecord record;
      List<RegisteredWatch> targets;
      synchronized (this) {
        KeyValue prev = store.get(key);
        long rev = ++revision;
        long nextVersion = prev == null ? 1L : prev.getVersion() + 1L;
        long createRev = prev == null ? rev : prev.getCreateRevision();
        KeyValue next =
            KeyValue.newBuilder()
                .setKey(ByteString.copyFromUtf8(key))
                .setValue(ByteString.copyFromUtf8(value))
                .setCreateRevision(createRev)
                .setModRevision(rev)
                .setVersion(nextVersion)
                .build();
        store.put(key, next);
        Event.Builder eventBuilder = Event.newBuilder().setType(Event.EventType.PUT).setKv(next);
        if (prev != null) {
          eventBuilder.setPrevKv(prev);
        }
        record = new EventRecord(key, rev, eventBuilder.build());
        history.add(record);
        targets = new ArrayList<>(watches);
      }
      for (RegisteredWatch watch : targets) {
        watch.deliverIfMatches(record);
      }
      return new PutResponse(
          io.etcd.jetcd.api.PutResponse.newBuilder()
              .setHeader(ResponseHeader.newBuilder().setRevision(record.revision).build())
              .build(),
          ByteSequence.EMPTY);
    }

    synchronized GetResponse get(String key, GetOption option) {
      boolean isPrefix = option != null && (option.isPrefix() || option.getEndKey().isPresent());
      List<KeyValue> matched = new ArrayList<>();
      for (Map.Entry<String, KeyValue> entry : store.entrySet()) {
        if (isPrefix ? entry.getKey().startsWith(key) : entry.getKey().equals(key)) {
          matched.add(entry.getValue());
        }
      }
      if (option != null && option.getSortOrder() == GetOption.SortOrder.DESCEND) {
        matched.sort(Comparator.comparing((KeyValue kv) -> kv.getKey().toStringUtf8()).reversed());
      } else {
        matched.sort(Comparator.comparing(kv -> kv.getKey().toStringUtf8()));
      }
      long totalCount = matched.size();
      if (option != null && option.getLimit() > 0 && matched.size() > option.getLimit()) {
        matched = matched.subList(0, (int) option.getLimit());
      }
      RangeResponse range =
          RangeResponse.newBuilder()
              .setHeader(ResponseHeader.newBuilder().setRevision(revision).build())
              .setCount(totalCount)
              .addAllKvs(matched)
              .build();
      return new GetResponse(range, ByteSequence.EMPTY);
    }

    Watch.Watcher registerWatch(
        String key, WatchOption option, Watch.Listener listener, boolean holdActivation) {
      AtomicBoolean closed = new AtomicBoolean(false);
      long startRev = option.getRevision();
      boolean isPrefix = option.isPrefix() || option.getEndKey().isPresent();
      RegisteredWatch registered =
          new RegisteredWatch(key, isPrefix, startRev, listener, closed, executor);

      Runnable activate =
          () -> {
            List<EventRecord> replay = new ArrayList<>();
            synchronized (FakeEtcdCluster.this) {
              if (closed.get()) {
                return;
              }
              long effectiveStart = startRev > 0 ? startRev : revision + 1;
              for (EventRecord rec : history) {
                if (rec.revision >= effectiveStart) {
                  replay.add(rec);
                }
              }
              watches.add(registered);
            }
            for (EventRecord rec : replay) {
              registered.deliverIfMatches(rec);
            }
          };

      synchronized (this) {
        registeredWatcherCount++;
        lastWatchStartRevision = startRev;
        if (holdActivation) {
          heldRegistrations.add(activate);
        }
      }
      if (!holdActivation) {
        activate.run();
      }

      return new Watch.Watcher() {
        @Override
        public void close() {
          closed.set(true);
          synchronized (FakeEtcdCluster.this) {
            watches.remove(registered);
          }
        }

        @Override
        public void requestProgress() {}
      };
    }

    private Txn newTransaction() {
      AtomicReference<Cmp[]> comparisons = new AtomicReference<>(new Cmp[0]);
      AtomicReference<Op[]> success = new AtomicReference<>(new Op[0]);
      AtomicReference<Op[]> failure = new AtomicReference<>(new Op[0]);
      return (Txn)
          Proxy.newProxyInstance(
              Txn.class.getClassLoader(),
              new Class<?>[] {Txn.class},
              (proxy, method, args) -> {
                switch (method.getName()) {
                  case "If":
                    comparisons.set((Cmp[]) args[0]);
                    return proxy;
                  case "Then":
                    success.set((Op[]) args[0]);
                    return proxy;
                  case "Else":
                    failure.set((Op[]) args[0]);
                    return proxy;
                  case "commit":
                    return CompletableFuture.completedFuture(
                        commitTransaction(comparisons.get(), success.get(), failure.get()));
                  default:
                    throw new UnsupportedOperationException(method.getName());
                }
              });
    }

    private synchronized TxnResponse commitTransaction(
        Cmp[] comparisons, Op[] success, Op[] failure) throws Exception {
      Method toCompare = Cmp.class.getDeclaredMethod("toCompare", ByteSequence.class);
      toCompare.setAccessible(true);
      Method toRequest = Op.class.getDeclaredMethod("toRequestOp", ByteSequence.class);
      toRequest.setAccessible(true);
      boolean matched = true;
      for (Cmp cmp : comparisons) {
        Compare compare = (Compare) toCompare.invoke(cmp, ByteSequence.EMPTY);
        KeyValue current = store.get(compare.getKey().toStringUtf8());
        if (compare.getTarget() != Compare.CompareTarget.VERSION) {
          throw new UnsupportedOperationException("Comparison: " + compare.getTarget());
        }
        long actual = current == null ? 0 : current.getVersion();
        long expected = compare.getVersion();
        switch (compare.getResult()) {
          case EQUAL:
            matched &= actual == expected;
            break;
          case GREATER:
            matched &= actual > expected;
            break;
          case LESS:
            matched &= actual < expected;
            break;
          case NOT_EQUAL:
            matched &= actual != expected;
            break;
          default:
            throw new UnsupportedOperationException("Comparison: " + compare.getResult());
        }
      }
      io.etcd.jetcd.api.TxnResponse.Builder result =
          io.etcd.jetcd.api.TxnResponse.newBuilder().setSucceeded(matched);
      for (Op op : matched ? success : failure) {
        RequestOp request = (RequestOp) toRequest.invoke(op, ByteSequence.EMPTY);
        if (request.hasRequestPut()) {
          put(
              request.getRequestPut().getKey().toStringUtf8(),
              request.getRequestPut().getValue().toStringUtf8());
          result.addResponses(
              ResponseOp.newBuilder()
                  .setResponsePut(
                      io.etcd.jetcd.api.PutResponse.newBuilder()
                          .setHeader(ResponseHeader.newBuilder().setRevision(revision))));
        } else if (request.hasRequestRange()) {
          String key = request.getRequestRange().getKey().toStringUtf8();
          GetOption.Builder option = GetOption.newBuilder();
          if (!request.getRequestRange().getRangeEnd().isEmpty()) {
            option.withPrefix(ByteSequence.from(key, StandardCharsets.UTF_8));
          }
          GetResponse found = get(key, option.build());
          RangeResponse.Builder range =
              RangeResponse.newBuilder()
                  .setCount(found.getCount())
                  .setHeader(ResponseHeader.newBuilder().setRevision(revision));
          for (io.etcd.jetcd.KeyValue kv : found.getKvs()) {
            range.addKvs(
                KeyValue.newBuilder()
                    .setKey(ByteString.copyFrom(kv.getKey().getBytes()))
                    .setValue(ByteString.copyFrom(kv.getValue().getBytes()))
                    .setVersion(kv.getVersion())
                    .setCreateRevision(kv.getCreateRevision())
                    .setModRevision(kv.getModRevision()));
          }
          result.addResponses(ResponseOp.newBuilder().setResponseRange(range));
        } else {
          throw new UnsupportedOperationException(
              "Transaction operation: " + request.getRequestCase());
        }
      }
      return new TxnResponse(
          result.setHeader(ResponseHeader.newBuilder().setRevision(revision)).build(),
          ByteSequence.EMPTY);
    }

    Client newClient(boolean holdWatchActivation) {
      KV kv =
          (KV)
              Proxy.newProxyInstance(
                  KV.class.getClassLoader(),
                  new Class<?>[] {KV.class},
                  (proxy, method, args) -> {
                    switch (method.getName()) {
                      case "txn":
                        return newTransaction();
                      case "get":
                        String getKey = ((ByteSequence) args[0]).toString(StandardCharsets.UTF_8);
                        GetOption option = args.length > 1 ? (GetOption) args[1] : null;
                        return CompletableFuture.completedFuture(get(getKey, option));
                      case "put":
                        String putKey = ((ByteSequence) args[0]).toString(StandardCharsets.UTF_8);
                        String putVal = ((ByteSequence) args[1]).toString(StandardCharsets.UTF_8);
                        return CompletableFuture.completedFuture(put(putKey, putVal));
                      case "close":
                        return null;
                      default:
                        throw new UnsupportedOperationException(method.getName());
                    }
                  });

      Watch watch =
          (Watch)
              Proxy.newProxyInstance(
                  Watch.class.getClassLoader(),
                  new Class<?>[] {Watch.class},
                  (proxy, method, args) -> {
                    switch (method.getName()) {
                      case "watch":
                        String watchKey = ((ByteSequence) args[0]).toString(StandardCharsets.UTF_8);
                        WatchOption opt = (WatchOption) args[1];
                        Watch.Listener listener = (Watch.Listener) args[2];
                        return registerWatch(watchKey, opt, listener, holdWatchActivation);
                      case "close":
                      case "requestProgress":
                        return null;
                      default:
                        throw new UnsupportedOperationException(method.getName());
                    }
                  });

      Lease lease =
          (Lease)
              Proxy.newProxyInstance(
                  Lease.class.getClassLoader(),
                  new Class<?>[] {Lease.class},
                  (proxy, method, args) -> {
                    switch (method.getName()) {
                      case "grant":
                        long id = leaseIds.incrementAndGet();
                        return CompletableFuture.completedFuture(
                            new LeaseGrantResponse(
                                io.etcd.jetcd.api.LeaseGrantResponse.newBuilder()
                                    .setID(id)
                                    .build()));
                      case "revoke":
                        return CompletableFuture.completedFuture(
                            new LeaseRevokeResponse(
                                io.etcd.jetcd.api.LeaseRevokeResponse.getDefaultInstance()));
                      case "close":
                        return null;
                      default:
                        throw new UnsupportedOperationException(method.getName());
                    }
                  });

      Lock lock =
          (Lock)
              Proxy.newProxyInstance(
                  Lock.class.getClassLoader(),
                  new Class<?>[] {Lock.class},
                  (proxy, method, args) -> {
                    switch (method.getName()) {
                      case "lock":
                        String lockKey = ((ByteSequence) args[0]).toString(StandardCharsets.UTF_8);
                        ReentrantLock rl =
                            locks.computeIfAbsent(lockKey, ignored -> new ReentrantLock());
                        rl.lock();
                        put(lockKey, "locked");
                        return CompletableFuture.completedFuture(
                            new LockResponse(
                                io.etcd.jetcd.api.lock.LockResponse.newBuilder()
                                    .setKey(ByteString.copyFromUtf8(lockKey))
                                    .build(),
                                ByteSequence.EMPTY));
                      case "unlock":
                        String unlockKey =
                            ((ByteSequence) args[0]).toString(StandardCharsets.UTF_8);
                        ReentrantLock held = locks.get(unlockKey);
                        if (held != null && held.isHeldByCurrentThread()) {
                          synchronized (FakeEtcdCluster.this) {
                            store.remove(unlockKey);
                          }
                          held.unlock();
                        }
                        return CompletableFuture.completedFuture(
                            new UnlockResponse(
                                io.etcd.jetcd.api.lock.UnlockResponse.getDefaultInstance()));
                      case "close":
                        return null;
                      default:
                        throw new UnsupportedOperationException(method.getName());
                    }
                  });

      return (Client)
          Proxy.newProxyInstance(
              Client.class.getClassLoader(),
              new Class<?>[] {Client.class},
              (proxy, method, args) -> {
                switch (method.getName()) {
                  case "getKVClient":
                    return kv;
                  case "getWatchClient":
                    return watch;
                  case "getLeaseClient":
                    return lease;
                  case "getLockClient":
                    return lock;
                  case "close":
                    return null;
                  default:
                    throw new UnsupportedOperationException(method.getName());
                }
              });
    }
  }

  private static final class EventRecord {
    final String key;
    final long revision;
    final Event event;

    EventRecord(String key, long revision, Event event) {
      this.key = key;
      this.revision = revision;
      this.event = event;
    }
  }

  private static final class RegisteredWatch {
    private final String key;
    private final boolean isPrefix;
    private final long startRevision;
    private final Watch.Listener listener;
    private final AtomicBoolean closed;
    private final ExecutorService executor;
    private long lastDeliveredRevision = 0L;

    RegisteredWatch(
        String key,
        boolean isPrefix,
        long startRevision,
        Watch.Listener listener,
        AtomicBoolean closed,
        ExecutorService executor) {
      this.key = key;
      this.isPrefix = isPrefix;
      this.startRevision = startRevision;
      this.listener = listener;
      this.closed = closed;
      this.executor = executor;
    }

    void deliverIfMatches(EventRecord record) {
      if (closed.get()) {
        return;
      }
      if (isPrefix ? !record.key.startsWith(key) : !record.key.equals(key)) {
        return;
      }
      if (startRevision > 0 && record.revision < startRevision) {
        return;
      }
      synchronized (this) {
        if (record.revision < lastDeliveredRevision) {
          return;
        }
        lastDeliveredRevision = record.revision;
      }
      WatchResponse response =
          new WatchResponse(
              io.etcd.jetcd.api.WatchResponse.newBuilder()
                  .setHeader(ResponseHeader.newBuilder().setRevision(record.revision).build())
                  .addAllEvents(Collections.singletonList(record.event))
                  .build());
      executor.submit(
          () -> {
            if (!closed.get()) {
              listener.onNext(response);
            }
          });
    }
  }
}
