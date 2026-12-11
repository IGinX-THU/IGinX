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

import cn.edu.tsinghua.iginx.metadata.sync.proposal.ProposalListener;
import cn.edu.tsinghua.iginx.metadata.sync.proposal.SyncProposal;
import cn.edu.tsinghua.iginx.metadata.sync.proposal.SyncVote;
import cn.edu.tsinghua.iginx.metadata.sync.proposal.VoteListener;
import cn.edu.tsinghua.iginx.metadata.sync.protocol.ExecutionException;
import cn.edu.tsinghua.iginx.metadata.sync.protocol.NetworkException;
import cn.edu.tsinghua.iginx.metadata.sync.protocol.ProposalRetryException;
import cn.edu.tsinghua.iginx.metadata.sync.protocol.SyncProtocol;
import cn.edu.tsinghua.iginx.metadata.sync.protocol.VoteExpiredException;
import cn.edu.tsinghua.iginx.utils.JsonUtils;
import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.KeyValue;
import io.etcd.jetcd.Watch;
import io.etcd.jetcd.kv.GetResponse;
import io.etcd.jetcd.kv.TxnResponse;
import io.etcd.jetcd.op.Cmp;
import io.etcd.jetcd.op.CmpTarget;
import io.etcd.jetcd.op.Op;
import io.etcd.jetcd.options.GetOption;
import io.etcd.jetcd.options.PutOption;
import io.etcd.jetcd.options.WatchOption;
import io.etcd.jetcd.watch.WatchEvent;
import io.etcd.jetcd.watch.WatchResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ETCDSyncProtocolImpl implements SyncProtocol {
  private static final long MAX_NETWORK_LATENCY = 30000;
  private static final long MAX_LOCK_TIME = 30;
  private static final Logger LOGGER = LoggerFactory.getLogger(ETCDSyncProtocolImpl.class);
  private final Client client;
  private final String category;
  private final long watchStartRevision;
  private final Map<String, Long> latestProposalTimes = new ConcurrentHashMap<>();
  private final Map<String, Round> rounds = new ConcurrentHashMap<>();
  private volatile ProposalListener listener;
  private volatile Throwable unavailable;
  private volatile boolean closed;
  private Watch.Watcher proposalWatcher;
  private Watch.Watcher voteWatcher;

  private static final class Round {
    final String key;
    final long createTime;
    final VoteListener listener;
    final Set<Long> voters = ConcurrentHashMap.newKeySet();
    final CompletableFuture<SyncProposal> result = new CompletableFuture<>();

    Round(String key, long createTime, VoteListener listener) {
      this.key = key;
      this.createTime = createTime;
      this.listener = listener;
    }
  }

  public ETCDSyncProtocolImpl(String category, Client client) {
    this(category, client, null);
  }

  public ETCDSyncProtocolImpl(String category, Client client, ProposalListener listener) {
    checkComponent(category);
    this.category = category;
    this.client = client;
    this.listener = listener;
    try {
      // Both watches include writes between this anchor read and their actual registration.
      watchStartRevision =
          await(client.getKVClient().get(bytes(proposalPrefix()))).getHeader().getRevision() + 1;
    } catch (Exception e) {
      throw new IllegalStateException("Cannot initialize protocol watches", e);
    }
    synchronized (this) {
      voteWatcher = watch(votePrefix(), false);
      if (listener != null) proposalWatcher = watch(proposalPrefix(), true);
    }
  }

  private static void checkComponent(String value) {
    if (value == null || value.isEmpty() || value.contains("/")) {
      throw new IllegalArgumentException(
          "Protocol category and key must be nonempty path components");
    }
  }

  private static ByteSequence bytes(String value) {
    return ByteSequence.from(value, StandardCharsets.UTF_8);
  }

  private String proposalPrefix() {
    return "/protocol/" + category + "/";
  }

  private String votePrefix() {
    return "/vote/" + category + "/";
  }

  private String roundPath(String key, long createTime) {
    return proposalPrefix() + key + "/proposal_" + createTime;
  }

  private String votePath(String key, long createTime) {
    return votePrefix() + key + "/proposal_" + createTime + "/";
  }

  private static <T> T await(CompletableFuture<T> future) throws Exception {
    try {
      return future.get(MAX_NETWORK_LATENCY, TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw e;
    }
  }

  public boolean isHealthy() {
    return !closed && unavailable == null;
  }

  private void requireHealthy(String key, long createTime) throws ProposalRetryException {
    if (!isHealthy()) throw uncertain(key, createTime, unavailable);
  }

  private ProposalRetryException uncertain(String key, long createTime, Throwable cause) {
    return new ProposalRetryException(category, key, createTime, cause);
  }

  private Watch.Watcher watch(String prefix, boolean proposals) {
    Watch.Watcher watcher =
        client
            .getWatchClient()
            .watch(
                bytes(prefix),
                WatchOption.newBuilder()
                    .withPrefix(bytes(prefix))
                    .withRevision(watchStartRevision)
                    .withPrevKV(true)
                    .build(),
                new Watch.Listener() {
                  @Override
                  public void onNext(WatchResponse response) {
                    // jetcd owns reconnect progress; never advance past a partially delivered
                    // revision.
                    for (WatchEvent event : response.getEvents()) {
                      if (!isHealthy()) return;
                      if (event.getEventType() != WatchEvent.EventType.PUT) continue;
                      try {
                        String path = event.getKeyValue().getKey().toString(StandardCharsets.UTF_8);
                        String[] parts = path.substring(prefix.length()).split("/");
                        if (parts.length != (proposals ? 2 : 3)
                            || !parts[1].startsWith("proposal_")) continue;
                        String key = parts[0];
                        long created = Long.parseLong(parts[1].substring("proposal_".length()));
                        if (proposals) {
                          SyncProposal after =
                              JsonUtils.fromJson(
                                  event.getKeyValue().getValue().getBytes(), SyncProposal.class);
                          if (after.getUpdateTime() == 0) {
                            latestProposalTimes.merge(key, created, Math::max);
                            ProposalListener current = listener;
                            if (current != null) current.onCreate(key, after);
                          } else {
                            latestProposalTimes.remove(key, created);
                            finish(key, after);
                            ProposalListener current = listener;
                            if (current != null) {
                              SyncProposal before =
                                  JsonUtils.fromJson(
                                      event.getPrevKV().getValue().getBytes(), SyncProposal.class);
                              current.onUpdate(key, before, after);
                            }
                          }
                        } else {
                          deliver(
                              rounds.get(roundPath(key, created)),
                              JsonUtils.fromJson(
                                  event.getKeyValue().getValue().getBytes(), SyncVote.class));
                        }
                      } catch (Throwable e) {
                        invalidate(e);
                        return;
                      }
                    }
                  }

                  @Override
                  public void onError(Throwable error) {
                    // Ordinary disconnections are retried by jetcd. A terminal error, including
                    // compaction, invalidates this instance. A fresh instance can verify and retry.
                    invalidate(error);
                  }

                  @Override
                  public void onCompleted() {
                    if (isHealthy())
                      invalidate(new IllegalStateException("Protocol watch completed"));
                  }
                });
    if (!isHealthy()) closeWatcher(watcher);
    return watcher;
  }

  @Override
  public synchronized void registerProposalListener(ProposalListener listener) {
    if (!isHealthy())
      throw new IllegalStateException("Protocol must be reinitialized", unavailable);
    this.listener = listener;
    if (listener != null && proposalWatcher == null)
      proposalWatcher = watch(proposalPrefix(), true);
  }

  private synchronized Round register(String key, long created, VoteListener voteListener)
      throws ProposalRetryException {
    requireHealthy(key, created);
    Round round = new Round(key, created, voteListener);
    Round previous = rounds.putIfAbsent(roundPath(key, created), round);
    return previous == null ? round : previous;
  }

  private void deliver(Round round, SyncVote vote) {
    if (round != null
        && isHealthy()
        && !round.result.isDone()
        && round.voters.add(vote.getVoter())) {
      round.listener.receive(round.key, vote);
    }
  }

  private void finish(String key, SyncProposal proposal) {
    String path = roundPath(key, proposal.getCreateTime());
    Round round = rounds.get(path);
    if (round != null && round.result.complete(proposal)) {
      rounds.remove(path, round);
      round.listener.end(key);
    }
  }

  private void invalidate(Throwable cause) {
    ArrayList<Round> affected;
    Map<String, Long> participants;
    ProposalListener current;
    Watch.Watcher proposals;
    Watch.Watcher votes;
    synchronized (this) {
      if (unavailable != null) return;
      unavailable = cause;
      affected = new ArrayList<>(rounds.values());
      participants = new HashMap<>(latestProposalTimes);
      current = listener;
      proposals = proposalWatcher;
      votes = voteWatcher;
      proposalWatcher = null;
      voteWatcher = null;
    }
    closeWatcher(proposals);
    closeWatcher(votes);
    for (Round round : affected) {
      ProposalRetryException failure = uncertain(round.key, round.createTime, cause);
      if (round.result.completeExceptionally(failure)) {
        rounds.remove(roundPath(round.key, round.createTime), round);
        try {
          round.listener.failed(failure);
        } catch (Throwable e) {
          LOGGER.error("Proposal failure listener threw", e);
        }
      }
    }
    if (current != null)
      participants.forEach(
          (key, created) -> {
            try {
              current.failed(uncertain(key, created, cause));
            } catch (Throwable e) {
              LOGGER.error("Participant failure listener threw", e);
            }
          });
  }

  private static void closeWatcher(Watch.Watcher watcher) {
    if (watcher != null) {
      try {
        watcher.close();
      } catch (Exception e) {
        LOGGER.warn("Cannot close protocol watch", e);
      }
    }
  }

  @Override
  public boolean startProposal(String key, SyncProposal proposal, VoteListener voteListener)
      throws NetworkException {
    checkComponent(key);
    requireHealthy(key, proposal.getCreateTime());
    if (proposal.getCreateTime() > 0) {
      // Reusing the original proposal object retries its round without changing its identity.
      SyncProposal confirmed = retryProposal(key, proposal.getCreateTime(), voteListener);
      proposal.setContent(confirmed.getContent());
      proposal.setUpdateTime(confirmed.getUpdateTime());
      return true;
    }
    long lease = -1;
    ByteSequence lockKey = null;
    try {
      lease = await(client.getLeaseClient().grant(MAX_LOCK_TIME)).getID();
      lockKey =
          await(client.getLockClient().lock(bytes("/lock/protocol/" + category + "/" + key), lease))
              .getKey();
      ByteSequence prefix = bytes(proposalPrefix() + key + "/");
      GetResponse previous =
          await(
              client
                  .getKVClient()
                  .get(
                      prefix,
                      GetOption.newBuilder()
                          .withPrefix(prefix)
                          .withSortField(GetOption.SortTarget.CREATE)
                          .withSortOrder(GetOption.SortOrder.DESCEND)
                          .withLimit(1)
                          .build()));
      long now = System.currentTimeMillis();
      if (!previous.getKvs().isEmpty()) {
        SyncProposal last =
            JsonUtils.fromJson(previous.getKvs().get(0).getValue().getBytes(), SyncProposal.class);
        // Age cannot prove an unfinished round is safe to replace.
        if (last.getUpdateTime() == 0 || now - last.getCreateTime() < MAX_NETWORK_LATENCY)
          return false;
        now = Math.max(now, last.getCreateTime() + 1);
      }
      proposal.setCreateTime(now);
      register(key, now, voteListener);
      latestProposalTimes.put(key, now);
      ByteSequence path = bytes(roundPath(key, now));
      requireHealthy(key, now);
      TxnResponse written =
          await(
              client
                  .getKVClient()
                  .txn()
                  .If(
                      new Cmp(lockKey, Cmp.Op.GREATER, CmpTarget.version(0)),
                      new Cmp(path, Cmp.Op.EQUAL, CmpTarget.version(0)))
                  .Then(
                      Op.put(
                          path, ByteSequence.from(JsonUtils.toJson(proposal)), PutOption.DEFAULT))
                  .commit());
      if (!written.isSucceeded()) throw uncertain(key, now, null);
      requireHealthy(key, now);
      return true;
    } catch (ProposalRetryException e) {
      throw e;
    } catch (Exception e) {
      if (proposal.getCreateTime() > 0) throw uncertain(key, proposal.getCreateTime(), e);
      throw new NetworkException("Cannot start proposal", e);
    } finally {
      if (lockKey != null) {
        try {
          await(client.getLockClient().unlock(lockKey));
        } catch (Exception e) {
          LOGGER.warn("Cannot release proposal lock", e);
        }
      }
      if (lease != -1) {
        try {
          await(client.getLeaseClient().revoke(lease));
        } catch (Exception e) {
          LOGGER.warn("Cannot revoke proposal lock lease", e);
        }
      }
    }
  }

  /** Verify the original round using one linearizable proposal/vote snapshot. */
  public SyncProposal retryProposal(String key, long created, VoteListener voteListener)
      throws NetworkException {
    checkComponent(key);
    if (created <= 0) throw new IllegalArgumentException("Retry requires the original createTime");
    Round round = register(key, created, voteListener);
    try {
      TxnResponse snapshot = readSnapshot(key, created);
      SyncProposal proposal = proposalFrom(snapshot, key, created);
      requireHealthy(key, created);
      if (proposal.getUpdateTime() != 0) {
        finish(key, proposal);
      } else {
        latestProposalTimes.merge(key, created, Math::max);
        for (KeyValue kv : snapshot.getGetResponses().get(1).getKvs()) {
          deliver(round, JsonUtils.fromJson(kv.getValue().getBytes(), SyncVote.class));
        }
      }
      return round.result.getNow(proposal);
    } catch (Exception e) {
      ProposalRetryException failure = uncertain(key, created, e);
      if (round.result.completeExceptionally(failure)) {
        rounds.remove(roundPath(key, created), round);
        round.listener.failed(failure);
      }
      throw failure;
    }
  }

  private TxnResponse readSnapshot(String key, long created) throws Exception {
    ByteSequence votes = bytes(votePath(key, created));
    return await(
        client
            .getKVClient()
            .txn()
            .Then(
                Op.get(bytes(roundPath(key, created)), GetOption.DEFAULT),
                Op.get(votes, GetOption.newBuilder().withPrefix(votes).build()))
            .commit());
  }

  private SyncProposal proposalFrom(TxnResponse snapshot, String key, long created)
      throws ProposalRetryException {
    GetResponse proposal = snapshot.getGetResponses().get(0);
    if (proposal.getKvs().size() != 1) throw uncertain(key, created, null);
    SyncProposal value =
        JsonUtils.fromJson(proposal.getKvs().get(0).getValue().getBytes(), SyncProposal.class);
    if (value.getCreateTime() != created) throw uncertain(key, created, null);
    return value;
  }

  /** Bounded waiting also verifies decisions whose notifications were lost on another node. */
  public SyncProposal awaitProposal(String key, long created, long timeout, TimeUnit unit)
      throws NetworkException, InterruptedException {
    Round round = rounds.get(roundPath(key, created));
    if (round != null) {
      try {
        return round.result.get(timeout, unit);
      } catch (TimeoutException e) {
        // A missed notification is not proof of failure. Verify the stored result below.
      } catch (java.util.concurrent.ExecutionException e) {
        if (e.getCause() instanceof ProposalRetryException)
          throw (ProposalRetryException) e.getCause();
        throw uncertain(key, created, e.getCause());
      }
    }
    try {
      SyncProposal proposal = proposalFrom(readSnapshot(key, created), key, created);
      if (proposal.getUpdateTime() != 0) {
        finish(key, proposal);
        return proposal;
      }
      throw uncertain(key, created, null);
    } catch (ProposalRetryException e) {
      throw e;
    } catch (Exception e) {
      throw uncertain(key, created, e);
    }
  }

  @Override
  public void voteFor(String key, SyncVote vote) throws NetworkException, VoteExpiredException {
    long created = latestProposalTimes.getOrDefault(key, 0L);
    if (created == 0) throw new VoteExpiredException("No active proposal for " + key);
    voteFor(key, created, vote);
  }

  /** An explicit identity prevents a late voter from voting on a newer round. */
  public void voteFor(String key, long created, SyncVote vote)
      throws NetworkException, VoteExpiredException {
    requireHealthy(key, created);
    ByteSequence proposal = bytes(roundPath(key, created));
    ByteSequence path = bytes(votePath(key, created) + "voter_" + vote.getVoter());
    try {
      TxnResponse result =
          await(
              client
                  .getKVClient()
                  .txn()
                  .If(
                      new Cmp(proposal, Cmp.Op.EQUAL, CmpTarget.version(1)),
                      new Cmp(path, Cmp.Op.EQUAL, CmpTarget.version(0)))
                  .Then(Op.put(path, ByteSequence.from(JsonUtils.toJson(vote)), PutOption.DEFAULT))
                  .Else(Op.get(path, GetOption.DEFAULT))
                  .commit());
      if (!result.isSucceeded()) {
        if (result.getGetResponses().get(0).getKvs().isEmpty()) {
          throw new VoteExpiredException("Proposal has ended: " + key + "/" + created);
        }
        SyncVote previous =
            JsonUtils.fromJson(
                result.getGetResponses().get(0).getKvs().get(0).getValue().getBytes(),
                SyncVote.class);
        if (!Arrays.equals(previous.getContent(), vote.getContent())) {
          throw new VoteExpiredException("A voter cannot change an existing vote");
        }
      }
    } catch (VoteExpiredException e) {
      throw e;
    } catch (Exception e) {
      throw uncertain(key, created, e);
    }
  }

  @Override
  public void endProposal(String key, SyncProposal proposal)
      throws NetworkException, ExecutionException {
    long created = proposal.getCreateTime();
    requireHealthy(key, created);
    if (created <= 0)
      throw new ExecutionException("Ending a proposal requires its original createTime");
    ByteSequence path = bytes(roundPath(key, created));
    try {
      SyncProposal completed = new SyncProposal(proposal.getProposer(), proposal.getContent());
      completed.setCreateTime(created);
      completed.setUpdateTime(System.currentTimeMillis());
      // A single terminal write wins across protocol instances and nodes.
      TxnResponse result =
          await(
              client
                  .getKVClient()
                  .txn()
                  .If(new Cmp(path, Cmp.Op.EQUAL, CmpTarget.version(1)))
                  .Then(
                      Op.put(
                          path, ByteSequence.from(JsonUtils.toJson(completed)), PutOption.DEFAULT))
                  .Else(Op.get(path, GetOption.DEFAULT))
                  .commit());
      if (!result.isSucceeded()) {
        if (result.getGetResponses().get(0).getKvs().isEmpty()) throw uncertain(key, created, null);
        completed =
            JsonUtils.fromJson(
                result.getGetResponses().get(0).getKvs().get(0).getValue().getBytes(),
                SyncProposal.class);
        if (completed.getUpdateTime() == 0) throw uncertain(key, created, null);
      }
      proposal.setContent(completed.getContent());
      proposal.setUpdateTime(completed.getUpdateTime());
      latestProposalTimes.remove(key, created);
      finish(key, completed);
    } catch (ProposalRetryException e) {
      throw e;
    } catch (Exception e) {
      throw uncertain(key, created, e);
    }
  }

  @Override
  public void close() {
    synchronized (this) {
      if (closed) return;
      closed = true;
    }
    invalidate(new IllegalStateException("Protocol closed before result confirmation"));
  }
}
