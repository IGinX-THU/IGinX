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

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.metadata.sync.proposal.ProposalListener;
import cn.edu.tsinghua.iginx.metadata.sync.proposal.SyncProposal;
import cn.edu.tsinghua.iginx.metadata.sync.proposal.SyncVote;
import cn.edu.tsinghua.iginx.metadata.sync.proposal.VoteListener;
import cn.edu.tsinghua.iginx.metadata.sync.protocol.ProposalRetryException;
import cn.edu.tsinghua.iginx.metadata.sync.protocol.SyncProtocol;
import cn.edu.tsinghua.iginx.metadata.sync.protocol.etcd.ETCDSyncProtocolImpl;
import cn.edu.tsinghua.iginx.utils.JsonUtils;
import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.Watch;
import io.etcd.jetcd.options.WatchOption;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.After;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ETCDSyncProtocolTest extends SyncProtocolTest {
  @SuppressWarnings("unused")
  private static final Logger LOGGER = LoggerFactory.getLogger(ETCDSyncProtocolTest.class);

  public static final String END_POINTS =
      System.getProperty("iginx.test.etcd.endpoint", "http://localhost:2379");

  private final List<Client> clients = new CopyOnWriteArrayList<>();

  private Client newClient() {
    Client client = Client.builder().endpoints(END_POINTS.split(",")).build();
    clients.add(client);
    return client;
  }

  @After
  public void closeClients() {
    clients.forEach(Client::close);
  }

  @Override
  protected SyncProtocol newSyncProtocol(String category) {
    return new ETCDSyncProtocolImpl(category, newClient());
  }

  @Test(timeout = 30000)
  public void proposalWrittenBeforeWatchRegistrationIsDelivered() throws Exception {
    Client client = newClient();
    DelayedWatch delayed = new DelayedWatch(client.getWatchClient());
    String category = UUID.randomUUID().toString();
    SyncProtocol protocol = new ETCDSyncProtocolImpl(category, withWatch(client, delayed));
    CompletableFuture<SyncProposal> received = new CompletableFuture<>();
    protocol.registerProposalListener(
        new ProposalListener() {
          @Override
          public void onCreate(String key, SyncProposal proposal) {
            received.complete(proposal);
          }

          @Override
          public void onUpdate(String key, SyncProposal before, SyncProposal after) {}
        });
    SyncProposal proposal = new SyncProposal(7L, bytes("payload").getBytes());
    long created = System.currentTimeMillis();
    proposal.setCreateTime(created);
    try {
      // Complete the write before even sending the watch creation request.
      client
          .getKVClient()
          .put(
              bytes("/protocol/" + category + "/key/proposal_" + created),
              ByteSequence.from(JsonUtils.toJson(proposal)))
          .get(5, TimeUnit.SECONDS);
      delayed.activate();
      SyncProposal observed = received.get(5, TimeUnit.SECONDS);
      assertEquals(7L, observed.getProposer());
      assertArrayEquals(proposal.getContent(), observed.getContent());
    } finally {
      protocol.close();
    }
  }

  @Test(timeout = 30000)
  public void voteWrittenBeforeWatchRegistrationIsDelivered() throws Exception {
    Client client = newClient();
    DelayedWatch delayed = new DelayedWatch(client.getWatchClient());
    String category = UUID.randomUUID().toString();
    SyncProtocol protocol = new ETCDSyncProtocolImpl(category, withWatch(client, delayed));
    CompletableFuture<SyncVote> received = new CompletableFuture<>();
    SyncProposal proposal = new SyncProposal(1L, bytes("proposal").getBytes());
    try {
      assertTrue(
          protocol.startProposal(
              "key",
              proposal,
              new VoteListener() {
                @Override
                public void receive(String key, SyncVote vote) {
                  received.complete(vote);
                }

                @Override
                public void end(String key) {}
              }));
      SyncVote vote = new SyncVote(2L, bytes("vote").getBytes());
      client
          .getKVClient()
          .put(
              bytes("/vote/" + category + "/key/proposal_" + proposal.getCreateTime() + "/voter_2"),
              ByteSequence.from(JsonUtils.toJson(vote)))
          .get(5, TimeUnit.SECONDS);
      delayed.activate();
      SyncVote observed = received.get(5, TimeUnit.SECONDS);
      assertEquals(2L, observed.getVoter());
      assertArrayEquals(vote.getContent(), observed.getContent());
    } finally {
      protocol.close();
    }
  }

  @Test(timeout = 60000)
  public void compactionSignalsRetryWithoutDuplicateCommit() throws Exception {
    // Exercise each watch independently: the other stream remains healthy until invalidation.
    for (String heldPrefix : new String[] {"/protocol/", "/vote/"}) {
      Client client = newClient();
      DelayedWatch delayed = new DelayedWatch(client.getWatchClient(), heldPrefix);
      String category = UUID.randomUUID().toString();
      ETCDSyncProtocolImpl original =
          new ETCDSyncProtocolImpl(category, withWatch(client, delayed));
      ExecutorService waiter = Executors.newSingleThreadExecutor();
      CompletableFuture<ProposalRetryException> signalled = new CompletableFuture<>();
      AtomicInteger failures = new AtomicInteger();
      AtomicInteger normalEnds = new AtomicInteger();
      original.registerProposalListener(
          new ProposalListener() {
            @Override
            public void onCreate(String key, SyncProposal proposal) {}

            @Override
            public void onUpdate(String key, SyncProposal before, SyncProposal after) {}
          });
      SyncProposal proposal = new SyncProposal(1L, bytes("initial").getBytes());
      try {
        assertTrue(
            original.startProposal(
                "key",
                proposal,
                new VoteListener() {
                  @Override
                  public void receive(String key, SyncVote vote) {}

                  @Override
                  public void end(String key) {
                    normalEnds.incrementAndGet();
                  }

                  @Override
                  public void failed(ProposalRetryException failure) {
                    failures.incrementAndGet();
                    signalled.complete(failure);
                  }
                }));
        long created = proposal.getCreateTime();
        SyncVote vote = new SyncVote(2L, bytes("yes").getBytes());
        original.voteFor("key", created, vote);
        CountDownLatch waiting = new CountDownLatch(1);
        Future<SyncProposal> result =
            waiter.submit(
                () -> {
                  waiting.countDown();
                  return original.awaitProposal("key", created, 20, TimeUnit.SECONDS);
                });
        assertTrue(waiting.await(5, TimeUnit.SECONDS));
        long revision =
            client
                .getKVClient()
                .put(bytes("/test/" + category), bytes("advance"))
                .get(5, TimeUnit.SECONDS)
                .getHeader()
                .getRevision();
        client.getKVClient().compact(revision).get(5, TimeUnit.SECONDS);
        delayed.activate();
        ProposalRetryException failure = signalled.get(5, TimeUnit.SECONDS);
        assertEquals(category, failure.getCategory());
        assertEquals("key", failure.getKey());
        assertEquals(created, failure.getCreateTime());
        assertTrue(failure.getMessage().contains("unconfirmed"));
        try {
          result.get(5, TimeUnit.SECONDS);
          fail("The original waiter must receive a retryable uncertainty result");
        } catch (java.util.concurrent.ExecutionException expected) {
          assertTrue(expected.getCause() instanceof ProposalRetryException);
          assertEquals(created, ((ProposalRetryException) expected.getCause()).getCreateTime());
        }
        assertFalse(original.isHealthy());
        assertEquals(1, failures.get());
        assertEquals("Failure must not be reported as normal completion", 0, normalEnds.get());

        ETCDSyncProtocolImpl retry = new ETCDSyncProtocolImpl(category, newClient());
        try {
          AtomicInteger receivedVotes = new AtomicInteger();
          VoteListener retryListener =
              new VoteListener() {
                @Override
                public void receive(String key, SyncVote received) {
                  receivedVotes.incrementAndGet();
                }

                @Override
                public void end(String key) {}
              };
          SyncProposal resumed = retry.retryProposal("key", created, retryListener);
          assertEquals(created, resumed.getCreateTime());
          assertEquals(0, resumed.getUpdateTime());
          retry.voteFor("key", created, vote);
          retry.voteFor("key", created, vote);
          assertEquals(1, receivedVotes.get());
          ByteSequence voteKey =
              bytes("/vote/" + category + "/key/proposal_" + created + "/voter_2");
          assertEquals(
              1,
              client
                  .getKVClient()
                  .get(voteKey)
                  .get(5, TimeUnit.SECONDS)
                  .getKvs()
                  .get(0)
                  .getVersion());
          resumed.setContent(bytes("committed").getBytes());
          retry.endProposal("key", resumed);
          ByteSequence proposalKey = bytes("/protocol/" + category + "/key/proposal_" + created);
          long committedRevision =
              client
                  .getKVClient()
                  .get(proposalKey)
                  .get(5, TimeUnit.SECONDS)
                  .getKvs()
                  .get(0)
                  .getModRevision();
          retry.endProposal("key", resumed);
          SyncProposal confirmed = retry.retryProposal("key", created, retryListener);
          assertArrayEquals(bytes("committed").getBytes(), confirmed.getContent());
          assertTrue(confirmed.getUpdateTime() > 0);
          io.etcd.jetcd.KeyValue persisted =
              client.getKVClient().get(proposalKey).get(5, TimeUnit.SECONDS).getKvs().get(0);
          assertEquals(2, persisted.getVersion());
          assertEquals(committedRevision, persisted.getModRevision());
          // Bounded waits use the same stored-result verification even without a local receipt.
          assertEquals(
              confirmed.getUpdateTime(),
              retry.awaitProposal("key", created, 1, TimeUnit.MILLISECONDS).getUpdateTime());
          original.close();
          original.close();
          assertTrue(retry.isHealthy());
          assertEquals(1, failures.get());
        } finally {
          retry.close();
        }
      } finally {
        original.close();
        waiter.shutdownNow();
        assertTrue(waiter.awaitTermination(5, TimeUnit.SECONDS));
      }
    }
  }

  private static VoteListener listener(AtomicInteger ended, AtomicInteger failed) {
    return new VoteListener() {
      public void receive(String key, SyncVote vote) {}

      public void end(String key) {
        ended.incrementAndGet();
      }

      public void failed(ProposalRetryException error) {
        failed.incrementAndGet();
      }
    };
  }

  @Test(timeout = 30000)
  public void clockSkewNeverReplacesAnUnfinishedRound() throws Exception {
    Client client = newClient();
    for (long offset : new long[] {-TimeUnit.DAYS.toMillis(1), TimeUnit.DAYS.toMillis(1)}) {
      String category = UUID.randomUUID().toString();
      ETCDSyncProtocolImpl protocol = new ETCDSyncProtocolImpl(category, newClient());
      try {
        SyncProposal original = new SyncProposal(1L, bytes("original").getBytes());
        original.setCreateTime(System.currentTimeMillis() + offset);
        ByteSequence path =
            bytes("/protocol/" + category + "/key/proposal_" + original.getCreateTime());
        client
            .getKVClient()
            .put(path, ByteSequence.from(JsonUtils.toJson(original)))
            .get(5, TimeUnit.SECONDS);
        VoteListener votes = listener(new AtomicInteger(), new AtomicInteger());
        assertFalse(
            protocol.startProposal(
                "key", new SyncProposal(2L, bytes("replacement").getBytes()), votes));
        SyncProposal resumed = protocol.retryProposal("key", original.getCreateTime(), votes);
        assertEquals(original.getCreateTime(), resumed.getCreateTime());
        assertArrayEquals(original.getContent(), resumed.getContent());
        assertEquals(
            1,
            client.getKVClient().get(path).get(5, TimeUnit.SECONDS).getKvs().get(0).getVersion());
      } finally {
        protocol.close();
      }
    }
  }

  @Test(timeout = 30000)
  public void closeFailsPendingWaitersAndReinitializationConfirmsTheOriginalRound()
      throws Exception {
    String category = UUID.randomUUID().toString();
    ETCDSyncProtocolImpl original = new ETCDSyncProtocolImpl(category, newClient());
    AtomicInteger ended = new AtomicInteger();
    AtomicInteger failed = new AtomicInteger();
    SyncProposal proposal = new SyncProposal(1L, bytes("original").getBytes());
    ExecutorService waiter = Executors.newSingleThreadExecutor();
    ETCDSyncProtocolImpl resumed = null;
    try {
      assertTrue(original.startProposal("key", proposal, listener(ended, failed)));
      CountDownLatch waiting = new CountDownLatch(1);
      Future<?> pending =
          waiter.submit(
              () -> {
                waiting.countDown();
                try {
                  original.awaitProposal("key", proposal.getCreateTime(), 20, TimeUnit.SECONDS);
                  fail("Closing a pending round must fail its waiter");
                } catch (ProposalRetryException expected) {
                  assertEquals(proposal.getCreateTime(), expected.getCreateTime());
                } catch (Exception error) {
                  throw new RuntimeException(error);
                }
              });
      assertTrue(waiting.await(5, TimeUnit.SECONDS));
      original.close();
      pending.get(5, TimeUnit.SECONDS);
      original.close();
      assertEquals(1, failed.get());
      assertEquals(0, ended.get());
      resumed = new ETCDSyncProtocolImpl(category, newClient());
      SyncProposal same =
          resumed.retryProposal(
              "key", proposal.getCreateTime(), listener(new AtomicInteger(), new AtomicInteger()));
      assertEquals(proposal.getCreateTime(), same.getCreateTime());
      resumed.endProposal("key", same);
      assertTrue(
          resumed
                  .awaitProposal("key", same.getCreateTime(), 1, TimeUnit.MILLISECONDS)
                  .getUpdateTime()
              > 0);
      assertEquals(1, failed.get());
      assertEquals(0, ended.get());
    } finally {
      original.close();
      if (resumed != null) resumed.close();
      waiter.shutdownNow();
      assertTrue(waiter.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test(timeout = 30000)
  public void concurrentFinalizersCommitOnlyOneDecision() throws Exception {
    String category = UUID.randomUUID().toString();
    Client client = newClient();
    ETCDSyncProtocolImpl first = new ETCDSyncProtocolImpl(category, newClient());
    ETCDSyncProtocolImpl second = new ETCDSyncProtocolImpl(category, newClient());
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      VoteListener votes = listener(new AtomicInteger(), new AtomicInteger());
      SyncProposal a = new SyncProposal(1L, bytes("a").getBytes());
      assertTrue(first.startProposal("key", a, votes));
      SyncProposal b = second.retryProposal("key", a.getCreateTime(), votes);
      b.setContent(bytes("b").getBytes());
      CountDownLatch start = new CountDownLatch(1);
      Future<?> one =
          pool.submit(
              () -> {
                start.await();
                first.endProposal("key", a);
                return null;
              });
      Future<?> two =
          pool.submit(
              () -> {
                start.await();
                second.endProposal("key", b);
                return null;
              });
      start.countDown();
      one.get(5, TimeUnit.SECONDS);
      two.get(5, TimeUnit.SECONDS);
      ByteSequence path = bytes("/protocol/" + category + "/key/proposal_" + a.getCreateTime());
      io.etcd.jetcd.KeyValue stored =
          client.getKVClient().get(path).get(5, TimeUnit.SECONDS).getKvs().get(0);
      assertEquals(2, stored.getVersion());
      assertArrayEquals(a.getContent(), b.getContent());
      first.endProposal("key", a);
      second.endProposal("key", b);
      assertEquals(
          stored.getModRevision(),
          client.getKVClient().get(path).get(5, TimeUnit.SECONDS).getKvs().get(0).getModRevision());
    } finally {
      first.close();
      second.close();
      pool.shutdownNow();
      assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  private static ByteSequence bytes(String value) {
    return ByteSequence.from(value, StandardCharsets.UTF_8);
  }

  private static Client withWatch(Client client, Watch watch) {
    return (Client)
        Proxy.newProxyInstance(
            Client.class.getClassLoader(),
            new Class<?>[] {Client.class},
            (proxy, method, args) -> {
              if (method.getName().equals("getWatchClient")) return watch;
              try {
                return method.invoke(client, args);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
            });
  }

  /** Real etcd traffic, with only watch registration deliberately held back. */
  private static final class DelayedWatch implements Watch {
    private final Watch delegate;
    private final List<Runnable> registrations = new ArrayList<>();
    private final String heldPrefix;

    private DelayedWatch(Watch delegate) {
      this(delegate, "");
    }

    private DelayedWatch(Watch delegate, String heldPrefix) {
      this.delegate = delegate;
      this.heldPrefix = heldPrefix;
    }

    @Override
    public Watcher watch(ByteSequence key, WatchOption option, Listener listener) {
      if (!key.toString(StandardCharsets.UTF_8).startsWith(heldPrefix)) {
        return delegate.watch(key, option, listener);
      }
      AtomicReference<Watcher> active = new AtomicReference<>();
      AtomicBoolean closed = new AtomicBoolean();
      registrations.add(
          () -> {
            if (closed.get()) return;
            Watcher watcher = delegate.watch(key, option, listener);
            active.set(watcher);
            if (closed.get()) watcher.close();
          });
      return new Watcher() {
        @Override
        public void close() {
          closed.set(true);
          if (active.get() != null) active.get().close();
        }

        @Override
        public void requestProgress() {
          if (active.get() != null) active.get().requestProgress();
        }
      };
    }

    private void activate() {
      registrations.forEach(Runnable::run);
      registrations.clear();
    }

    @Override
    public void requestProgress() {
      delegate.requestProgress();
    }

    @Override
    public void close() {
      delegate.close();
    }
  }
}
