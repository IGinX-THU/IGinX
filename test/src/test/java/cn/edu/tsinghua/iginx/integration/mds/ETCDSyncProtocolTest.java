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

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.metadata.sync.proposal.ProposalListener;
import cn.edu.tsinghua.iginx.metadata.sync.proposal.SyncProposal;
import cn.edu.tsinghua.iginx.metadata.sync.proposal.SyncVote;
import cn.edu.tsinghua.iginx.metadata.sync.proposal.VoteListener;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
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

  @AfterEach
  public void closeClients() {
    clients.forEach(Client::close);
  }

  @Override
  protected SyncProtocol newSyncProtocol(String category) {
    return new ETCDSyncProtocolImpl(category, newClient());
  }

  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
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

  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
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

    private DelayedWatch(Watch delegate) {
      this.delegate = delegate;
    }

    @Override
    public Watcher watch(ByteSequence key, WatchOption option, Listener listener) {
      AtomicReference<Watcher> active = new AtomicReference<>();
      registrations.add(() -> active.set(delegate.watch(key, option, listener)));
      return new Watcher() {
        @Override
        public void close() {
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
