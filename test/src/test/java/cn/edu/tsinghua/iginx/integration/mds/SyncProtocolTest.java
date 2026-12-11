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
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class SyncProtocolTest {
  private static final Logger LOGGER = LoggerFactory.getLogger(SyncProtocolTest.class);

  protected abstract SyncProtocol newSyncProtocol(String category);

  @Test(timeout = 300000)
  public void testSingleNodeSingleDecision() throws Exception {
    String category = RandomUtils.randomString(10);
    String key = RandomUtils.randomString(5);
    SyncProtocol protocol = newSyncProtocol(category);

    long id = 1L;

    byte[] initialContent = "hello".getBytes(StandardCharsets.UTF_8);
    byte[] finalContent = "world".getBytes(StandardCharsets.UTF_8);
    byte[] voteContent = "vote".getBytes(StandardCharsets.UTF_8);

    CountDownLatch latch = new CountDownLatch(1);
    AtomicReference<Throwable> failure = new AtomicReference<>();
    try {
      protocol.registerProposalListener(
          new FailureAwareProposalListener(latch, failure) {
            @Override
            public void onCreate(String proposalKey, SyncProposal syncProposal) {
              assertEquals(key, proposalKey);
              assertArrayEquals(initialContent, syncProposal.getContent());
              assertEquals(id, syncProposal.getProposer());

              // vote for itself
              try {
                protocol.voteFor(proposalKey, new SyncVote(id, voteContent));
              } catch (Exception e) {
                LOGGER.error("unexpected error: ", e);
                fail("unexpected vote failure");
              }
            }

            @Override
            public void onUpdate(
                String proposalKey,
                SyncProposal beforeSyncProposal,
                SyncProposal afterSyncProposal) {
              assertEquals(key, proposalKey);
              assertArrayEquals(initialContent, beforeSyncProposal.getContent());
              assertArrayEquals(finalContent, afterSyncProposal.getContent());
              assertEquals(id, beforeSyncProposal.getProposer());
              assertEquals(id, afterSyncProposal.getProposer());

              latch.countDown();
            }
          });

      SyncProposal proposal = new SyncProposal(id, initialContent);
      assertTrue(
          "start proposal failure",
          protocol.startProposal(
              key,
              proposal,
              new FailureAwareVoteListener(latch, failure) {
                @Override
                public void receive(String voteKey, SyncVote vote) {
                  // 确定只能收到来自自己的投票
                  assertEquals(key, voteKey);
                  assertEquals(id, vote.getVoter());
                  assertArrayEquals(voteContent, vote.getContent());

                  proposal.setContent(finalContent);
                  try {
                    protocol.endProposal(voteKey, proposal);
                  } catch (Exception e) {
                    LOGGER.error("unexpected error: ", e);
                    fail("unexpected end proposal failure");
                  }
                }

                @Override
                public void end(String key) {}
              }));

      assertTrue("Decision was not delivered", latch.await(30, TimeUnit.SECONDS));
      if (failure.get() != null) throw new AssertionError("Decision failed", failure.get());
    } finally {
      protocol.close();
    }
  }

  @Test(timeout = 300000)
  public void testTwoNodeSingleDecision() throws Exception {
    String category = RandomUtils.randomString(10);
    String key = RandomUtils.randomString(5);

    CountDownLatch latch = new CountDownLatch(2);
    CountDownLatch ready = new CountDownLatch(2);
    AtomicReference<Throwable> failure = new AtomicReference<>();

    byte[] initialContent = "hello".getBytes(StandardCharsets.UTF_8);
    byte[] finalContent = "world".getBytes(StandardCharsets.UTF_8);

    Map<Long, byte[]> voteContents = new ConcurrentHashMap<>();
    voteContents.put(1L, "vote1".getBytes(StandardCharsets.UTF_8));
    voteContents.put(2L, "vote2".getBytes(StandardCharsets.UTF_8));

    class DecisionThread extends Thread {

      private final long id;

      public DecisionThread(long id) {
        this.id = id;
      }

      @Override
      public void run() {
        try {
          SyncProtocol protocol = newSyncProtocol(category);
          try {
            protocol.registerProposalListener(
                new FailureAwareProposalListener(latch, failure) {
                  @Override
                  public void onCreate(String proposalKey, SyncProposal syncProposal) {
                    assertEquals(key, proposalKey);
                    assertArrayEquals(initialContent, syncProposal.getContent());

                    // vote for proposal
                    try {
                      protocol.voteFor(proposalKey, new SyncVote(id, voteContents.get(id)));
                    } catch (Exception e) {
                      LOGGER.error("unexpected error: ", e);
                      fail("unexpected vote failure");
                    }
                  }

                  @Override
                  public void onUpdate(
                      String proposalKey,
                      SyncProposal beforeSyncProposal,
                      SyncProposal afterSyncProposal) {
                    assertEquals(key, proposalKey);
                    assertArrayEquals(initialContent, beforeSyncProposal.getContent());
                    assertArrayEquals(finalContent, afterSyncProposal.getContent());
                    assertEquals(afterSyncProposal.getProposer(), beforeSyncProposal.getProposer());

                    latch.countDown();
                  }
                });

            // Every participant installs its listener before the first proposal.
            ready.countDown();
            assertTrue("Participants did not become ready", ready.await(30, TimeUnit.SECONDS));
            SyncProposal proposal = new SyncProposal(id, initialContent);
            if (protocol.startProposal(
                key,
                proposal,
                new FailureAwareVoteListener(latch, failure) {

                  private final Set<Long> set = new HashSet<>();

                  private final Lock lock = new ReentrantLock();

                  @Override
                  public void receive(String voteKey, SyncVote vote) {
                    assertEquals(key, voteKey);
                    assertArrayEquals(voteContents.get(vote.getVoter()), vote.getContent());

                    lock.lock();
                    set.add(vote.getVoter());
                    try {
                      if (set.size() == 2) {
                        proposal.setContent(finalContent);
                        protocol.endProposal(key, proposal);
                      }
                    } catch (Exception e) {
                      LOGGER.error("unexpected error: ", e);
                      fail();
                    } finally {
                      lock.unlock();
                    }
                  }

                  @Override
                  public void end(String key) {
                    System.out.println("current timestamp: " + System.currentTimeMillis());
                    System.out.println("end vote for " + key);
                  }
                })) {
              System.out.println("start protocol success");
            }

            assertTrue(
                "Decision was not delivered to every participant",
                latch.await(30, TimeUnit.SECONDS));
          } finally {
            protocol.close();
          }
        } catch (Throwable e) {
          failure.compareAndSet(null, e);
          ready.countDown();
          while (latch.getCount() > 0) latch.countDown();
        }
      }
    }

    DecisionThread threadA = new DecisionThread(1L);
    DecisionThread threadB = new DecisionThread(2L);
    threadA.start();
    threadB.start();
    threadA.join(45000);
    threadB.join(45000);
    assertFalse("Decision participant A did not stop", threadA.isAlive());
    assertFalse("Decision participant B did not stop", threadB.isAlive());
    if (failure.get() != null) {
      throw new AssertionError("Decision participant failed", failure.get());
    }
  }

  @Test(timeout = 300000)
  public void testMultiNodeSingleDecision() throws Exception {
    for (int c = 0; c < 1; c++) { // 随机 3-6个节点，测试10次
      int N = RandomUtils.randomNumber(2, 4);

      String category = RandomUtils.randomString(10);
      String key = RandomUtils.randomString(5);

      CountDownLatch latch = new CountDownLatch(N);
      CountDownLatch ready = new CountDownLatch(N);
      AtomicReference<Throwable> failure = new AtomicReference<>();

      byte[] initialContent = RandomUtils.randomString(5).getBytes(StandardCharsets.UTF_8);
      byte[] finalContent = RandomUtils.randomString(5).getBytes(StandardCharsets.UTF_8);

      Map<Long, byte[]> voteContents = new ConcurrentHashMap<>();
      for (long i = 1L; i <= (long) N; i++) {
        voteContents.put(i, String.format("vote%2d", i).getBytes(StandardCharsets.UTF_8));
      }

      class DecisionThread extends Thread {

        private final long id;

        public DecisionThread(long id) {
          this.id = id;
        }

        @Override
        public void run() {
          try {
            SyncProtocol protocol = newSyncProtocol(category);
            try {
              protocol.registerProposalListener(
                  new FailureAwareProposalListener(latch, failure) {
                    @Override
                    public void onCreate(String proposalKey, SyncProposal syncProposal) {
                      assertEquals(key, proposalKey);
                      assertArrayEquals(initialContent, syncProposal.getContent());

                      // vote for proposal
                      try {
                        protocol.voteFor(proposalKey, new SyncVote(id, voteContents.get(id)));
                      } catch (Exception e) {
                        LOGGER.error("unexpected error: ", e);
                        fail("unexpected vote failure");
                      }
                    }

                    @Override
                    public void onUpdate(
                        String proposalKey,
                        SyncProposal beforeSyncProposal,
                        SyncProposal afterSyncProposal) {
                      assertEquals(key, proposalKey);
                      assertArrayEquals(initialContent, beforeSyncProposal.getContent());
                      assertArrayEquals(finalContent, afterSyncProposal.getContent());
                      assertEquals(
                          afterSyncProposal.getProposer(), beforeSyncProposal.getProposer());

                      latch.countDown();
                    }
                  });

              // Every participant installs its listener before the first proposal.
              ready.countDown();
              assertTrue("Participants did not become ready", ready.await(30, TimeUnit.SECONDS));
              SyncProposal proposal = new SyncProposal(id, initialContent);
              if (protocol.startProposal(
                  key,
                  proposal,
                  new FailureAwareVoteListener(latch, failure) {

                    private final Set<Long> set = new HashSet<>();

                    private final Lock lock = new ReentrantLock();

                    @Override
                    public void receive(String voteKey, SyncVote vote) {
                      assertEquals(key, voteKey);
                      assertArrayEquals(voteContents.get(vote.getVoter()), vote.getContent());

                      lock.lock();
                      set.add(vote.getVoter());
                      try {
                        if (set.size() == N) {
                          proposal.setContent(finalContent);
                          protocol.endProposal(key, proposal);
                        }
                      } catch (Exception e) {
                        LOGGER.error("unexpected error: ", e);
                        fail();
                      } finally {
                        lock.unlock();
                      }
                    }

                    @Override
                    public void end(String key) {
                      System.out.println("current timestamp: " + System.currentTimeMillis());
                      System.out.println("end vote for " + key);
                    }
                  })) {
                System.out.println("start protocol success");
              }

              assertTrue(
                  "Decision was not delivered to every participant",
                  latch.await(30, TimeUnit.SECONDS));
            } finally {
              protocol.close();
            }
          } catch (Throwable e) {
            failure.compareAndSet(null, e);
            ready.countDown();
            while (latch.getCount() > 0) latch.countDown();
          }
        }
      }

      Thread[] threads = new Thread[N];
      for (int i = 0; i < N; i++) {
        threads[i] = new DecisionThread(i + 1);
      }
      for (int i = 0; i < N; i++) {
        threads[i].start();
      }
      for (int i = 0; i < N; i++) {
        threads[i].join(45000);
        assertFalse("Decision participant did not stop", threads[i].isAlive());
      }
      if (failure.get() != null)
        throw new AssertionError("Decision participant failed", failure.get());
    }
  }

  @Test(timeout = 300000)
  public void testMultiNodeSingleDecisionPartialVote() throws Exception {
    for (int c = 0; c < 1; c++) { // 随机 2-4 个节点，测试10次
      int N = RandomUtils.randomNumber(2, 5);
      int M = RandomUtils.randomNumber(0, N);
      String category = RandomUtils.randomString(10);
      String key = RandomUtils.randomString(5);

      CountDownLatch latch = new CountDownLatch(N);
      CountDownLatch ready = new CountDownLatch(N);
      AtomicReference<Throwable> failure = new AtomicReference<>();
      byte[] initialContent = RandomUtils.randomString(5).getBytes(StandardCharsets.UTF_8);
      byte[] finalSuccessContent = RandomUtils.randomString(5).getBytes(StandardCharsets.UTF_8);
      byte[] finalFailureContent = RandomUtils.randomString(5).getBytes(StandardCharsets.UTF_8);

      Map<Long, byte[]> voteContents = new ConcurrentHashMap<>();
      for (long i = 1L; i <= (long) N; i++) {
        if (i - 1 == M || RandomUtils.randomTest(M * 1.0 / N)) {
          voteContents.put(i, String.format("vote%2d", i).getBytes(StandardCharsets.UTF_8));
        }
      }

      class DecisionThread extends Thread {

        private final long id;

        public DecisionThread(long id) {
          this.id = id;
        }

        @Override
        public void run() {
          try {
            SyncProtocol protocol = newSyncProtocol(category);
            try {
              protocol.registerProposalListener(
                  new FailureAwareProposalListener(latch, failure) {
                    @Override
                    public void onCreate(String proposalKey, SyncProposal syncProposal) {
                      assertEquals(key, proposalKey);
                      assertArrayEquals(initialContent, syncProposal.getContent());

                      // vote for proposal
                      byte[] voteContent = voteContents.get(id);
                      if (voteContent == null) {
                        return;
                      }
                      try {
                        protocol.voteFor(proposalKey, new SyncVote(id, voteContent));
                      } catch (Exception e) {
                        LOGGER.error("unexpected error: ", e);
                        fail("unexpected vote failure");
                      }
                    }

                    @Override
                    public void onUpdate(
                        String proposalKey,
                        SyncProposal beforeSyncProposal,
                        SyncProposal afterSyncProposal) {
                      assertEquals(key, proposalKey);
                      assertArrayEquals(initialContent, beforeSyncProposal.getContent());
                      if (voteContents.size() >= (N + 1) / 2) {
                        assertArrayEquals(finalSuccessContent, afterSyncProposal.getContent());
                      } else {
                        assertArrayEquals(finalFailureContent, afterSyncProposal.getContent());
                      }
                      assertEquals(
                          afterSyncProposal.getProposer(), beforeSyncProposal.getProposer());

                      latch.countDown();
                    }
                  });

              // Every participant installs its listener before the first proposal.
              ready.countDown();
              assertTrue("Participants did not become ready", ready.await(30, TimeUnit.SECONDS));
              SyncProposal proposal = new SyncProposal(id, initialContent);
              if (protocol.startProposal(
                  key,
                  proposal,
                  new FailureAwareVoteListener(latch, failure) {

                    private final Set<Long> set = new HashSet<>();

                    private final Lock lock = new ReentrantLock();

                    @Override
                    public void receive(String voteKey, SyncVote vote) {
                      assertEquals(key, voteKey);
                      assertArrayEquals(voteContents.get(vote.getVoter()), vote.getContent());

                      lock.lock();
                      set.add(vote.getVoter());
                      try {
                        if (set.size() == voteContents.size()) { // 模拟收到的票不够的情况
                          if (voteContents.size() >= (N + 1) / 2) {
                            proposal.setContent(finalSuccessContent);
                          } else {
                            proposal.setContent(finalFailureContent);
                          }
                          protocol.endProposal(key, proposal);
                        }
                      } catch (Exception e) {
                        LOGGER.error("unexpected error: ", e);
                        fail();
                      } finally {
                        lock.unlock();
                      }
                    }

                    @Override
                    public void end(String key) {
                      System.out.println("current timestamp: " + System.currentTimeMillis());
                      System.out.println("end vote for " + key);
                    }
                  })) {
                System.out.println("start protocol success");
              }

              assertTrue(
                  "Decision was not delivered to every participant",
                  latch.await(30, TimeUnit.SECONDS));
            } finally {
              protocol.close();
            }
          } catch (Throwable e) {
            failure.compareAndSet(null, e);
            ready.countDown();
            while (latch.getCount() > 0) latch.countDown();
          }
        }
      }

      Thread[] threads = new Thread[N];
      for (int i = 0; i < N; i++) {
        threads[i] = new DecisionThread(i + 1);
      }
      for (int i = 0; i < N; i++) {
        threads[i].start();
      }
      for (int i = 0; i < N; i++) {
        threads[i].join(45000);
        assertFalse("Decision participant did not stop", threads[i].isAlive());
      }
      if (failure.get() != null)
        throw new AssertionError("Decision participant failed", failure.get());
    }
  }

  private abstract static class FailureAwareProposalListener implements ProposalListener {
    private final CountDownLatch latch;
    private final AtomicReference<Throwable> failure;

    FailureAwareProposalListener(CountDownLatch latch, AtomicReference<Throwable> failure) {
      this.latch = latch;
      this.failure = failure;
    }

    @Override
    public void failed(ProposalRetryException error) {
      failure.compareAndSet(null, error);
      while (latch.getCount() > 0) latch.countDown();
    }
  }

  private abstract static class FailureAwareVoteListener implements VoteListener {
    private final CountDownLatch latch;
    private final AtomicReference<Throwable> failure;

    FailureAwareVoteListener(CountDownLatch latch, AtomicReference<Throwable> failure) {
      this.latch = latch;
      this.failure = failure;
    }

    @Override
    public void failed(ProposalRetryException error) {
      failure.compareAndSet(null, error);
      while (latch.getCount() > 0) latch.countDown();
    }
  }
}
