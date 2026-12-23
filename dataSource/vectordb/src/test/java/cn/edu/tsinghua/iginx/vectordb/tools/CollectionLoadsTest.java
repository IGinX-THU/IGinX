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
package cn.edu.tsinghua.iginx.vectordb.tools;

import static org.junit.Assert.*;

import io.milvus.grpc.LoadState;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;

public class CollectionLoadsTest {
  @Test(timeout = 10000)
  public void preloadAndConcurrentReadersShareOneLoad() throws Exception {
    AtomicInteger loads = new AtomicInteger();
    CountDownLatch loading = new CountDownLatch(1), ready = new CountDownLatch(1);
    ExecutorService queries = Executors.newFixedThreadPool(2);
    try (CollectionLoads coordinator =
        new CollectionLoads(
            (db, name, deadline) -> {
              loads.incrementAndGet();
              loading.countDown();
              ready.await();
            })) {
      coordinator.preload("db", "c");
      assertTrue(loading.await(3, TimeUnit.SECONDS));
      CountDownLatch waiting = new CountDownLatch(2);
      Callable<Void> read =
          () -> {
            waiting.countDown();
            coordinator.await("db", "c");
            return null;
          };
      Future<Void> first = queries.submit(read);
      Future<Void> other = queries.submit(read);
      assertTrue(waiting.await(2, TimeUnit.SECONDS));
      // Wait for both reader tasks to attach to the same pending generation.
      long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
      while (coordinator.waiters("db", "c") < 2 && System.nanoTime() < until) Thread.yield();
      assertEquals(2, coordinator.waiters("db", "c"));
      first.cancel(true);
      ready.countDown();
      other.get(2, TimeUnit.SECONDS);
      assertEquals(1, loads.get());
    } finally {
      ready.countDown();
      queries.shutdownNow();
    }
  }

  @Test(timeout = 10000)
  public void failedFlightIsSharedOnlyWhilePendingAndNeverResubmittedByWaiter() throws Exception {
    AtomicInteger attempts = new AtomicInteger();
    try (CollectionLoads c =
        new CollectionLoads(
            (db, name, deadline) -> {
              if (attempts.incrementAndGet() == 1) throw new TimeoutException("not ready");
            })) {
      try {
        c.await("db", "c");
        fail("expected timeout");
      } catch (ExecutionException ex) {
        assertTrue(ex.getCause() instanceof TimeoutException);
      }
      assertEquals(1, attempts.get());
      c.await("db", "c");
      assertEquals(2, attempts.get());
    }
  }

  @Test(timeout = 10000)
  public void hotReadsWarmInBackgroundAndDropInvalidates() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    CountDownLatch warmed = new CountDownLatch(1);
    try (CollectionLoads c =
        new CollectionLoads(
            (db, name, deadline) -> {
              if (calls.incrementAndGet() == 3) warmed.countDown();
            })) {
      c.await("db", "c");
      c.await("db", "c");
      c.warmHot();
      assertTrue(warmed.await(3, TimeUnit.SECONDS));
      c.invalidate("db", "c");
      c.warmHot();
      assertEquals(3, calls.get());
    }
  }

  @Test(timeout = 10000)
  public void closingCancelsPendingLoadAndDatabaseNamesAreIndependent() throws Exception {
    CountDownLatch blocked = new CountDownLatch(1), stopped = new CountDownLatch(1);
    try (CollectionLoads c =
        new CollectionLoads(
            (db, name, deadline) -> {
              if ("one".equals(db)) {
                blocked.countDown();
                try {
                  new CountDownLatch(1).await();
                } finally {
                  stopped.countDown();
                }
              }
            })) {
      c.preload("one", "c");
      assertTrue(blocked.await(3, TimeUnit.SECONDS));
      c.await("two", "c");
    }
    assertTrue(stopped.await(3, TimeUnit.SECONDS));
  }

  @Test(timeout = 5000)
  public void realStatesDistinguishLoadingFromReleaseAndAbsence() throws Exception {
    Queue<LoadState> states =
        new ArrayDeque<>(
            Arrays.asList(
                LoadState.LoadStateLoading,
                LoadState.LoadStateLoading,
                LoadState.LoadStateNotLoad,
                LoadState.LoadStateLoading,
                LoadState.LoadStateLoaded));
    AtomicInteger loads = new AtomicInteger();
    MilvusLoadClient.awaitState(states::remove, loads::incrementAndGet, CollectionLoads.deadline());
    assertEquals(1, loads.get());
    assertTrue(states.isEmpty());
    try {
      MilvusLoadClient.awaitState(
          () -> LoadState.LoadStateNotExist, loads::incrementAndGet, CollectionLoads.deadline());
      fail("a missing collection cannot be empty data");
    } catch (IllegalStateException expected) {
      assertEquals(1, loads.get());
    }
  }

  @Test(timeout = 5000)
  public void submittedLoadIsNotRepeatedOnTimeoutOrOnStatusError() throws Exception {
    AtomicInteger loads = new AtomicInteger();
    try {
      MilvusLoadClient.awaitState(
          () -> LoadState.LoadStateNotLoad,
          loads::incrementAndGet,
          System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(400));
      fail("expected timeout");
    } catch (TimeoutException expected) {
      assertEquals(1, loads.get());
    }
    try {
      MilvusLoadClient.awaitState(
          () -> {
            throw new IllegalArgumentException("RPC");
          },
          loads::incrementAndGet,
          CollectionLoads.deadline());
      fail("expected RPC failure");
    } catch (IllegalArgumentException expected) {
      assertEquals(1, loads.get());
    }
  }

  @Test(timeout = 5000)
  public void recreatingCollectionWithSameNameInvalidatesQuery() throws Exception {
    AtomicInteger id = new AtomicInteger(41);
    try (CollectionLoads c =
        new CollectionLoads(
            new CollectionLoads.Loader() {
              @Override
              public long id(String db, String name, long deadline) {
                return id.get();
              }

              @Override
              public void load(String db, String name, long deadline) {}
            })) {
      CollectionLoads.Target first = c.pin("db", "a", CollectionLoads.deadline());
      id.incrementAndGet();
      CollectionLoads.Target second = c.pin("db", "a", CollectionLoads.deadline());
      assertNotEquals(first, second);
      try {
        c.verify(first);
        fail("unexpected success after re-creation");
      } catch (IllegalStateException expected) {
        assertTrue(expected.getMessage().contains("db.a"));
      }
      c.verify(second);
    }
  }
}
