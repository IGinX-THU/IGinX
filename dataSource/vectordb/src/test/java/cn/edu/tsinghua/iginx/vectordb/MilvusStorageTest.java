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
package cn.edu.tsinghua.iginx.vectordb;

import static org.junit.Assert.*;

import java.util.*;
import java.util.concurrent.*;
import org.junit.Test;

public class MilvusStorageTest {
  @Test(timeout = 5000)
  public void rejectsPartialProjectionAndCancelsRemainingTasks() throws Exception {
    CountDownLatch started = new CountDownLatch(1), stopped = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(3);
    try {
      List<Callable<List<String>>> jobs =
          Arrays.asList(
              () -> Collections.singletonList("a"),
              () -> {
                started.await();
                throw new IllegalStateException("missing b");
              },
              () -> {
                started.countDown();
                try {
                  new CountDownLatch(1).await();
                  return Collections.emptyList();
                } finally {
                  stopped.countDown();
                }
              });
      try {
        MilvusStorage.gather(jobs, executor);
        fail("partial result returned");
      } catch (ExecutionException ex) {
        assertEquals("missing b", ex.getCause().getMessage());
      }
      assertTrue(stopped.await(2, TimeUnit.SECONDS));
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void emptyPlanAndCompletePlan() throws Exception {
    assertTrue(MilvusStorage.gather(Collections.emptyList(), Runnable::run).isEmpty());
    assertEquals(
        Arrays.asList("a", "b"),
        MilvusStorage.gather(
            Arrays.asList(
                () -> Collections.singletonList("a"), () -> Collections.singletonList("b")),
            Runnable::run));
  }
}
