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
package cn.edu.tsinghua.iginx.engine.physical;

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.shared.function.manager.ThreadInterpreterManager;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import pemja.core.PythonInterpreterConfig;

public class AbstractTaskThreadPoolExecutorTest {

  @AfterEach
  public void tearDown() {
    ThreadInterpreterManager.cleanupInterpreter();
  }

  @Test
  public void shutdownIdlePoolDoesNotCleanUpCallerThreadInterpreter() throws Exception {
    PythonInterpreterConfig config = PythonInterpreterConfig.newBuilder().build();
    List<Thread> cleanedThreads = new CopyOnWriteArrayList<>();
    AbstractTaskThreadPoolExecutor pool =
        new AbstractTaskThreadPoolExecutor(1, config) {
          @Override
          protected void cleanupThreadInterpreter() {
            cleanedThreads.add(Thread.currentThread());
            super.cleanupThreadInterpreter();
          }
        };

    ThreadInterpreterManager.setConfig(config);
    assertTrue(ThreadInterpreterManager.isConfigSet());

    pool.shutdown();
    assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));

    assertFalse(
        cleanedThreads.contains(Thread.currentThread()),
        "Pool shutdown must not clean up the caller thread's interpreter");
    assertTrue(
        ThreadInterpreterManager.isConfigSet(),
        "Caller thread ThreadLocal config should remain intact");
  }

  @Test
  public void workerThreadCleansUpItsOwnInterpreterOnExitWithoutTouchingCaller() throws Exception {
    PythonInterpreterConfig config = PythonInterpreterConfig.newBuilder().build();
    List<Thread> cleanedThreads = new CopyOnWriteArrayList<>();
    CountDownLatch cleanupDone = new CountDownLatch(1);
    AbstractTaskThreadPoolExecutor pool =
        new AbstractTaskThreadPoolExecutor(1, config) {
          @Override
          protected void cleanupThreadInterpreter() {
            cleanedThreads.add(Thread.currentThread());
            super.cleanupThreadInterpreter();
            cleanupDone.countDown();
          }
        };

    AtomicReference<Thread> workerThread = new AtomicReference<>();
    AtomicBoolean workerHadConfig = new AtomicBoolean(false);
    pool.submit(
            () -> {
              workerThread.set(Thread.currentThread());
              workerHadConfig.set(ThreadInterpreterManager.isConfigSet());
            })
        .get(5, TimeUnit.SECONDS);

    ThreadInterpreterManager.setConfig(config);
    pool.shutdown();
    assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
    assertTrue(cleanupDone.await(5, TimeUnit.SECONDS));

    assertTrue(workerHadConfig.get());
    assertNotNull(workerThread.get());
    assertNotEquals(Thread.currentThread(), workerThread.get());
    assertTrue(
        cleanedThreads.contains(workerThread.get()),
        "Worker thread must clean up its own interpreter on exit");
    assertFalse(
        cleanedThreads.contains(Thread.currentThread()),
        "Caller thread must not be cleaned up by pool shutdown");
    assertTrue(ThreadInterpreterManager.isConfigSet());
  }

  @Test
  public void cleanupInterpreterRemovesThreadLocalState() {
    PythonInterpreterConfig config = PythonInterpreterConfig.newBuilder().build();
    ThreadInterpreterManager.setConfig(config);
    assertTrue(ThreadInterpreterManager.isConfigSet());
    assertFalse(ThreadInterpreterManager.isInterpreterSet());

    ThreadInterpreterManager.cleanupInterpreter();
    assertFalse(ThreadInterpreterManager.isConfigSet());
    assertFalse(ThreadInterpreterManager.isInterpreterSet());
  }
}
