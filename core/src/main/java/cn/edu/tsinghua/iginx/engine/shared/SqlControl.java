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
package cn.edu.tsinghua.iginx.engine.shared;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.exception.UncheckedExecutionException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Only timed queries and Transform opt in. Ordinary statements retain their original execution
 * path.
 */
public final class SqlControl {
  private static final Logger LOGGER = LoggerFactory.getLogger(SqlControl.class);
  private static final ThreadLocal<SqlControl> CURRENT = new ThreadLocal<>();
  private static final AtomicInteger THREAD_IDS = new AtomicInteger();
  private static final ThreadFactory DAEMON =
      runnable -> {
        Thread thread =
            new Thread(runnable, "request-cancellation-" + THREAD_IDS.incrementAndGet());
        thread.setDaemon(true);
        return thread;
      };
  private static final ScheduledThreadPoolExecutor TIMER =
      new ScheduledThreadPoolExecutor(1, DAEMON);
  private static final ExecutorService CLEANUP = Executors.newCachedThreadPool(DAEMON);

  static {
    TIMER.setRemoveOnCancelPolicy(true);
  }

  private final long started = System.nanoTime();
  private final long budgetNanos;
  private final Set<CountDownLatch> waiters = new HashSet<>();
  private final Set<Registration> resources = new HashSet<>();
  private final ScheduledFuture<?> deadline;
  private volatile String cancellation;
  private int active;
  private boolean finished;

  public SqlControl() {
    this(0);
  }

  public SqlControl(long timeoutMillis) {
    budgetNanos =
        timeoutMillis <= 0 || timeoutMillis == Long.MAX_VALUE
            ? 0
            : TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
    deadline =
        budgetNanos == 0 ? null : TIMER.schedule(this::expire, budgetNanos, TimeUnit.NANOSECONDS);
  }

  public static Scope enter(RequestContext context) throws PhysicalException {
    SqlControl control = context == null ? null : context.getSqlControl();
    return control == null ? null : control.enter();
  }

  public static SqlControl current() {
    return CURRENT.get();
  }

  /** Stop evaluating a statement whose request was cancelled or timed out. */
  public static void checkCancelled() {
    SqlControl control = CURRENT.get();
    String reason = control == null ? null : control.getCancellation();
    if (reason != null) throw new UncheckedExecutionException(reason);
  }

  public String getCancellation() {
    if (cancellation == null && budgetNanos > 0 && System.nanoTime() - started >= budgetNanos) {
      synchronized (this) {
        if (!(finished && active == 0 && resources.isEmpty())) {
          cancel("SQL request timed out.");
        }
      }
    }
    return cancellation;
  }

  private synchronized void expire() {
    if (!(finished && active == 0 && resources.isEmpty())) cancel("SQL request timed out.");
  }

  public void check() throws PhysicalException {
    String reason = getCancellation();
    if (reason != null) throw new PhysicalException(reason);
  }

  /** Zero means unlimited; expired requests must first pass check(). */
  public long remainingMillis() {
    if (budgetNanos == 0) return 0;
    return Math.max(1, TimeUnit.NANOSECONDS.toMillis(budgetNanos - (System.nanoTime() - started)));
  }

  public synchronized void cancel(String reason) {
    if (cancellation != null) return;
    cancellation = reason;
    if (deadline != null) deadline.cancel(false);
    for (CountDownLatch latch : waiters) latch.countDown();
    for (Registration resource : new ArrayList<>(resources)) resource.dispatch();
    notifyAll();
  }

  /** Admission and cancellation are atomic. A queued task cannot start after cancellation. */
  public synchronized Scope enter() throws PhysicalException {
    check();
    active++;
    SqlControl previous = CURRENT.get();
    CURRENT.set(this);
    return new Scope(previous);
  }

  /** The owner releases this registration only after the physical resource has really closed. */
  public synchronized Registration register(Runnable cancellationAction) {
    Registration registration = new Registration(cancellationAction);
    resources.add(registration);
    if (getCancellation() != null) registration.dispatch();
    return registration;
  }

  public synchronized void finish() {
    finished = true;
    stopTimerIfDrained();
  }

  private void stopTimerIfDrained() {
    if (active == 0 && resources.isEmpty()) {
      if (finished && deadline != null) deadline.cancel(false);
      notifyAll();
    }
  }

  /** Wake waits on both manual cancellation and timeout, without polling the ordinary path. */
  public void await(CountDownLatch latch) throws PhysicalException, InterruptedException {
    await(latch, null);
  }

  /** Even when checking session validity, cancellation must wake the registered latch directly. */
  public void await(CountDownLatch latch, BooleanSupplier sessionClosed)
      throws PhysicalException, InterruptedException {
    synchronized (this) {
      check();
      waiters.add(latch);
    }
    try {
      if (sessionClosed == null && budgetNanos == 0) {
        latch.await();
      } else {
        while (true) {
          long remaining =
              budgetNanos == 0 ? Long.MAX_VALUE : budgetNanos - (System.nanoTime() - started);
          long wait =
              sessionClosed == null
                  ? remaining
                  : Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(100));
          if (latch.await(Math.max(0L, wait), TimeUnit.NANOSECONDS)) break;
          if (wait == remaining) {
            cancel("SQL request timed out.");
            break;
          }
          check();
          // Session lookups run outside the control lock, and never reset the SQL deadline.
          if (sessionClosed.getAsBoolean()) {
            cancel("Session has been closed");
            break;
          }
        }
      }
      check();
    } finally {
      synchronized (this) {
        waiters.remove(latch);
      }
    }
  }

  /** Give responsive drivers a bounded opportunity to finish cancellation. */
  public synchronized boolean awaitCleanup(long millis) {
    long start = System.nanoTime();
    while (hasPendingWork()) {
      long left = TimeUnit.MILLISECONDS.toNanos(millis) - (System.nanoTime() - start);
      if (left <= 0) return false;
      try {
        TimeUnit.NANOSECONDS.timedWait(this, left);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        return false;
      }
    }
    return true;
  }

  public synchronized boolean hasPendingWork() {
    return active != 0 || !resources.isEmpty();
  }

  public final class Scope implements AutoCloseable {
    private final SqlControl previous;
    private boolean closed;

    private Scope(SqlControl previous) {
      this.previous = previous;
    }

    @Override
    public void close() {
      synchronized (SqlControl.this) {
        if (closed) return;
        closed = true;
        if (previous == null) CURRENT.remove();
        else CURRENT.set(previous);
        active--;
        stopTimerIfDrained();
      }
    }
  }

  public final class Registration implements AutoCloseable {
    private final Runnable action;
    private boolean dispatched;

    private Registration(Runnable action) {
      this.action = action;
    }

    private void dispatch() {
      if (dispatched) return;
      dispatched = true;
      CLEANUP.execute(
          () -> {
            try {
              action.run();
            } catch (Throwable error) {
              LOGGER.warn("Request cancellation cleanup failed", error);
            }
          });
    }

    @Override
    public void close() {
      synchronized (SqlControl.this) {
        resources.remove(this);
        stopTimerIfDrained();
      }
    }
  }
}
