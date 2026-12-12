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
package cn.edu.tsinghua.iginx.transform.exec;

import java.util.concurrent.TimeUnit;

/** Monotonic elapsed-time comparisons avoid overflow from adding a deadline to nanoTime. */
public final class ExecutionBudget {
  private final long started = System.nanoTime();
  private final long limitNanos;

  public ExecutionBudget(long timeoutMillis) {
    limitNanos =
        timeoutMillis > 0 && timeoutMillis < Long.MAX_VALUE
            ? TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
            : 0;
  }

  public boolean expired() {
    return limitNanos > 0 && System.nanoTime() - started >= limitNanos;
  }

  public long remainingNanos() {
    return limitNanos == 0 ? 0 : limitNanos - (System.nanoTime() - started);
  }

  public long remainingMillis() {
    if (limitNanos == 0) return 0;
    long remaining = remainingNanos();
    return remaining <= 0 ? 1 : Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining));
  }
}
