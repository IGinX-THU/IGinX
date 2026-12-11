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

import cn.edu.tsinghua.iginx.engine.shared.RequestExecution;
import cn.edu.tsinghua.iginx.transform.exception.TransformException;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Cancellation belongs to one execution, never to a reusable scheduler thread. */
public final class TransformExecution {
  private static final ThreadLocal<TransformExecution> CURRENT = new ThreadLocal<>();
  private volatile String cancellation;
  private Object activeStage;
  private final Set<RequestExecution> sqlRequests =
      Collections.newSetFromMap(new ConcurrentHashMap<RequestExecution, Boolean>());

  void trackSql(RequestExecution request) {
    sqlRequests.add(request);
  }

  void untrackSql(RequestExecution request) {
    sqlRequests.remove(request);
  }

  private final Set<Runnable> cancellations = new HashSet<>();

  public synchronized CancellationLink onCancel(Runnable callback) {
    cancellations.add(callback);
    if (cancellation != null) callback.run();
    return new CancellationLink(callback);
  }

  public final class CancellationLink implements AutoCloseable {
    private final Runnable callback;

    private CancellationLink(Runnable callback) {
      this.callback = callback;
    }

    @Override
    public void close() {
      synchronized (TransformExecution.this) {
        cancellations.remove(callback);
      }
    }
  }

  public static TransformExecution current() {
    return CURRENT.get();
  }

  static void bind(TransformExecution execution) {
    CURRENT.set(execution);
  }

  static void clear() {
    CURRENT.remove();
  }

  public synchronized void cancel(String message) {
    if (cancellation != null) return;
    cancellation = message;
    for (Runnable callback : cancellations) callback.run();
  }

  synchronized Object beginStage() {
    activeStage = new Object();
    return activeStage;
  }

  synchronized void endStage(Object stage) {
    if (activeStage == stage) activeStage = null;
  }

  synchronized void timeout(Object stage, String message) {
    if (activeStage == stage) cancel(message);
  }

  public String getCancellation() {
    // Managed Python workers poll this accessor while their call is still running.
    for (RequestExecution request : sqlRequests) {
      String reason = request.getCancellation();
      if (reason != null) cancel(reason);
    }
    return cancellation;
  }

  public void check() throws TransformException {
    String message = getCancellation();
    if (message != null) throw new TransformException(message);
  }
}
