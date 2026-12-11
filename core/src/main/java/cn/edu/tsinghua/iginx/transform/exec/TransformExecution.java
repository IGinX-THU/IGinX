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

import cn.edu.tsinghua.iginx.transform.exception.TransformException;

/** Cancellation belongs to one execution, never to a reusable scheduler thread. */
public final class TransformExecution {
  private static final ThreadLocal<TransformExecution> CURRENT = new ThreadLocal<>();
  private volatile String cancellation;
  private Object activeStage;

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
    if (cancellation == null) cancellation = message;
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
    return cancellation;
  }

  public void check() throws TransformException {
    String message = cancellation;
    if (message != null) throw new TransformException(message);
  }
}
