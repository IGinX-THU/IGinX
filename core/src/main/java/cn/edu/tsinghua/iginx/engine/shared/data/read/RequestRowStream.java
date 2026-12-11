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
package cn.edu.tsinghua.iginx.engine.shared.data.read;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.RequestExecution;

/** Enforces the same request budget during lazy reads and serializes close with active reads. */
public final class RequestRowStream implements RowStream {
  private final RowStream delegate;
  private final RequestContext context;
  private final RequestExecution execution;
  private final RequestExecution.Registration registration;
  private boolean closed;

  private RequestRowStream(RowStream delegate, RequestContext context) {
    this.delegate = delegate;
    this.context = context;
    execution = context.getExecution();
    // Synchronization also prevents cancellation from closing before registration is assigned.
    synchronized (this) {
      registration =
          execution.register(
              () -> {
                try {
                  close();
                } catch (PhysicalException error) {
                  throw new IllegalStateException(error);
                }
              });
    }
  }

  public static RowStream wrap(RowStream stream, RequestContext context) {
    if (stream == null
        || (stream instanceof RequestRowStream
            && ((RequestRowStream) stream).execution == context.getExecution())) return stream;
    return new RequestRowStream(stream, context);
  }

  @Override
  public synchronized Header getHeader() throws PhysicalException {
    try (RequestExecution.Scope ignored = execution.enter()) {
      Header result = delegate.getHeader();
      execution.check();
      return result;
    }
  }

  @Override
  public synchronized boolean hasNext() throws PhysicalException {
    try (RequestExecution.Scope ignored = execution.enter()) {
      if (closed) return false;
      boolean result = delegate.hasNext();
      execution.check();
      return result;
    }
  }

  @Override
  public synchronized Row next() throws PhysicalException {
    try (RequestExecution.Scope ignored = execution.enter()) {
      if (closed) throw new PhysicalException("SQL result is closed.");
      Row result = delegate.next();
      execution.check();
      return result;
    }
  }

  @Override
  public synchronized void close() throws PhysicalException {
    if (closed) return;
    closed = true;
    try {
      delegate.close();
    } finally {
      registration.close();
    }
  }

  @Override
  public RequestContext getContext() {
    return context;
  }
}
