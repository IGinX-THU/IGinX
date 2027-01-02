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
package cn.edu.tsinghua.iginx.filesystem.service.rpc.client.pool;

import org.apache.commons.pool2.ObjectPool;
import org.apache.thrift.transport.TTransport;

/**
 * A pooled connection. It goes back to the pool only after {@link #complete()} said that the
 * exchange on it was read to the end; any other way out of the borrower, an {@link Error} included,
 * drops the connection, because the unread rest of a response would be taken for the answer to the
 * next request.
 */
public class PooledTTransport extends ForwardTTransport {

  final ObjectPool<PooledTTransport> source;

  private boolean complete;

  // exchanges that this connection has carried to the end
  private int exchanges;

  PooledTTransport(TTransport transport, ObjectPool<PooledTTransport> source) {
    super(transport);
    this.source = source;
  }

  /** The request was sent and its response read to the end: the connection may be reused. */
  public void complete() {
    complete = true;
    exchanges++;
  }

  /**
   * Whether the connection has waited in the pool since an earlier exchange. Its peer may have
   * gone, or come back as another process, since then: that only shows at the next exchange.
   */
  public boolean hasBeenIdle() {
    return exchanges > 0;
  }

  /** Ends the borrow: back to the pool if the exchange completed, dropped otherwise. */
  @Override
  public void close() {
    boolean reusable = complete && isOpen();
    complete = false;
    try {
      if (reusable) {
        source.returnObject(this);
      } else {
        // invalidating, unlike closing the socket alone, also gives the pool its slot back
        source.invalidateObject(this);
      }
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  /** Closes the connection itself; only the pool calls this. */
  void destroy() {
    super.close();
  }
}
