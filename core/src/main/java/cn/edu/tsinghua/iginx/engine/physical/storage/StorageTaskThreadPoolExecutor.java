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
package cn.edu.tsinghua.iginx.engine.physical.storage;

import cn.edu.tsinghua.iginx.engine.physical.AbstractTaskThreadPoolExecutor;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

public class StorageTaskThreadPoolExecutor extends AbstractTaskThreadPoolExecutor {

  /** Preserve the logical request identity when a scan fans out to several storage tasks. */
  public static final class Request extends FutureTask<Void> {
    public final long sessionId;
    public final long requestId;

    public Request(RequestContext context, Runnable operation) {
      super(operation, null);
      sessionId = context.getSessionId();
      requestId = context.getId();
    }
  }

  public StorageTaskThreadPoolExecutor(
      int corePoolSize,
      int maximumPoolSize,
      long keepAliveTime,
      TimeUnit unit,
      BlockingQueue<Runnable> queue) {
    super(corePoolSize, maximumPoolSize, keepAliveTime, unit, queue);
  }
}
