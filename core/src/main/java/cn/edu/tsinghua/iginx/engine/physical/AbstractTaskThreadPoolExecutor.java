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

import cn.edu.tsinghua.iginx.engine.shared.function.manager.FunctionManager;
import cn.edu.tsinghua.iginx.engine.shared.function.manager.ThreadInterpreterManager;
import java.util.concurrent.*;
import javax.validation.constraints.NotNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pemja.core.PythonInterpreterConfig;

/** wrapped thread pool for memory/storage tasks */
public class AbstractTaskThreadPoolExecutor extends ThreadPoolExecutor {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(AbstractTaskThreadPoolExecutor.class);

  // 默认使用FunctionManager中的config
  protected final PythonInterpreterConfig config;

  private static class TaskThreadFactory implements ThreadFactory {
    private final ThreadFactory defaultFactory = Executors.defaultThreadFactory();
    private final Runnable onThreadExit;

    private TaskThreadFactory(Runnable onThreadExit) {
      this.onThreadExit = onThreadExit;
    }

    @Override
    public Thread newThread(@NotNull Runnable r) {
      Runnable wrapped =
          () -> {
            try {
              r.run();
            } finally {
              onThreadExit.run();
            }
          };
      Thread thread = defaultFactory.newThread(wrapped);
      thread.setUncaughtExceptionHandler(
          (t, e) -> {
            LOGGER.error("Uncaught exception in thread: {}", t.getName(), e);
          });
      return thread;
    }
  }

  /** 创建固定大小线程池，使用LinkedBlockingQueue */
  public AbstractTaskThreadPoolExecutor(int poolSize) {
    this(poolSize, FunctionManager.getInstance().getConfig());
  }

  /** 创建固定大小线程池，使用LinkedBlockingQueue, 并指定interpreter config */
  public AbstractTaskThreadPoolExecutor(int poolSize, PythonInterpreterConfig config) {
    this(poolSize, poolSize, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(), config);
  }

  /** 创建参数自定义的线程池 */
  public AbstractTaskThreadPoolExecutor(
      int corePoolSize,
      int maximumPoolSize,
      long keepAliveTime,
      TimeUnit unit,
      BlockingQueue<Runnable> queue) {
    this(
        corePoolSize,
        maximumPoolSize,
        keepAliveTime,
        unit,
        queue,
        FunctionManager.getInstance().getConfig());
  }

  private AbstractTaskThreadPoolExecutor(
      int corePoolSize,
      int maximumPoolSize,
      long keepAliveTime,
      TimeUnit unit,
      BlockingQueue<Runnable> queue,
      PythonInterpreterConfig config) {
    super(corePoolSize, maximumPoolSize, keepAliveTime, unit, queue);
    this.config = config;
    setThreadFactory(new TaskThreadFactory(this::cleanupThreadInterpreter));
  }

  /** 为每个线程创建interpreter config，并将其保存到threadlocal中 */
  @Override
  protected void beforeExecute(Thread t, Runnable r) {
    super.beforeExecute(t, r);
    ThreadInterpreterManager.setConfig(this.config);
  }

  @Override
  protected void afterExecute(Runnable r, Throwable t) {
    super.afterExecute(r, t);
  }

  protected void cleanupThreadInterpreter() {
    ThreadInterpreterManager.cleanupInterpreter();
  }
}
