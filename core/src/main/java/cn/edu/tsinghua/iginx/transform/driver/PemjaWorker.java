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
package cn.edu.tsinghua.iginx.transform.driver;

import static cn.edu.tsinghua.iginx.engine.shared.function.udf.utils.Constants.TIMEOUT_SCRIPT;
import static cn.edu.tsinghua.iginx.engine.shared.function.udf.utils.Constants.TIMEOUT_WRAPPER;
import static cn.edu.tsinghua.iginx.transform.utils.Constants.UDF_FUNC;

import cn.edu.tsinghua.iginx.conf.Config;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.constant.GlobalConstant;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.function.manager.ThreadInterpreterManager;
import cn.edu.tsinghua.iginx.transform.api.Writer;
import cn.edu.tsinghua.iginx.transform.data.BatchData;
import cn.edu.tsinghua.iginx.transform.data.PemjaReader;
import cn.edu.tsinghua.iginx.transform.exception.ReadBatchException;
import cn.edu.tsinghua.iginx.transform.exception.WriteBatchException;
import cn.edu.tsinghua.iginx.transform.exec.ExecutionBudget;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pemja.core.PythonInterpreter;
import pemja.core.PythonInterpreterConfig;

public class PemjaWorker {
  private static final Logger LOGGER = LoggerFactory.getLogger(PemjaWorker.class);

  private static final String TRANSFORM_INPUT = "__iginx_transform_input";

  private static final String TRANSFORM_OUTPUT = "__iginx_transform_output";

  private static final String TRANSFORM_SAFE_OBJ = "__iginx_transform_safe_obj";

  private final String identifier;

  private final String moduleName;

  private final String className;

  private final PythonInterpreter interpreter;

  private final Writer writer;

  private final long timeoutMillis;

  private ExecutionBudget budget;
  private final AtomicBoolean inFlight = new AtomicBoolean();
  private volatile boolean closed;

  private static final Config config = ConfigDescriptor.getInstance().getConfig();

  public PemjaWorker(
      String identifier,
      String moduleName,
      String className,
      PythonInterpreter interpreter,
      Writer writer) {
    this(identifier, moduleName, className, interpreter, writer, 0L);
  }

  public PemjaWorker(
      String identifier,
      String moduleName,
      String className,
      PythonInterpreter interpreter,
      Writer writer,
      long timeoutMillis) {
    this.identifier = identifier;
    this.moduleName = moduleName;
    this.className = className;
    this.interpreter = interpreter;
    this.writer = writer;
    this.timeoutMillis = timeoutMillis > 0L && timeoutMillis < Long.MAX_VALUE ? timeoutMillis : 0L;
  }

  public void startExecution() {
    budget = new ExecutionBudget(timeoutMillis);
  }

  public long getTimeoutMillis() {
    return timeoutMillis;
  }

  static double nanosToTimeoutSeconds(long remainingNanos) {
    return Math.max(remainingNanos / 1_000_000_000.0, 0.001);
  }

  static String buildTimeoutWrapperImportStatement() {
    return String.format("from %s import %s", TIMEOUT_SCRIPT, TIMEOUT_WRAPPER);
  }

  static String buildTimeoutWrapperStatement(String obj, double timeoutSeconds) {
    return String.format(
        Locale.ROOT, "%s = %s(%s, %.6f)", TRANSFORM_SAFE_OBJ, TIMEOUT_WRAPPER, obj, timeoutSeconds);
  }

  private void checkNotInterruptedOrTimedOut() throws WriteBatchException {
    if (closed || Thread.currentThread().isInterrupted()) {
      throw new WriteBatchException(
          "Python transformer " + identifier + " was interrupted before completion.");
    }
    if (budget != null && budget.expired()) {
      throw new WriteBatchException(
          "Python transformer " + identifier + " timed out after " + timeoutMillis + " ms.");
    }
  }

  public void process(BatchData batchData) throws WriteBatchException {
    if (budget == null) {
      startExecution();
    }
    checkNotInterruptedOrTimedOut();

    List<List<Object>> data = new ArrayList<>();

    List<Object> headerRow = new ArrayList<>();
    Header header = batchData.getHeader();
    if (header.hasKey()) {
      headerRow.add(GlobalConstant.KEY_NAME);
    }
    header.getFields().forEach(field -> headerRow.add(field.getFullName()));
    data.add(headerRow);

    batchData
        .getRowList()
        .forEach(
            row -> {
              if (row.getHeader().hasKey()) {
                List<Object> rowData = new ArrayList<>();
                rowData.add(row.getKey());
                rowData.addAll(Arrays.asList(row.getValues()));
                data.add(rowData);
              } else {
                data.add(Arrays.asList(row.getValues()));
              }
            });

    Object res = interpreter == null ? invokeOnOwner(data) : invoke(interpreter, data);
    checkNotInterruptedOrTimedOut();

    PemjaReader reader = null;
    try {
      reader = new PemjaReader(res, config.getBatchSize());
      while (reader.hasNextBatch()) {
        checkNotInterruptedOrTimedOut();
        BatchData nextBatchData = reader.loadNextBatch();
        checkNotInterruptedOrTimedOut();
        writer.writeBatch(nextBatchData);
      }
    } catch (ReadBatchException e) {
      throw new WriteBatchException(
          "Failed to read data from python transformer " + identifier + ".", e);
    } finally {
      if (reader != null) {
        reader.close();
      }
    }
  }

  // Only Transform uses these owners. Never move an existing interpreter across JNI threads.
  private static class Owners {
    private static final AtomicInteger sequence = new AtomicInteger();
    private static final int limit = Math.max(1, config.getTransformTaskThreadPoolSize());
    private static final ThreadPoolExecutor pool =
        new ThreadPoolExecutor(
            limit,
            limit,
            30,
            TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(limit),
            work -> {
              Thread owner =
                  new Thread(
                      () -> {
                        try {
                          work.run();
                        } finally {
                          ThreadInterpreterManager.cleanupInterpreter();
                        }
                      },
                      "transform-python-" + sequence.incrementAndGet());
              owner.setDaemon(true);
              return owner;
            });

    static {
      pool.allowCoreThreadTimeOut(true);
    }
  }

  PythonInterpreterConfig ownerConfig() {
    return PemjaDriver.getPythonConfig();
  }

  private Object invokeOnOwner(List<List<Object>> data) throws WriteBatchException {
    if (!inFlight.compareAndSet(false, true)) {
      throw new WriteBatchException("Python transformer " + identifier + " is still running.");
    }
    CompletableFuture<Object> response = new CompletableFuture<>();
    try {
      Owners.pool.execute(
          () -> {
            Object result = null;
            Throwable failure = null;
            try {
              if (!response.isCancelled()) {
                checkNotInterruptedOrTimedOut();
                if (!ThreadInterpreterManager.isConfigSet()) {
                  ThreadInterpreterManager.setConfig(ownerConfig());
                }
                result = invoke(ThreadInterpreterManager.getInterpreter(), data);
              }
            } catch (Throwable error) {
              failure = error;
            } finally {
              // A cancelled Future alone says nothing about the lifetime of the native call.
              inFlight.set(false);
            }
            if (response.isCancelled()) {
              LOGGER.info(
                  "Python transformer {} released its resources after cancellation", identifier);
            } else if (failure != null) {
              response.completeExceptionally(failure);
            } else {
              response.complete(result);
            }
          });
      return timeoutMillis > 0
          ? response.get(budget.remainingNanos(), TimeUnit.NANOSECONDS)
          : response.get();
    } catch (RejectedExecutionException full) {
      inFlight.set(false);
      throw new WriteBatchException("Python transform worker capacity exhausted.", full);
    } catch (InterruptedException error) {
      response.cancel(false);
      Thread.currentThread().interrupt();
      throw new WriteBatchException(
          "Python transformer " + identifier + " was interrupted.", error);
    } catch (TimeoutException error) {
      response.cancel(false);
      throw new WriteBatchException(
          "Python transformer " + identifier + " timed out after " + timeoutMillis + " ms.", error);
    } catch (ExecutionException error) {
      Throwable cause = error.getCause();
      if (cause instanceof Error) throw (Error) cause;
      if (cause instanceof WriteBatchException) throw (WriteBatchException) cause;
      throw new WriteBatchException(
          "Python transformer " + identifier + " failed: " + cause.getMessage(), cause);
    } finally {
      if (response.isCancelled() && inFlight.get()) {
        LOGGER.warn(
            "Python transformer {} cancellation pending; keeping its owner until exit", identifier);
      }
    }
  }

  private Object invoke(PythonInterpreter interpreter, List<List<Object>> data)
      throws WriteBatchException {
    checkNotInterruptedOrTimedOut();
    // reload module in case of script modification
    interpreter.exec(
        "import importlib; import " + moduleName + "; importlib.reload(" + moduleName + ")");
    // use unique name in shared interpreter
    String obj = (moduleName + className).replace(".", "a");
    interpreter.exec(String.format("%s = %s.%s()", obj, moduleName, className));
    // Pemja caches bound methods, so invokeMethod can keep calling an old instance after reload.
    // Execute the call directly; a global helper passed to invoke also has unsafe cache ownership.
    try {
      interpreter.set(TRANSFORM_INPUT, data);
      if (timeoutMillis > 0L) {
        long remainingNanos = budget.remainingNanos();
        if (remainingNanos <= 0L) {
          throw new WriteBatchException(
              "Python transformer " + identifier + " timed out after " + timeoutMillis + " ms.");
        }
        double timeoutSeconds = nanosToTimeoutSeconds(remainingNanos);
        interpreter.exec(buildTimeoutWrapperImportStatement());
        interpreter.exec(buildTimeoutWrapperStatement(obj, timeoutSeconds));
        // Pemjax's timeout can precede both the worker and its interruption hook.
        // Keep this interpreter and its arguments on their owner until both have stopped.
        interpreter.exec(
            "from "
                + TIMEOUT_SCRIPT
                + " import TimeoutError as _TransformTimeout\n"
                + "try:\n    "
                + TRANSFORM_OUTPUT
                + " = "
                + TRANSFORM_SAFE_OBJ
                + "."
                + UDF_FUNC
                + "("
                + TRANSFORM_INPUT
                + ")\n"
                + "except _TransformTimeout as error:\n"
                + "    if not error.terminated and error.task is not None:\n"
                + "        error.task.wait()\n"
                + "    raise\n");
      } else {
        interpreter.exec(
            String.format("%s = %s.%s(%s)", TRANSFORM_OUTPUT, obj, UDF_FUNC, TRANSFORM_INPUT));
      }
      return interpreter.get(TRANSFORM_OUTPUT);
    } finally {
      interpreter.exec(
          String.format(
              "globals().pop('%s', None); globals().pop('%s', None); globals().pop('%s', None)",
              TRANSFORM_INPUT, TRANSFORM_OUTPUT, TRANSFORM_SAFE_OBJ));
      interpreter.exec("globals().pop('" + obj + "', None)");
    }
  }

  public String getIdentifier() {
    return identifier;
  }

  public Writer getWriter() {
    return writer;
  }

  public void close() {
    closed = true;
  }

  public boolean isDraining() {
    return inFlight.get();
  }
}
