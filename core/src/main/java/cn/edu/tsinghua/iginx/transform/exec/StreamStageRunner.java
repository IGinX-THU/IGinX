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

import static cn.edu.tsinghua.iginx.transform.exec.tools.ExecutionMetaManager.replaceTableNameIgnoreCase;

import cn.edu.tsinghua.iginx.conf.Config;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.engine.ContextBuilder;
import cn.edu.tsinghua.iginx.engine.StatementExecutor;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.thrift.ExecuteStatementReq;
import cn.edu.tsinghua.iginx.transform.api.Reader;
import cn.edu.tsinghua.iginx.transform.api.Runner;
import cn.edu.tsinghua.iginx.transform.api.Writer;
import cn.edu.tsinghua.iginx.transform.data.*;
import cn.edu.tsinghua.iginx.transform.driver.PemjaDriver;
import cn.edu.tsinghua.iginx.transform.driver.PemjaWorker;
import cn.edu.tsinghua.iginx.transform.exception.ReadBatchException;
import cn.edu.tsinghua.iginx.transform.exception.TransformException;
import cn.edu.tsinghua.iginx.transform.exception.WriteBatchException;
import cn.edu.tsinghua.iginx.transform.pojo.PythonTask;
import cn.edu.tsinghua.iginx.transform.pojo.SQLTask;
import cn.edu.tsinghua.iginx.transform.pojo.StreamStage;
import cn.edu.tsinghua.iginx.transform.pojo.Task;
import cn.edu.tsinghua.iginx.utils.RpcUtils;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class StreamStageRunner implements Runner {
  @SuppressWarnings("unused")
  private static final Logger LOGGER = LoggerFactory.getLogger(StreamStageRunner.class);

  private final StreamStage streamStage;

  private final int batchSize;

  private Writer writer;

  private Reader reader;

  private final List<PemjaWorker> pemjaWorkerList;

  private final PemjaDriver driver = PemjaDriver.getInstance();

  private final StatementExecutor executor = StatementExecutor.getInstance();

  private final ContextBuilder contextBuilder = ContextBuilder.getInstance();

  private static final Config config = ConfigDescriptor.getInstance().getConfig();

  private long stageDeadlineNanos;

  public StreamStageRunner(StreamStage stage) {
    this.streamStage = stage;
    this.batchSize = config.getBatchSize();
    this.pemjaWorkerList = new ArrayList<>();
    this.writer = streamStage.getExportWriter();
  }

  @Override
  public void start() throws TransformException {
    long stageTimeoutMillis = getTimeoutMillis();
    stageDeadlineNanos =
        stageTimeoutMillis > 0L
            ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(stageTimeoutMillis)
            : 0L;

    if (streamStage.isStartWithIginX()) {
      SQLTask firstTask = (SQLTask) streamStage.getTaskList().get(0);
      long sqlTimeoutMillis = firstTask.getEffectiveTimeoutMillis();
      long sqlDeadlineNanos =
          sqlTimeoutMillis > 0L
              ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(sqlTimeoutMillis)
              : 0L;
      RowStream rowStream =
          getRowStream(
              streamStage.getSessionId(),
              firstTask.getSqlList(),
              sqlTimeoutMillis,
              sqlDeadlineNanos);
      reader = new RowStreamReader(rowStream, batchSize);
    } else {
      CollectionWriter collectionWriter =
          (CollectionWriter) streamStage.getBeforeStage().getExportWriter();
      reader = new SplitReader(collectionWriter.takeCollectedData(), batchSize);
    }

    List<Task> taskList = streamStage.getTaskList();
    pemjaWorkerList.clear();
    this.writer = streamStage.getExportWriter();
    writer.reset();
    for (int i = taskList.size() - 1; i >= 0; i--) {
      Task task = taskList.get(i);
      if (task.isPythonTask()) {
        PemjaWorker pemjaWorker = driver.createWorker((PythonTask) task, writer);
        pemjaWorker.startExecution();
        pemjaWorkerList.add(0, pemjaWorker);
        writer = new PemjaWriter(pemjaWorker);
      }
    }
  }

  private void checkNotInterruptedOrTimedOut(long timeoutMillis, long deadlineNanos, String scope)
      throws TransformException {
    if (Thread.currentThread().isInterrupted()) {
      throw new TransformException(scope + " was interrupted.");
    }
    if (deadlineNanos > 0L && System.nanoTime() >= deadlineNanos) {
      throw new TransformException(scope + " timed out after " + timeoutMillis + " ms.");
    }
  }

  private RowStream getRowStream(
      long sessionId, List<String> sqlList, long sqlTimeoutMillis, long sqlDeadlineNanos)
      throws TransformException {
    for (int i = 0; i < sqlList.size() - 1; i++) {
      checkNotInterruptedOrTimedOut(sqlTimeoutMillis, sqlDeadlineNanos, "SQL task stage");
      ExecuteStatementReq req =
          new ExecuteStatementReq(sessionId, replaceTableNameIgnoreCase(sqlList.get(i)));
      if (sqlTimeoutMillis > 0L) {
        req.setTimeout(sqlTimeoutMillis);
      }
      RequestContext context = contextBuilder.build(req);
      executor.execute(context);
      if (context.getResult().getStatus().code != RpcUtils.SUCCESS.code) {
        if (!context.getWarningMsg().contains("overlapped keys")) {
          throw new TransformException(
              "Unexpected error occurred during SQL task stage: "
                  + context.getResult().getStatus().getMessage());
        } else {
          // warn about overlapped keys but continue job
          LOGGER.warn(
              "Result of IGinX query task in transform job contains overlapped keys! Query: {}",
              sqlList.get(i));
        }
      }
    }

    checkNotInterruptedOrTimedOut(sqlTimeoutMillis, sqlDeadlineNanos, "SQL task stage");
    ExecuteStatementReq req =
        new ExecuteStatementReq(
            sessionId, replaceTableNameIgnoreCase(sqlList.get(sqlList.size() - 1)));
    if (sqlTimeoutMillis > 0L) {
      req.setTimeout(sqlTimeoutMillis);
    }
    RequestContext context = contextBuilder.build(req);
    executor.execute(context);
    if (context.getResult().getStatus().code != RpcUtils.SUCCESS.code) {
      if (!context.getWarningMsg().contains("overlapped keys")) {
        throw new TransformException(
            "Unexpected error occurred during SQL task stage: "
                + context.getResult().getStatus().getMessage());
      } else {
        // warn about overlapped keys but continue job
        LOGGER.warn(
            "Result of IGinX query task in transform job contains overlapped keys! Query: {}",
            sqlList.get(sqlList.size() - 1));
      }
    }
    RowStream resultStream = context.getResult().getResultStream();
    if (resultStream == null) {
      throw new TransformException(
          "The last statement of SQL task returns no result set: "
              + sqlList.get(sqlList.size() - 1));
    }
    return resultStream;
  }

  @Override
  public void run() throws ReadBatchException, WriteBatchException {
    long stageTimeoutMillis = getTimeoutMillis();
    while (reader.hasNextBatch()) {
      if (Thread.currentThread().isInterrupted()) {
        throw new WriteBatchException("Stream stage execution was interrupted.");
      }
      if (stageDeadlineNanos > 0L && System.nanoTime() >= stageDeadlineNanos) {
        throw new WriteBatchException(
            "Stream stage execution timed out after " + stageTimeoutMillis + " ms.");
      }
      BatchData batchData = reader.loadNextBatch();
      writer.writeBatch(batchData);
    }
  }

  @Override
  public void close() {
    if (reader != null) {
      reader.close();
      reader = null;
    }
    if (pemjaWorkerList.size() > 0) {
      pemjaWorkerList.forEach(PemjaWorker::close);
    }
  }

  // schedule config would be set at higher level
  @Override
  public boolean scheduled() {
    return false;
  }

  @Override
  public long getTimeoutMillis() {
    return ScheduledJob.computeTasksTimeoutMillis(streamStage.getTaskList());
  }
}
