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
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.SqlControl;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.exception.StatusCode;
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

  private ExecutionBudget stageBudget;
  private ExecutionBudget sqlBudget;
  private volatile SqlControl activeSql;

  public StreamStageRunner(StreamStage stage) {
    this.streamStage = stage;
    this.batchSize = config.getBatchSize();
    this.pemjaWorkerList = new ArrayList<>();
    this.writer = streamStage.getExportWriter();
  }

  @Override
  public void start() throws TransformException {
    activeSql = null;
    long stageTimeoutMillis = getTimeoutMillis();
    stageBudget = new ExecutionBudget(stageTimeoutMillis);

    if (streamStage.isStartWithIginX()) {
      SQLTask firstTask = (SQLTask) streamStage.getTaskList().get(0);
      long sqlTimeoutMillis = firstTask.getEffectiveTimeoutMillis();
      sqlBudget = new ExecutionBudget(sqlTimeoutMillis);
      RowStream rowStream =
          getRowStream(streamStage.getSessionId(), firstTask.getSqlList(), sqlTimeoutMillis);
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
    Writer destination = writer;
    writer =
        new Writer() {
          @Override
          public void writeBatch(BatchData data) throws WriteBatchException {
            checkBeforeDelivery(stageTimeoutMillis);
            destination.writeBatch(data);
          }

          @Override
          public void reset() {
            destination.reset();
          }
        };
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

  private void checkNotInterruptedOrTimedOut(long timeoutMillis, String scope)
      throws TransformException {
    if (Thread.currentThread().isInterrupted()) {
      throw new TransformException(scope + " was interrupted.");
    }
    if (sqlBudget.expired() || stageBudget.expired()) {
      throw new TransformException(scope + " timed out after " + timeoutMillis + " ms.");
    }
  }

  private RowStream getRowStream(long sessionId, List<String> sqlList, long sqlTimeoutMillis)
      throws TransformException {
    for (int i = 0; i < sqlList.size(); i++) {
      checkNotInterruptedOrTimedOut(sqlTimeoutMillis, "SQL task stage");
      ExecuteStatementReq request =
          new ExecuteStatementReq(sessionId, replaceTableNameIgnoreCase(sqlList.get(i)));
      long remaining = sqlBudget.remainingMillis();
      if (remaining > 0) request.setTimeout(remaining);
      RequestContext context = contextBuilder.build(request);
      // Transform jobs were authorized when registered; their stage SQL is trusted work.
      context.setInternal(true);
      // Untimed Transform still supports explicit cancellation. Plain SQL does not opt in.
      if (context.getSqlControl() == null) context.setSqlControl(new SqlControl());
      activeSql = context.getSqlControl();
      checkNotInterruptedOrTimedOut(sqlTimeoutMillis, "SQL task stage");
      executor.execute(context);
      RowStream result = context.getResult().getResultStream();
      boolean transferred = false;
      try {
        checkNotInterruptedOrTimedOut(sqlTimeoutMillis, "SQL task stage");
        int code = context.getResult().getStatus().code;
        if (code != RpcUtils.SUCCESS.code) {
          if (code != StatusCode.PARTIAL_SUCCESS.getStatusCode()
              || !String.valueOf(context.getWarningMsg()).contains("overlapped keys")
              // rows may be missing: a job must not go on with them as if they were all there
              || String.valueOf(context.getWarningMsg()).contains(RequestContext.STALE_REPLICA)) {
            throw new TransformException(
                "SQL task failed: " + context.getResult().getStatus().getMessage());
          }
          LOGGER.warn("Overlapped keys in transform query: {}", sqlList.get(i));
        }
        if (i == sqlList.size() - 1) {
          if (result == null)
            throw new TransformException(
                "The last SQL statement returns no result set: " + sqlList.get(i));
          transferred = true;
          return result;
        }
      } finally {
        if (!transferred && result != null) {
          try {
            result.close();
          } catch (PhysicalException error) {
            LOGGER.warn("Cannot close intermediate SQL result", error);
          }
        }
      }
    }
    throw new TransformException("Empty SQL task.");
  }

  @Override
  public void run() throws ReadBatchException, WriteBatchException {
    long stageTimeoutMillis = getTimeoutMillis();
    while (true) {
      checkBeforeDelivery(stageTimeoutMillis);
      if (!reader.hasNextBatch()) break;
      checkBeforeDelivery(stageTimeoutMillis);
      BatchData batchData = reader.loadNextBatch();
      checkBeforeDelivery(stageTimeoutMillis);
      writer.writeBatch(batchData);
    }
  }

  private void checkBeforeDelivery(long stageTimeoutMillis) throws WriteBatchException {
    if (Thread.currentThread().isInterrupted()) {
      throw new WriteBatchException("Stream stage execution was interrupted.");
    }
    if (stageBudget.expired() || (sqlBudget != null && sqlBudget.expired())) {
      throw new WriteBatchException(
          "Stream stage execution timed out after " + stageTimeoutMillis + " ms.");
    }
    if (activeSql != null && activeSql.getCancellation() != null)
      throw new WriteBatchException(activeSql.getCancellation());
  }

  @Override
  public void cancelActiveWork() {
    SqlControl control = activeSql;
    if (control != null) control.cancel("Transform SQL cancelled.");
  }

  @Override
  public boolean isDraining() {
    SqlControl control = activeSql;
    if (control != null && control.hasPendingWork()) return true;
    for (PemjaWorker worker : pemjaWorkerList) {
      if (worker.isDraining()) return true;
    }
    return false;
  }

  @Override
  public void close() {
    cancelActiveWork();
    if (reader != null) {
      reader.close();
      reader = null;
    }
    if (activeSql != null) activeSql.awaitCleanup(1000);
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
