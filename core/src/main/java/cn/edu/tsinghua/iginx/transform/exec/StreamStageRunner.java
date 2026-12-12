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

import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.engine.ContextBuilder;
import cn.edu.tsinghua.iginx.engine.StatementExecutor;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.RequestExecution;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.thrift.ExecuteStatementReq;
import cn.edu.tsinghua.iginx.transform.api.Reader;
import cn.edu.tsinghua.iginx.transform.api.Runner;
import cn.edu.tsinghua.iginx.transform.api.Writer;
import cn.edu.tsinghua.iginx.transform.data.BatchData;
import cn.edu.tsinghua.iginx.transform.data.CollectionWriter;
import cn.edu.tsinghua.iginx.transform.data.PemjaWriter;
import cn.edu.tsinghua.iginx.transform.data.RowStreamReader;
import cn.edu.tsinghua.iginx.transform.data.SplitReader;
import cn.edu.tsinghua.iginx.transform.driver.PemjaDriver;
import cn.edu.tsinghua.iginx.transform.driver.PemjaWorker;
import cn.edu.tsinghua.iginx.transform.exception.TransformException;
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
  private static final Logger LOGGER = LoggerFactory.getLogger(StreamStageRunner.class);
  private final StreamStage streamStage;
  private final int batchSize;
  private Writer writer;
  private Reader reader;
  private final List<PemjaWorker> workers = new ArrayList<>();
  private final PemjaDriver driver = PemjaDriver.getInstance();
  private final StatementExecutor executor = StatementExecutor.getInstance();
  private final ContextBuilder contextBuilder = ContextBuilder.getInstance();
  private ExecutionBudget stageBudget;
  private ExecutionBudget sqlBudget;
  private TransformExecution execution;
  private final List<RequestExecution> sqlExecutions = new ArrayList<>();
  private final List<TransformExecution.CancellationLink> cancellationLinks = new ArrayList<>();

  public StreamStageRunner(StreamStage stage) {
    streamStage = stage;
    batchSize = ConfigDescriptor.getInstance().getConfig().getBatchSize();
    writer = stage.getExportWriter();
  }

  private void checkBoundary(boolean readingSql) throws TransformException {
    if (execution != null) execution.check();
    if (stageBudget.expired() || (readingSql && sqlBudget != null && sqlBudget.expired())) {
      String message = readingSql ? "SQL task timed out." : "Stream stage timed out.";
      if (execution != null) execution.cancel(message);
      throw new TransformException(message);
    }
  }

  @Override
  public void start() throws TransformException {
    stageBudget = new ExecutionBudget(getTimeoutMillis());
    execution = TransformExecution.current();
    sqlBudget = null;
    checkBoundary(false);
    if (streamStage.isStartWithIginX()) {
      SQLTask task = (SQLTask) streamStage.getTaskList().get(0);
      sqlBudget = new ExecutionBudget(task.getEffectiveTimeoutMillis());
      reader =
          new RowStreamReader(
              getRowStream(streamStage.getSessionId(), task.getSqlList()), batchSize);
    } else {
      CollectionWriter before = (CollectionWriter) streamStage.getBeforeStage().getExportWriter();
      reader = new SplitReader(before.takeCollectedData(), batchSize);
    }
    checkBoundary(false);
    workers.clear();
    writer = streamStage.getExportWriter();
    writer.reset();
    List<Task> tasks = streamStage.getTaskList();
    for (int i = tasks.size() - 1; i >= 0; i--) {
      if (tasks.get(i).isPythonTask()) {
        checkBoundary(false);
        PemjaWorker worker = driver.createWorker((PythonTask) tasks.get(i), writer);
        worker.startExecution();
        workers.add(0, worker);
        writer = new PemjaWriter(worker);
      }
    }
  }

  private RowStream getRowStream(long sessionId, List<String> statements)
      throws TransformException {
    for (int i = 0; i < statements.size(); i++) {
      checkBoundary(true);
      ExecuteStatementReq request =
          new ExecuteStatementReq(sessionId, replaceTableNameIgnoreCase(statements.get(i)));
      long remaining = sqlBudget.remainingMillis();
      if (remaining > 0) request.setTimeout(remaining);
      RequestContext context = contextBuilder.build(request);
      RequestExecution sqlExecution = context.getExecution();
      sqlExecutions.add(sqlExecution);
      if (execution != null) execution.trackSql(sqlExecution);
      if (execution != null)
        cancellationLinks.add(
            execution.onCancel(() -> sqlExecution.cancel(execution.getCancellation())));
      executor.execute(context);
      RowStream result = context.getResult().getResultStream();
      boolean transferred = false;
      try {
        // Physical cleanup is awaited by close(), including drivers without active cancellation.
        checkBoundary(true);
        if (context.getResult().getStatus().code != RpcUtils.SUCCESS.code) {
          if (!String.valueOf(context.getWarningMsg()).contains("overlapped keys")) {
            throw new TransformException(
                "Unexpected error during SQL task: "
                    + context.getResult().getStatus().getMessage());
          }
          LOGGER.warn("Overlapped keys in transform query: {}", statements.get(i));
        }
        if (i == statements.size() - 1) {
          if (result == null)
            throw new TransformException(
                "The last SQL statement returns no result set: " + statements.get(i));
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
    throw new TransformException("SQL task contains no statements.");
  }

  @Override
  public void run() throws TransformException {
    while (true) {
      checkBoundary(true);
      boolean hasNext = reader.hasNextBatch();
      checkBoundary(true);
      if (!hasNext) return;
      BatchData batch = reader.loadNextBatch();
      checkBoundary(true);
      writer.writeBatch(batch);
      checkBoundary(false);
    }
  }

  @Override
  public void close() {
    for (RequestExecution sqlExecution : sqlExecutions) {
      if (execution != null) execution.untrackSql(sqlExecution);
      sqlExecution.cancel("SQL stage closed.");
    }
    if (reader != null) {
      reader.close();
      reader = null;
    }
    workers.forEach(PemjaWorker::close);
    workers.clear();
    for (RequestExecution sqlExecution : sqlExecutions) sqlExecution.awaitDrained();
    sqlExecutions.clear();
    cancellationLinks.forEach(TransformExecution.CancellationLink::close);
    cancellationLinks.clear();
  }

  @Override
  public boolean scheduled() {
    return false;
  }

  @Override
  public long getTimeoutMillis() {
    return ScheduledJob.computeTasksTimeoutMillis(streamStage.getTaskList());
  }
}
