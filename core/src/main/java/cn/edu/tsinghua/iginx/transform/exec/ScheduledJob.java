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

import cn.edu.tsinghua.iginx.engine.ContextBuilder;
import cn.edu.tsinghua.iginx.engine.StatementExecutor;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.function.manager.ThreadInterpreterManager;
import cn.edu.tsinghua.iginx.thrift.ExecuteStatementReq;
import cn.edu.tsinghua.iginx.thrift.JobState;
import cn.edu.tsinghua.iginx.transform.api.Runner;
import cn.edu.tsinghua.iginx.transform.exec.tools.ExecutionMetaManager;
import cn.edu.tsinghua.iginx.transform.pojo.Job;
import cn.edu.tsinghua.iginx.transform.pojo.Task;
import cn.edu.tsinghua.iginx.utils.RpcUtils;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.quartz.DisallowConcurrentExecution;
import org.quartz.JobExecutionContext;
import org.quartz.JobExecutionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@DisallowConcurrentExecution
public class ScheduledJob implements org.quartz.Job {
  private static final Logger LOGGER = LoggerFactory.getLogger(ScheduledJob.class);
  public static final String EXECUTION_SKIPPED_KEY = "executionSkipped";
  private static final ScheduledExecutorService TIMEOUT_WATCHDOG =
      Executors.newSingleThreadScheduledExecutor(
          r -> {
            Thread thread = new Thread(r, "TransformTimeoutWatchdog");
            thread.setDaemon(true);
            return thread;
          });

  static long computeTasksTimeoutMillis(List<Task> tasks) {
    if (tasks == null || tasks.isEmpty()) return 0;
    long total = 0;
    for (Task task : tasks) {
      long limit = task.getEffectiveTimeoutMillis();
      if (limit == 0) return 0;
      total = limit >= Long.MAX_VALUE - total ? Long.MAX_VALUE - 1 : total + limit;
    }
    return total;
  }

  @Override
  @SuppressWarnings("unchecked")
  public void execute(JobExecutionContext context) throws JobExecutionException {
    Job job = (Job) context.getMergedJobDataMap().get("job");
    List<Runner> runners = (List<Runner>) context.getMergedJobDataMap().get("runnerList");
    JobRunner jobRunner = (JobRunner) context.getMergedJobDataMap().get("jobRunner");
    if (!jobRunner.beginExecution(context.getScheduledFireTime())) {
      context.put(EXECUTION_SKIPPED_KEY, Boolean.TRUE);
      return;
    }
    TransformExecution execution = jobRunner.currentExecution();
    TransformExecution.bind(execution);
    try {
      executeStages(job, runners, jobRunner, execution);
    } finally {
      TransformExecution.clear();
      jobRunner.endExecution();
    }
  }

  private void executeStages(
      Job job, List<Runner> runners, JobRunner jobRunner, TransformExecution execution)
      throws JobExecutionException {
    ExecutionBudget jobBudget = new ExecutionBudget(computeTasksTimeoutMillis(job.getTaskList()));
    Exception failure = null;
    try {
      for (String table : job.getPyTables())
        ExecutionMetaManager.setTempTable(table, job.getJobId());
      for (Runner runner : runners) {
        execution.check();
        if (jobBudget.expired()) {
          execution.cancel("Transform job " + job.getJobId() + " timed out.");
          execution.check();
        }
        long stageTimeout = runner.getTimeoutMillis();
        long remainingJob = jobBudget.remainingMillis();
        if (remainingJob > 0)
          stageTimeout = stageTimeout > 0 ? Math.min(stageTimeout, remainingJob) : remainingJob;
        Object stage = execution.beginStage();
        ScheduledFuture<?> watchdog = null;
        if (stageTimeout > 0) {
          String message =
              "Transform job " + job.getJobId() + " timed out after " + stageTimeout + " ms.";
          watchdog =
              TIMEOUT_WATCHDOG.schedule(
                  () -> execution.timeout(stage, message), stageTimeout, TimeUnit.MILLISECONDS);
        }
        Exception stageFailure = null;
        try {
          runner.start();
          execution.check();
          runner.run();
          execution.check();
        } catch (Exception error) {
          stageFailure = error;
          throw error;
        } finally {
          execution.endStage(stage);
          if (watchdog != null) watchdog.cancel(false);
          try {
            runner.close();
          } catch (Exception error) {
            if (stageFailure == null) throw error;
            stageFailure.addSuppressed(error);
          }
        }
        execution.check();
      }
    } catch (Exception error) {
      failure = error;
    } finally {
      jobRunner.endStageExecution();
      // Cleanup has its own SQL context and must not inherit the failed execution's cancellation.
      TransformExecution.clear();
      try {
        clearTempTables(job);
      } catch (Exception error) {
        if (failure == null) failure = error;
        else failure.addSuppressed(error);
      } finally {
        ExecutionMetaManager.clear();
        try {
          ThreadInterpreterManager.cleanupInterpreter();
        } catch (Exception error) {
          if (failure == null) failure = error;
          else failure.addSuppressed(error);
        }
      }
    }
    synchronized (job) {
      job.getActive().set(false);
      if (jobRunner.isClosing()) return;
      job.setException(failure);
      if (failure == null) {
        job.setState(JobState.JOB_IDLE);
      } else {
        job.setState(job.isStopOnFailure() ? JobState.JOB_FAILING : JobState.JOB_PARTIALLY_FAILING);
      }
    }
    if (failure != null) {
      JobExecutionException error =
          new JobExecutionException("Transform job " + job.getJobId() + " failed", failure);
      error.setUnscheduleAllTriggers(job.isStopOnFailure());
      throw error;
    }
  }

  protected void clearTempTables(Job job) {
    if (!job.isTempTableUsed()) {
      return;
    }
    ExecuteStatementReq req =
        new ExecuteStatementReq(
            0,
            "DELETE COLUMNS "
                + ExecutionMetaManager.getTempTableNames().stream()
                    .map(s -> s + ".*")
                    .collect(Collectors.joining(", "))
                + ";");
    RequestContext context = ContextBuilder.getInstance().build(req);
    StatementExecutor.getInstance().execute(context);
    if (context.getResult().getStatus().code != RpcUtils.SUCCESS.code) {
      LOGGER.error(
          "Cannot clear temp tables {} for transform job.",
          ExecutionMetaManager.getTempTableNames());
    }
  }
}
