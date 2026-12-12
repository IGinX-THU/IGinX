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

import cn.edu.tsinghua.iginx.conf.Config;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.engine.ContextBuilder;
import cn.edu.tsinghua.iginx.engine.StatementExecutor;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.thrift.ExecuteStatementReq;
import cn.edu.tsinghua.iginx.thrift.JobState;
import cn.edu.tsinghua.iginx.transform.api.Runner;
import cn.edu.tsinghua.iginx.transform.exception.TransformException;
import cn.edu.tsinghua.iginx.transform.exec.tools.ExecutionMetaManager;
import cn.edu.tsinghua.iginx.transform.pojo.Job;
import cn.edu.tsinghua.iginx.transform.pojo.PythonTask;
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

  private static final Config config = ConfigDescriptor.getInstance().getConfig();

  private static final ScheduledExecutorService TIMEOUT_WATCHDOG =
      Executors.newSingleThreadScheduledExecutor(
          r -> {
            Thread thread = new Thread(r, "TransformTimeoutWatchdog");
            thread.setDaemon(true);
            return thread;
          });

  static long computeTasksTimeoutMillis(List<Task> tasks) {
    if (tasks == null || tasks.isEmpty()) {
      return 0L;
    }
    long udfTimeoutSeconds = config.getUDFTimeout();
    long total = 0L;
    for (Task task : tasks) {
      long taskTimeout =
          task.isPythonTask()
              ? ((PythonTask) task).getEffectiveTimeoutMillis(udfTimeoutSeconds)
              : task.getEffectiveTimeoutMillis();
      if (taskTimeout > 0L) {
        if (Long.MAX_VALUE - 1L - total <= taskTimeout) {
          total = Long.MAX_VALUE - 1L;
        } else {
          total += taskTimeout;
        }
      }
    }
    return total;
  }

  @Override
  public void execute(JobExecutionContext context) throws JobExecutionException {
    Job job = (Job) context.getMergedJobDataMap().get("job");
    List<Runner> runnerList = (List<Runner>) context.getMergedJobDataMap().get("runnerList");
    JobRunner jobRunner = (JobRunner) context.getMergedJobDataMap().get("jobRunner");
    if (!jobRunner.beginExecution(context.getScheduledFireTime())) {
      context.put(EXECUTION_SKIPPED_KEY, Boolean.TRUE);
      return;
    }
    try {
      execute(job, runnerList, jobRunner);
    } finally {
      jobRunner.endExecution();
    }
  }

  private void execute(Job job, List<Runner> runnerList, JobRunner jobRunner)
      throws JobExecutionException {
    boolean stopOnFailure = job.isStopOnFailure();
    long jobTimeoutMillis = computeTasksTimeoutMillis(job.getTaskList());
    long jobDeadlineNanos =
        jobTimeoutMillis > 0L
            ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(jobTimeoutMillis)
            : 0L;
    JobRunner.StageToken stage = null;
    long activeTimeoutMillis = jobTimeoutMillis;
    try {
      // [important] the temp table that will be used to store mid-stage result, must be set before
      // run
      for (String table : job.getPyTables()) {
        ExecutionMetaManager.setTempTable(table, job.getJobId());
      }
      for (Runner runner : runnerList) {
        if (jobRunner.isClosing()) {
          break;
        }
        long stageTimeoutMillis = resolveStageTimeoutMillis(runner, jobDeadlineNanos);
        if (jobDeadlineNanos > 0L && System.nanoTime() >= jobDeadlineNanos) {
          activeTimeoutMillis = jobTimeoutMillis;
          throw new TransformException(
              "Transform job " + job.getJobId() + " timed out after " + jobTimeoutMillis + " ms.");
        }
        activeTimeoutMillis = stageTimeoutMillis > 0L ? stageTimeoutMillis : jobTimeoutMillis;
        stage = jobRunner.beginStage();
        if (stage == null) break;
        runStage(jobRunner, stage, runner, stageTimeoutMillis);
        if (jobRunner.isClosing()) break;
        if (stage.timedOut()) {
          throw new TransformException(
              "Transform job "
                  + job.getJobId()
                  + " timed out after "
                  + activeTimeoutMillis
                  + " ms.");
        }
      }
    } catch (Exception e) {
      if (jobRunner.isClosing()) return;
      Exception failure = e;
      if (stage != null
          && stage.timedOut()
          && (e.getMessage() == null || !e.getMessage().toLowerCase().contains("timed out"))) {
        failure =
            new TransformException(
                "Transform job "
                    + job.getJobId()
                    + " timed out after "
                    + activeTimeoutMillis
                    + " ms.",
                e);
      }
      synchronized (job) {
        job.getActive().set(false);
        if (!jobRunner.isClosing()) {
          job.setState(stopOnFailure ? JobState.JOB_FAILING : JobState.JOB_PARTIALLY_FAILING);
        }
        job.setException(failure);
      }
      // Quartz will automatically unschedule all triggers if stopOnFailure is set.
      throw getJobException(
          "Unexpected error occurred during execution of job: " + job.getJobId(),
          failure,
          stopOnFailure);
    } finally {
      try {
        clearTempTables(job);
      } finally {
        ExecutionMetaManager.clear();
      }
    }
    synchronized (job) {
      job.getActive().set(false);
      if (!jobRunner.isClosing()) {
        // Publish IDLE only after this execution's cleanup has completed.
        job.setException(null);
        job.setState(JobState.JOB_IDLE);
      }
    }
  }

  private static long resolveStageTimeoutMillis(Runner runner, long jobDeadlineNanos) {
    long runnerTimeout = runner.getTimeoutMillis();
    long remainingJobTimeout = 0L;
    if (jobDeadlineNanos > 0L) {
      long remainingNanos = jobDeadlineNanos - System.nanoTime();
      remainingJobTimeout =
          remainingNanos > 0L ? Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos)) : 1L;
    }
    if (runnerTimeout > 0L && remainingJobTimeout > 0L) {
      return Math.min(runnerTimeout, remainingJobTimeout);
    }
    return runnerTimeout > 0L ? runnerTimeout : remainingJobTimeout;
  }

  private static void runStage(JobRunner owner, JobRunner.StageToken stage, Runner runner, long timeout)
      throws Exception {
    ScheduledFuture<?> watchdog = null;
    Exception failure = null;
    try {
      if (timeout > 0) {
        watchdog =
            TIMEOUT_WATCHDOG.schedule(() -> owner.timeout(stage), timeout, TimeUnit.MILLISECONDS);
      }
      if (owner.isClosing() || stage.timedOut()) return;
      runner.start();
      if (!owner.isClosing() && !stage.timedOut()) runner.run();
    } catch (Exception error) {
      failure = error;
      throw error;
    } finally {
      owner.endStage(stage);
      if (watchdog != null) watchdog.cancel(false);
      try {
        runner.close();
      } catch (Exception closeError) {
        if (failure == null) throw closeError;
        failure.addSuppressed(closeError);
      }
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

  private JobExecutionException getJobException(
      String message, Exception e, boolean stopOnFailure) {
    JobExecutionException e2;
    if (e == null) {
      e2 = new JobExecutionException(message);
    } else {
      e2 = new JobExecutionException(message, e);
    }
    if (stopOnFailure) {
      e2.setUnscheduleAllTriggers(true);
    }
    return e2;
  }
}
