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
package cn.edu.tsinghua.iginx.transform.exec.tools;

import cn.edu.tsinghua.iginx.thrift.JobState;
import cn.edu.tsinghua.iginx.transform.exception.TransformException;
import cn.edu.tsinghua.iginx.transform.exec.JobRunner;
import cn.edu.tsinghua.iginx.transform.exec.ScheduledJob;
import cn.edu.tsinghua.iginx.transform.exec.TransformJobManager;
import cn.edu.tsinghua.iginx.transform.pojo.Job;
import org.quartz.JobExecutionContext;
import org.quartz.Trigger;
import org.quartz.listeners.TriggerListenerSupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TransformTriggerListener extends TriggerListenerSupport {

  private static final Logger LOGGER = LoggerFactory.getLogger(TransformTriggerListener.class);

  @Override
  public String getName() {
    return "TransformTriggerListener";
  }

  @Override
  public void triggerFired(Trigger trigger, JobExecutionContext context) {
    // 触发器被触发时的操作
    LOGGER.info(
        "Trigger fired: {}, job:{}",
        trigger.getKey(),
        ((Job) context.getMergedJobDataMap().get("job")).getJobId());
  }

  @Override
  public void triggerMisfired(Trigger trigger) {
    // 触发器错过触发时的操作
    LOGGER.warn("Trigger misfired: {}", trigger.getKey());
  }

  @Override
  public void triggerComplete(
      Trigger trigger,
      JobExecutionContext context,
      Trigger.CompletedExecutionInstruction triggerInstructionCode) {
    Job job = (Job) context.getMergedJobDataMap().get("job");
    JobRunner runner = (JobRunner) context.getMergedJobDataMap().get("jobRunner");
    boolean skipped = Boolean.TRUE.equals(context.get(ScheduledJob.EXECUTION_SKIPPED_KEY));
    boolean complete = false;
    synchronized (job) {
      if (runner.isClosing()) return;
      Exception failure = job.getException();
      boolean exhausted = trigger.getNextFireTime() == null;
      boolean stop = failure != null && job.isStopOnFailure();
      if (skipped && !exhausted) return;
      if (exhausted || stop) {
        if (!runner.finishScheduleOnce()) return;
        // A skipped final tick retains the last completed execution's result.
        job.setState(
            failure == null
                ? JobState.JOB_FINISHED
                : (job.isStopOnFailure() ? JobState.JOB_FAILED : JobState.JOB_PARTIALLY_FAILED));
        complete = true;
      } else if (failure != null) {
        job.setState(JobState.JOB_PARTIALLY_FAILED);
      }
    }
    if (complete) {
      try {
        removeCompletedJob(job.getJobId());
      } catch (TransformException error) {
        LOGGER.error("Cannot remove completed schedule {}", job.getJobId(), error);
      }
    }
  }

  protected void removeCompletedJob(long jobId) throws TransformException {
    TransformJobManager.getInstance().removeCompletedScheduleJob(jobId);
  }
}
