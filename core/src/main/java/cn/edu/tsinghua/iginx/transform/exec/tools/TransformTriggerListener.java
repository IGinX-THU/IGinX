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
    synchronized (job) {
      // Completion callbacks can arrive after cancellation has started or even returned.
      if (runner.isClosing()) {
        return;
      }
      if (skipped) {
        if (trigger.getNextFireTime() == null && job.getException() == null) {
          job.setState(JobState.JOB_FINISHED);
          LOGGER.info("Job {} has completed all executions.", job.getJobId());
          try {
            TransformJobManager.getInstance().removeFinishedScheduleJob(job.getJobId());
          } catch (TransformException e) {
            throw new RuntimeException(e);
          }
        }
        return;
      }
      Exception jobException = job.getException();
      if (jobException != null) {
        // failed in this execution
        if (job.isStopOnFailure()) {
          job.setState(JobState.JOB_FAILED);
          LOGGER.error("Job {} has failed. Detailed information:", job.getJobId(), jobException);
          try {
            TransformJobManager.getInstance().removeFailedScheduleJob(job.getJobId());
          } catch (TransformException | InterruptedException e) {
            throw new RuntimeException(e);
          }
        } else {
          // failed but continue to next execution
          LOGGER.error("One execution of job {} failed.", job.getJobId(), jobException);
          job.setState(JobState.JOB_PARTIALLY_FAILED);
        }
      } else if (trigger.getNextFireTime() == null) {
        // whole schedule completes
        job.setState(JobState.JOB_FINISHED);
        LOGGER.info("Job {} has completed all executions.", job.getJobId());
        try {
          TransformJobManager.getInstance().removeFinishedScheduleJob(job.getJobId());
        } catch (TransformException e) {
          throw new RuntimeException(e);
        }
      }
    }
  }
}
