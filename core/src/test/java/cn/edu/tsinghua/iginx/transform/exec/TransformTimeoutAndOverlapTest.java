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

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.metadata.IMetaManager;
import cn.edu.tsinghua.iginx.thrift.CommitTransformJobReq;
import cn.edu.tsinghua.iginx.thrift.DataFlowType;
import cn.edu.tsinghua.iginx.thrift.ExportType;
import cn.edu.tsinghua.iginx.thrift.JobState;
import cn.edu.tsinghua.iginx.thrift.TaskInfo;
import cn.edu.tsinghua.iginx.thrift.TaskType;
import cn.edu.tsinghua.iginx.transform.api.Runner;
import cn.edu.tsinghua.iginx.transform.exception.TransformException;
import cn.edu.tsinghua.iginx.transform.exec.tools.ExecutionMetaManager;
import cn.edu.tsinghua.iginx.transform.exec.tools.TransformTriggerListener;
import cn.edu.tsinghua.iginx.transform.pojo.Job;
import cn.edu.tsinghua.iginx.transform.pojo.JobScheduleTriggerMaker;
import cn.edu.tsinghua.iginx.transform.pojo.TriggerDescriptor;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.After;
import org.junit.Test;
import org.quartz.CalendarIntervalTrigger;
import org.quartz.CronTrigger;
import org.quartz.DisallowConcurrentExecution;
import org.quartz.JobExecutionContext;
import org.quartz.JobExecutionException;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.quartz.SimpleTrigger;
import org.quartz.Trigger;
import org.quartz.impl.StdSchedulerFactory;
import org.quartz.listeners.JobListenerSupport;

/**
 * Verifies Transform execution timeout enforcement, cooperative cancellation, worker thread
 * release, and recurring schedule non-overlap / overdue-skip behavior.
 */
public class TransformTimeoutAndOverlapTest {

  private final List<Scheduler> schedulers = new ArrayList<>();
  private final List<CountDownLatch> latchesToRelease = new ArrayList<>();
  private final ExecutorService executor = Executors.newCachedThreadPool();

  @After
  public void tearDown() throws Exception {
    for (CountDownLatch latch : latchesToRelease) {
      latch.countDown();
    }
    for (Scheduler scheduler : schedulers) {
      if (scheduler != null && !scheduler.isShutdown()) {
        scheduler.shutdown(true);
      }
    }
    executor.shutdownNow();
    assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
  }

  private Scheduler createScheduler(int threadCount) throws SchedulerException {
    Properties properties = new Properties();
    properties.setProperty(
        "org.quartz.scheduler.instanceName", "TransformTimeoutAndOverlapTest-" + UUID.randomUUID());
    properties.setProperty("org.quartz.threadPool.threadCount", String.valueOf(threadCount));
    properties.setProperty("org.quartz.jobStore.class", "org.quartz.simpl.RAMJobStore");
    Scheduler scheduler = new StdSchedulerFactory(properties).getScheduler();
    schedulers.add(scheduler);
    return scheduler;
  }

  private CountDownLatch managedLatch() {
    CountDownLatch latch = new CountDownLatch(1);
    latchesToRelease.add(latch);
    return latch;
  }

  private static Job newJob(
      long jobId, long sqlTimeout, long pyTimeout, String schedule, boolean stopOnFailure) {
    TaskInfo sqlTask = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
    sqlTask.setSqlList(Collections.singletonList("SELECT * FROM test;"));
    sqlTask.setTimeout(sqlTimeout);

    TaskInfo pyTask = new TaskInfo(TaskType.PYTHON, DataFlowType.STREAM);
    pyTask.setPyTaskName("DummyTransformer");
    pyTask.setTimeout(pyTimeout);

    CommitTransformJobReq req =
        new CommitTransformJobReq(0L, Arrays.asList(sqlTask, pyTask), ExportType.LOG);
    req.setStopOnFailure(stopOnFailure);
    if (schedule != null) {
      req.setSchedule(schedule);
    }
    return new Job(jobId, req);
  }

  @SuppressWarnings("unchecked")
  private static JobRunner scheduleWithStageRunner(Job job, Scheduler scheduler, Runner stageRunner)
      throws Exception {
    // Keep parsed Task objects (including timeLimit) intact, while avoiding StatementExecutor
    // and DefaultMetaManager initialization in StreamStageRunner during unit tests.
    job.getStageList().clear();
    JobRunner jobRunner = new JobRunner(job, scheduler);
    jobRunner.start();
    Field runnerListField = JobRunner.class.getDeclaredField("runnerList");
    runnerListField.setAccessible(true);
    ((List<Runner>) runnerListField.get(jobRunner)).add(stageRunner);
    return jobRunner;
  }

  @SuppressWarnings("unchecked")
  private static TransformJobManager createManagerWithJob(Job job, JobRunner runner)
      throws Exception {
    IMetaManager metadata =
        (IMetaManager)
            Proxy.newProxyInstance(
                IMetaManager.class.getClassLoader(),
                new Class<?>[] {IMetaManager.class},
                (proxy, method, args) -> {
                  if (method.getName().equals("getTransformJobs")) {
                    return Collections.emptyList();
                  }
                  throw new AssertionError("Unexpected metadata call: " + method.getName());
                });
    TransformJobManager manager = new TransformJobManager(metadata);
    Field jobMapField = TransformJobManager.class.getDeclaredField("jobMap");
    jobMapField.setAccessible(true);
    ((Map<Long, Job>) jobMapField.get(manager)).put(job.getJobId(), job);

    Field runnerMapField = TransformJobManager.class.getDeclaredField("jobRunnerMap");
    runnerMapField.setAccessible(true);
    ((Map<Long, JobRunner>) runnerMapField.get(manager)).put(job.getJobId(), runner);
    return manager;
  }

  private static void await(CountDownLatch latch, int seconds) {
    try {
      assertTrue("Timed out waiting for latch", latch.await(seconds, TimeUnit.SECONDS));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  @Test(timeout = 15000)
  public void taskTimeoutRetainsWorkerUntilStageExits() throws Exception {
    // Single Quartz worker thread to prove that timeout releases the thread for subsequent jobs.
    Scheduler scheduler = createScheduler(1);

    Job timedOutJob = newJob(101L, 1L, 250L, null, true);
    CountDownLatch job1Entered = new CountDownLatch(1);
    CountDownLatch job1Done = new CountDownLatch(1);
    CountDownLatch blockForever = managedLatch();
    AtomicBoolean interruptedInStage = new AtomicBoolean(false);
    AtomicBoolean tempTableClearedAfterTimeout = new AtomicBoolean(false);

    scheduler
        .getListenerManager()
        .addJobListener(
            new JobListenerSupport() {
              @Override
              public String getName() {
                return "job1-done";
              }

              @Override
              public void jobWasExecuted(
                  JobExecutionContext context, JobExecutionException jobException) {
                Job executed = (Job) context.getMergedJobDataMap().get("job");
                if (executed.getJobId() == timedOutJob.getJobId()) {
                  tempTableClearedAfterTimeout.set(
                      ExecutionMetaManager.getTempTableNames().isEmpty());
                  job1Done.countDown();
                }
              }
            });

    timedOutJob.getPyTables().add("alias_a");
    scheduleWithStageRunner(
        timedOutJob,
        scheduler,
        new Runner() {
          @Override
          public void start() {}

          @Override
          public void run() throws TransformException {
            job1Entered.countDown();
            try {
              blockForever.await();
            } catch (InterruptedException e) {
              interruptedInStage.set(true);
              throw new TransformException("Stage interrupted", e);
            }
          }

          @Override
          public void close() {}

          @Override
          public boolean scheduled() {
            return false;
          }
        });

    scheduler.start();
    await(job1Entered, 5);

    // Schedule an independent job on the same single-thread scheduler while job1 is stuck.
    Job healthyJob = newJob(102L, 0L, 0L, null, true);
    CountDownLatch job2Completed = new CountDownLatch(1);
    scheduleWithStageRunner(
        healthyJob,
        scheduler,
        new Runner() {
          @Override
          public void start() {}

          @Override
          public void run() {
            job2Completed.countDown();
          }

          @Override
          public void close() {}

          @Override
          public boolean scheduled() {
            return false;
          }
        });

    Thread.sleep(500);
    assertEquals("A pending stage retains its execution", 1L, job1Done.getCount());
    assertEquals("The scheduler worker must remain occupied", 1L, job2Completed.getCount());
    assertFalse("Cancellation must not interrupt a reusable worker", interruptedInStage.get());
    blockForever.countDown();
    await(job1Done, 5);
    assertEquals(JobState.JOB_FAILING, timedOutJob.getState());
    assertNotNull(timedOutJob.getException());
    assertTrue(
        "Unexpected exception message: " + timedOutJob.getException().getMessage(),
        timedOutJob.getException().getMessage().toLowerCase().contains("timed out"));
    assertTrue(
        "ExecutionMetaManager ThreadLocal must be cleared after timeout",
        tempTableClearedAfterTimeout.get());

    // Job2 must now acquire the freed Quartz worker thread and complete without waiting.
    await(job2Completed, 5);
  }

  @Test(timeout = 15000)
  public void stageRunnerTimeoutOverridesLargerJobTimeout() throws Exception {
    Scheduler scheduler = createScheduler(1);
    // Job tasks have a large 20s timeout total, while the stage itself has a tighter 200ms limit.
    Job job = newJob(103L, 10000L, 10000L, null, true);
    CountDownLatch done = new CountDownLatch(1);
    CountDownLatch blockForever = managedLatch();

    scheduler
        .getListenerManager()
        .addJobListener(
            new JobListenerSupport() {
              @Override
              public String getName() {
                return "tight-stage-timeout";
              }

              @Override
              public void jobWasExecuted(
                  JobExecutionContext context, JobExecutionException jobException) {
                done.countDown();
              }
            });

    scheduleWithStageRunner(
        job,
        scheduler,
        new Runner() {
          @Override
          public void start() {}

          @Override
          public void run() throws TransformException {
            try {
              while (!blockForever.await(10, TimeUnit.MILLISECONDS))
                TransformExecution.current().check();
            } catch (InterruptedException e) {
              throw new TransformException("Interrupted", e);
            }
          }

          @Override
          public void close() {}

          @Override
          public boolean scheduled() {
            return false;
          }

          @Override
          public long getTimeoutMillis() {
            return 200L;
          }
        });

    long startNanos = System.nanoTime();
    scheduler.start();
    await(done, 5);
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    assertTrue("Expected stage timeout in ~200ms, elapsedMs=" + elapsedMs, elapsedMs < 3000);
    assertNotNull(job.getException());
    assertTrue(job.getException().getMessage().toLowerCase().contains("timed out"));
  }

  @Test(timeout = 15000)
  public void timeoutWithStopOnFailureFalseAllowsNextScheduledExecutionToSucceed()
      throws Exception {
    Scheduler scheduler = createScheduler(1);
    Job job = newJob(104L, 1L, 250L, "every 1 second", false);

    AtomicInteger attempts = new AtomicInteger();
    CountDownLatch blockFirstRun = managedLatch();
    CountDownLatch secondRunSucceeded = new CountDownLatch(1);

    JobRunner jobRunner =
        scheduleWithStageRunner(
            job,
            scheduler,
            new Runner() {
              @Override
              public void start() {}

              @Override
              public void run() throws TransformException {
                if (attempts.incrementAndGet() == 1) {
                  try {
                    while (!blockFirstRun.await(10, TimeUnit.MILLISECONDS))
                      TransformExecution.current().check();
                  } catch (InterruptedException e) {
                    throw new TransformException("First execution interrupted on timeout", e);
                  }
                } else {
                  secondRunSucceeded.countDown();
                }
              }

              @Override
              public void close() {}

              @Override
              public boolean scheduled() {
                return false;
              }
            });

    scheduler.start();
    await(secondRunSucceeded, 5);
    jobRunner.close();

    assertTrue("Expected at least 2 executions, got " + attempts.get(), attempts.get() >= 2);
  }

  @Test(timeout = 15000)
  public void cooperativeCancelClosesPromptlyWithoutInterruptingCleanup() throws Exception {
    Scheduler scheduler = createScheduler(2);
    AtomicBoolean cleanupInterrupted = new AtomicBoolean(false);
    AtomicInteger cleanupCount = new AtomicInteger();
    scheduler.setJobFactory(
        (bundle, ignored) ->
            new ScheduledJob() {
              @Override
              protected void clearTempTables(Job job) {
                cleanupCount.incrementAndGet();
                cleanupInterrupted.set(Thread.currentThread().isInterrupted());
              }
            });

    // No timeout configured; stuck execution must still abort promptly when cancelled.
    Job stuckJob = newJob(105L, 0L, 0L, null, true);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch blockForever = managedLatch();

    JobRunner jobRunner =
        scheduleWithStageRunner(
            stuckJob,
            scheduler,
            new Runner() {
              @Override
              public void start() {}

              @Override
              public void run() throws TransformException {
                entered.countDown();
                try {
                  while (!blockForever.await(10, TimeUnit.MILLISECONDS))
                    TransformExecution.current().check();
                } catch (InterruptedException e) {
                  throw new TransformException("Cancelled during stage execution", e);
                }
              }

              @Override
              public void close() {}

              @Override
              public boolean scheduled() {
                return false;
              }
            });

    TransformJobManager manager = createManagerWithJob(stuckJob, jobRunner);
    scheduler.start();
    await(entered, 5);

    long cancelStart = System.nanoTime();
    assertTrue(manager.cancel(stuckJob.getJobId()));
    long cancelElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - cancelStart);

    assertTrue(
        "Expected cooperative cancellation to reach the stage boundary promptly, elapsedMs="
            + cancelElapsedMs,
        cancelElapsedMs < 3000);
    assertEquals(JobState.JOB_CLOSED, manager.queryJobState(stuckJob.getJobId()));
    assertEquals(1, cleanupCount.get());
    assertFalse(
        "Temporary-table cleanup must not see a stale interrupt flag", cleanupInterrupted.get());
  }

  @Test(timeout = 15000)
  public void scheduledEveryJobDoesNotOverlapAndSkipsOverdueCatchUpRuns() throws Exception {
    assertTrue(ScheduledJob.class.isAnnotationPresent(DisallowConcurrentExecution.class));

    // 4 worker threads ensure non-overlap is not caused by thread starvation.
    cn.edu.tsinghua.iginx.conf.Config config =
        cn.edu.tsinghua.iginx.conf.ConfigDescriptor.getInstance().getConfig();
    int previous = config.getTransformTaskThreadPoolSize();
    Scheduler scheduler;
    try {
      config.setTransformTaskThreadPoolSize(4);
      scheduler = JobRunner.getDefaultTransformScheduler();
      schedulers.add(scheduler);
    } finally {
      config.setTransformTaskThreadPoolSize(previous);
    }
    assertEquals(4, scheduler.getMetaData().getThreadPoolSize());
    Job job = newJob(201L, 0L, 0L, "every 1 second", true);

    AtomicReference<Long> scheduledTime = new AtomicReference<>();
    List<Long> acceptedSlots = new CopyOnWriteArrayList<>();
    List<Long> finishedAt = new CopyOnWriteArrayList<>();
    scheduler
        .getListenerManager()
        .addJobListener(
            new JobListenerSupport() {
              @Override
              public String getName() {
                return "record-scheduled-slot";
              }

              @Override
              public void jobToBeExecuted(JobExecutionContext context) {
                scheduledTime.set(context.getScheduledFireTime().getTime());
              }
            });
    AtomicInteger startedCount = new AtomicInteger();
    AtomicInteger inFlight = new AtomicInteger();
    AtomicInteger maxConcurrent = new AtomicInteger();
    List<Long> startNanos = new CopyOnWriteArrayList<>();
    List<Long> endNanos = new CopyOnWriteArrayList<>();
    CountDownLatch firstEntered = new CountDownLatch(1);
    CountDownLatch firstRelease = managedLatch();
    CountDownLatch secondDone = new CountDownLatch(2);

    JobRunner jobRunner =
        scheduleWithStageRunner(
            job,
            scheduler,
            new Runner() {
              @Override
              public void start() {}

              @Override
              public void run() {
                int runIndex = startedCount.incrementAndGet();
                int current = inFlight.incrementAndGet();
                maxConcurrent.accumulateAndGet(current, Math::max);
                startNanos.add(System.nanoTime());
                acceptedSlots.add(scheduledTime.get());
                try {
                  if (runIndex == 1) {
                    firstEntered.countDown();
                    await(firstRelease, 10);
                  }
                } finally {
                  endNanos.add(System.nanoTime());
                  finishedAt.add(System.currentTimeMillis());
                  inFlight.decrementAndGet();
                  secondDone.countDown();
                }
              }

              @Override
              public void close() {}

              @Override
              public boolean scheduled() {
                return false;
              }
            });

    scheduler.start();
    await(firstEntered, 5);

    // Hold execution #1 for 1.4s across the t+1s scheduled tick.
    while (System.nanoTime() - startNanos.get(0) < TimeUnit.MILLISECONDS.toNanos(1400))
      Thread.sleep(10);
    assertEquals(1, startedCount.get());
    assertEquals(1, inFlight.get());
    assertEquals(1, maxConcurrent.get());
    assertEquals(JobState.JOB_RUNNING, job.getState());

    // Compare the accepted scheduled slot with completion, independent of scheduler startup delay.
    firstRelease.countDown();
    await(secondDone, 5);
    jobRunner.close();

    assertEquals(1, maxConcurrent.get());
    assertTrue(endNanos.get(0) <= startNanos.get(1));
    assertTrue(
        "The actual overrun must last at least 1.4s",
        TimeUnit.NANOSECONDS.toMillis(endNanos.get(0) - startNanos.get(0)) >= 1400);
    assertTrue(
        "The accepted second slot must be after the previous execution, not an overdue tick",
        acceptedSlots.get(1) > finishedAt.get(0));
    assertEquals(
        "Expected no immediate catch-up burst right after execution #1 finished",
        2,
        startedCount.get());
  }

  @Test(timeout = 15000)
  public void scheduledCronJobDoesNotOverlapAndSkipsOverdueCatchUpRuns() throws Exception {
    Scheduler scheduler = createScheduler(4);
    Job job = newJob(202L, 0L, 0L, "(* * * * * ?)", true);

    AtomicInteger startedCount = new AtomicInteger();
    AtomicInteger inFlight = new AtomicInteger();
    AtomicInteger maxConcurrent = new AtomicInteger();
    List<Long> startNanos = new CopyOnWriteArrayList<>();
    List<Long> endNanos = new CopyOnWriteArrayList<>();
    CountDownLatch firstEntered = new CountDownLatch(1);
    CountDownLatch firstRelease = managedLatch();
    CountDownLatch secondDone = new CountDownLatch(2);

    JobRunner jobRunner =
        scheduleWithStageRunner(
            job,
            scheduler,
            new Runner() {
              @Override
              public void start() {}

              @Override
              public void run() {
                int runIndex = startedCount.incrementAndGet();
                int current = inFlight.incrementAndGet();
                maxConcurrent.accumulateAndGet(current, Math::max);
                startNanos.add(System.nanoTime());
                try {
                  if (runIndex == 1) {
                    firstEntered.countDown();
                    await(firstRelease, 10);
                  }
                } finally {
                  endNanos.add(System.nanoTime());
                  inFlight.decrementAndGet();
                  secondDone.countDown();
                }
              }

              @Override
              public void close() {}

              @Override
              public boolean scheduled() {
                return false;
              }
            });

    scheduler.start();
    await(firstEntered, 5);

    Thread.sleep(2300);
    assertEquals(1, startedCount.get());
    assertEquals(1, inFlight.get());
    assertEquals(1, maxConcurrent.get());

    firstRelease.countDown();
    await(secondDone, 5);
    jobRunner.close();

    assertEquals(1, maxConcurrent.get());
    assertTrue(endNanos.get(0) <= startNanos.get(1));
    assertEquals(2, startedCount.get());
  }

  @Test(timeout = 15000)
  public void jobRunnerBeginExecutionRejectsDirectConcurrentInvocationAndMarksSkipped()
      throws Exception {
    Scheduler scheduler = createScheduler(2);
    Job job = newJob(203L, 0L, 0L, null, true);

    AtomicReference<JobExecutionContext> capturedContext = new AtomicReference<>();
    scheduler
        .getListenerManager()
        .addJobListener(
            new JobListenerSupport() {
              @Override
              public String getName() {
                return "capture-context";
              }

              @Override
              public void jobToBeExecuted(JobExecutionContext context) {
                capturedContext.set(context);
              }
            });

    AtomicInteger startedCount = new AtomicInteger();
    AtomicInteger maxConcurrent = new AtomicInteger();
    AtomicInteger inFlight = new AtomicInteger();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = managedLatch();
    CountDownLatch finished = new CountDownLatch(1);

    scheduleWithStageRunner(
        job,
        scheduler,
        new Runner() {
          @Override
          public void start() {}

          @Override
          public void run() {
            startedCount.incrementAndGet();
            int current = inFlight.incrementAndGet();
            maxConcurrent.accumulateAndGet(current, Math::max);
            entered.countDown();
            try {
              await(release, 10);
            } finally {
              inFlight.decrementAndGet();
              finished.countDown();
            }
          }

          @Override
          public void close() {}

          @Override
          public boolean scheduled() {
            return false;
          }
        });

    scheduler.start();
    await(entered, 5);
    assertNotNull(capturedContext.get());

    Future<?> overlapping =
        executor.submit(
            () -> {
              try {
                new ScheduledJob().execute(capturedContext.get());
              } catch (JobExecutionException e) {
                throw new RuntimeException(e);
              }
            });
    overlapping.get(5, TimeUnit.SECONDS);

    assertEquals(1, startedCount.get());
    assertEquals(1, maxConcurrent.get());
    assertEquals(1, inFlight.get());
    assertEquals(Boolean.TRUE, capturedContext.get().get(ScheduledJob.EXECUTION_SKIPPED_KEY));

    release.countDown();
    await(finished, 5);
  }

  @Test(timeout = 15000)
  public void skippedExecutionDoesNotRetriggerPartialFailureTransition() throws Exception {
    Scheduler scheduler = createScheduler(2);
    Job job = newJob(204L, 0L, 0L, "every 10 second", false);
    AtomicReference<JobExecutionContext> capturedContext = new AtomicReference<>();
    CountDownLatch done = new CountDownLatch(1);
    scheduler
        .getListenerManager()
        .addJobListener(
            new JobListenerSupport() {
              @Override
              public String getName() {
                return "capture-for-listener";
              }

              @Override
              public void jobWasExecuted(
                  JobExecutionContext context, JobExecutionException jobException) {
                capturedContext.set(context);
                done.countDown();
              }
            });

    JobRunner jobRunner =
        scheduleWithStageRunner(
            job,
            scheduler,
            new Runner() {
              @Override
              public void start() {}

              @Override
              public void run() {}

              @Override
              public void close() {}

              @Override
              public boolean scheduled() {
                return false;
              }
            });

    scheduler.start();
    await(done, 5);

    // Simulate a prior partial failure and a subsequent skipped overdue trigger completion.
    JobExecutionContext skippedContext = capturedContext.get();
    skippedContext.put(ScheduledJob.EXECUTION_SKIPPED_KEY, Boolean.TRUE);
    job.setState(JobState.JOB_IDLE);
    job.setException(new TransformException("earlier failure"));

    TransformTriggerListener listener = new TransformTriggerListener();
    listener.triggerComplete(
        skippedContext.getTrigger(), skippedContext, Trigger.CompletedExecutionInstruction.NOOP);

    // State must remain untouched because this execution was skipped.
    assertEquals(JobState.JOB_IDLE, job.getState());
    AtomicInteger completed = new AtomicInteger();
    TransformTriggerListener terminalListener =
        new TransformTriggerListener() {
          @Override
          protected void removeCompletedJob(long jobId) {
            completed.incrementAndGet();
          }
        };
    Trigger exhausted = org.quartz.TriggerBuilder.newTrigger().withIdentity("exhausted").build();
    assertNull(exhausted.getNextFireTime());
    terminalListener.triggerComplete(
        exhausted, skippedContext, Trigger.CompletedExecutionInstruction.NOOP);
    assertEquals(JobState.JOB_PARTIALLY_FAILED, job.getState());
    assertEquals("earlier failure", job.getException().getMessage());
    terminalListener.triggerComplete(
        exhausted, skippedContext, Trigger.CompletedExecutionInstruction.NOOP);
    assertEquals("Final cleanup/callback runs once", 1, completed.get());
    jobRunner.close();
  }

  @Test
  public void recurringTriggersUseNonCatchupMisfireInstructions() {
    Trigger everySecond = JobScheduleTriggerMaker.getTrigger("every 5 second", 1L);
    assertEquals(
        SimpleTrigger.MISFIRE_INSTRUCTION_RESCHEDULE_NEXT_WITH_REMAINING_COUNT,
        everySecond.getMisfireInstruction());

    Trigger restoredEvery =
        TriggerDescriptor.fromTriggerDescriptor(TriggerDescriptor.toTriggerDescriptor(everySecond));
    assertNotNull(restoredEvery);
    assertEquals(
        SimpleTrigger.MISFIRE_INSTRUCTION_RESCHEDULE_NEXT_WITH_REMAINING_COUNT,
        restoredEvery.getMisfireInstruction());

    Trigger everyMonth = JobScheduleTriggerMaker.getTrigger("every 1 month", 2L);
    assertEquals(
        CalendarIntervalTrigger.MISFIRE_INSTRUCTION_DO_NOTHING, everyMonth.getMisfireInstruction());

    Trigger cron = JobScheduleTriggerMaker.getTrigger("(0/5 * * * * ?)", 3L);
    assertEquals(CronTrigger.MISFIRE_INSTRUCTION_DO_NOTHING, cron.getMisfireInstruction());

    Trigger restoredCron =
        TriggerDescriptor.fromTriggerDescriptor(TriggerDescriptor.toTriggerDescriptor(cron));
    assertNotNull(restoredCron);
    assertEquals(CronTrigger.MISFIRE_INSTRUCTION_DO_NOTHING, restoredCron.getMisfireInstruction());

    Trigger weekly = JobScheduleTriggerMaker.getTrigger("every '12:00:00' at mon,wed", 4L);
    assertEquals(CronTrigger.MISFIRE_INSTRUCTION_DO_NOTHING, weekly.getMisfireInstruction());

    // One-shot schedules must preserve FIRE_NOW so delayed single executions are not dropped.
    Trigger after = JobScheduleTriggerMaker.getTrigger("after 5 second", 5L);
    assertEquals(SimpleTrigger.MISFIRE_INSTRUCTION_FIRE_NOW, after.getMisfireInstruction());

    Trigger at = JobScheduleTriggerMaker.getTrigger("at '2099-12-31 23:59:59'", 6L);
    assertEquals(SimpleTrigger.MISFIRE_INSTRUCTION_FIRE_NOW, at.getMisfireInstruction());
  }

  @Test
  public void staleWatchdogCannotCancelTheFollowingStageOrExecution() throws Exception {
    TransformExecution first = new TransformExecution();
    Object oldStage = first.beginStage();
    first.endStage(oldStage);
    Object nextStage = first.beginStage();
    first.timeout(oldStage, "stale timeout");
    first.check();
    first.endStage(nextStage);
    TransformExecution second = new TransformExecution();
    first.cancel("old execution cancelled");
    second.check();
    assertNull(second.getCancellation());
  }

  @Test(timeout = 15000)
  public void cancellationRetainsOwnershipUntilTemporaryTableCleanupCompletes() throws Exception {
    Scheduler scheduler = createScheduler(2);
    CountDownLatch cleanupEntered = managedLatch();
    CountDownLatch cleanupRelease = managedLatch();
    AtomicBoolean interrupted = new AtomicBoolean();
    scheduler.setJobFactory(
        (bundle, ignored) ->
            new ScheduledJob() {
              @Override
              protected void clearTempTables(Job job) {
                cleanupEntered.countDown();
                await(cleanupRelease, 10);
                interrupted.set(Thread.currentThread().isInterrupted());
              }
            });
    Job job = newJob(205L, 0L, 0L, null, true);
    JobRunner runner =
        scheduleWithStageRunner(
            job,
            scheduler,
            new Runner() {
              public void start() {}

              public void run() {}

              public void close() {}

              public boolean scheduled() {
                return false;
              }
            });
    TransformJobManager manager = createManagerWithJob(job, runner);
    scheduler.start();
    await(cleanupEntered, 5);
    assertFalse("Cleanup still owns the execution", runner.beginExecution());
    Future<Boolean> cancel = executor.submit(() -> manager.cancel(job.getJobId()));
    Thread.sleep(150);
    assertFalse(cancel.isDone());
    assertEquals(JobState.JOB_CLOSING, manager.queryJobState(job.getJobId()));
    cleanupRelease.countDown();
    assertTrue(cancel.get(5, TimeUnit.SECONDS));
    assertEquals(JobState.JOB_CLOSED, manager.queryJobState(job.getJobId()));
    assertFalse(interrupted.get());
    assertFalse("A late trigger cannot reopen a closed job", runner.beginExecution());
  }
}
