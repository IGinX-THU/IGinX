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
package cn.edu.tsinghua.iginx.engine.physical.storage.reconnect;

import cn.edu.tsinghua.iginx.engine.physical.PhysicalEngineImpl;
import cn.edu.tsinghua.iginx.metadata.DefaultMetaManager;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import java.util.Collections;
import java.util.Date;
import org.quartz.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@DisallowConcurrentExecution
@PersistJobDataAfterExecution
public class ReconnectJob implements Job {

  private static final Logger LOGGER = LoggerFactory.getLogger(ReconnectJob.class);

  @Override
  public void execute(JobExecutionContext context) throws JobExecutionException {
    DefaultMetaManager metaManager = DefaultMetaManager.getInstance();
    StorageReconnectionManager storageReconnectionManager =
        StorageReconnectionManager.getInstance();

    JobDataMap jobDataMap = context.getJobDetail().getJobDataMap();
    StorageEngineMeta meta = (StorageEngineMeta) jobDataMap.get("storageEngineMeta");

    ReconnectState state = storageReconnectionManager.getReconnectState(meta);
    if (state == null || !state.getJobDetail().getKey().equals(context.getJobDetail().getKey()))
      return;
    if (metaManager.getStorageEngine(meta.getId()) == null) {
      storageReconnectionManager.finish(meta, state);
      return;
    }
    try {
      if (PhysicalEngineImpl.getInstance().getStorageManager().addStorage(meta)
          && metaManager.publishStorageConnections(Collections.singletonList(meta))
          && metaManager.isStorageEngineInConnection(meta.getId())) {
        LOGGER.info(
            "Reconnected IGinX {} to engine {} on {}:{}",
            metaManager.getIginxId(),
            meta.getId(),
            meta.getIp(),
            meta.getPort());
        storageReconnectionManager.finish(meta, state);
        // its replica storage units may have missed writes while it was away
        cn.edu.tsinghua.iginx.engine.physical.storage.execute.StoragePhysicalTaskExecutor
            .getInstance()
            .getReplicaRepairer()
            .kick();
        return;
      }
    } catch (RuntimeException e) {
      LOGGER.warn("Storage reconnect failed for engine {}", meta.getId(), e);
    }
    if (storageReconnectionManager.getReconnectState(meta) != state) return;

    // 重新调度任务
    try {
      String triggerId = "trigger_reconnect_" + meta.getId() + "_" + System.currentTimeMillis();
      Trigger newTrigger =
          TriggerBuilder.newTrigger()
              .forJob(context.getJobDetail().getKey())
              .withIdentity(triggerId, "storageReconnectGroup")
              .startAt(new Date(System.currentTimeMillis() + state.calculateNextInterval() * 1000))
              .build();
      // The current one-shot trigger may already have fired. Attach a fresh trigger
      // before Quartz disposes the job instead of replacing a completed trigger.
      context.getScheduler().scheduleJob(newTrigger);
      LOGGER.info("Scheduled next reconnection attempt for {}", meta);
    } catch (SchedulerException e) {
      if (storageReconnectionManager.getReconnectState(meta) == state) {
        LOGGER.error("Cannot schedule next attempt for engine {}", meta.getId(), e);
        storageReconnectionManager.finish(meta, state);
        storageReconnectionManager.addStorageEngine(meta);
      }
    }
  }
}
