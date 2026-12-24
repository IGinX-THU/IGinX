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
package cn.edu.tsinghua.iginx.metadata.storage.zk;

import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The ephemeral nodes that announce this IGinX to the cluster.
 *
 * <p>ZooKeeper deletes them once it has not heard from this process for the session timeout. The
 * process may well be alive: a long garbage collection under heavy queries, a suspended virtual
 * machine or a network outage is enough. Curator then opens a new session but does not create the
 * nodes again, so they are remembered here and restored under the new session, at the same paths:
 * the id of this IGinX is part of them and is used all over the metadata.
 */
final class EphemeralNodes {

  private static final Logger LOGGER = LoggerFactory.getLogger(EphemeralNodes.class);

  private static final long RETRY_INTERVAL_MS = 1000;

  private final CuratorFramework client;

  /** Written under the lock of this object, together with the nodes themselves. */
  private final Map<String, byte[]> published = new ConcurrentHashMap<>();

  /** Listeners must not block the thread that Curator reports connection states on. */
  private final ScheduledExecutorService restorer =
      Executors.newSingleThreadScheduledExecutor(
          task -> {
            Thread thread = new Thread(task, "ZooKeeper-EphemeralNodes");
            thread.setDaemon(true);
            return thread;
          });

  EphemeralNodes(CuratorFramework client) {
    this.client = client;
    client
        .getConnectionStateListenable()
        .addListener(
            (curator, state) -> {
              if (state == ConnectionState.LOST) {
                LOGGER.warn(
                    "the ZooKeeper session expired, the nodes of this IGinX are deleted until it"
                        + " reconnects: {}",
                    published.keySet());
              } else if (state == ConnectionState.RECONNECTED) {
                restorer.execute(this::restore);
              }
            });
  }

  boolean contains(String path) {
    return published.containsKey(path);
  }

  synchronized void publish(String path, byte[] data) throws Exception {
    update(path, ignored -> data);
  }

  /**
   * Changes the content of a node.
   *
   * @param change gets what was published last, null if nothing was, and returns what to publish,
   *     null to delete the node
   * @return what was published before, null if nothing was
   */
  synchronized byte[] update(String path, UnaryOperator<byte[]> change) throws Exception {
    byte[] before = published.get(path);
    byte[] data = change.apply(before);
    if (data == null) {
      published.remove(path);
      try {
        client.delete().forPath(path);
      } catch (KeeperException.NoNodeException ignored) {
        // It has expired already.
      }
      return before;
    }
    write(path, data);
    published.put(path, data);
    return before;
  }

  void close() {
    restorer.shutdownNow();
  }

  private synchronized void restore() {
    try {
      for (Map.Entry<String, byte[]> node : published.entrySet()) {
        if (write(node.getKey(), node.getValue())) {
          LOGGER.info("restored {} after the ZooKeeper session expired", node.getKey());
        }
      }
    } catch (Exception e) {
      LOGGER.error("failed to restore the nodes of this IGinX in ZooKeeper, will retry: ", e);
      restorer.schedule(this::restore, RETRY_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }
  }

  /** Returns whether the node had to be created. */
  private boolean write(String path, byte[] data) throws Exception {
    while (true) {
      try {
        Stat stat = client.checkExists().forPath(path);
        if (stat == null) {
          client
              .create()
              .creatingParentsIfNeeded()
              .withMode(CreateMode.EPHEMERAL)
              .forPath(path, data);
          return true;
        }
        if (stat.getEphemeralOwner() == client.getZookeeperClient().getZooKeeper().getSessionId()) {
          if (!Arrays.equals(data, client.getData().forPath(path))) {
            client.setData().forPath(path, data);
          }
          return false;
        }
        // It belongs to the previous session. This side can give a session up before the server
        // does, and the server would then delete the node when it follows.
        client.delete().withVersion(stat.getVersion()).forPath(path);
      } catch (KeeperException.NoNodeException
          | KeeperException.NodeExistsException
          | KeeperException.BadVersionException e) {
        // The node changed in between, or a retried request had been carried out: look again.
        LOGGER.debug("{} changed while it was written: ", path, e);
      }
    }
  }
}
