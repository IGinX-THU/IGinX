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
package cn.edu.tsinghua.iginx.metadata.storage.etcd;

import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.KeyValue;
import io.etcd.jetcd.Watch;
import io.etcd.jetcd.kv.GetResponse;
import io.etcd.jetcd.options.GetOption;
import io.etcd.jetcd.options.WatchOption;
import io.etcd.jetcd.watch.WatchEvent;
import io.etcd.jetcd.watch.WatchResponse;
import io.grpc.Status;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Keeps one etcd prefix watched for the lifetime of the meta storage.
 *
 * <p>jetcd 0.5.11 gives up on a watch for good in several cases: a listener that throws makes gRPC
 * cancel the stream, a halt error closes the watcher, and a re-created watch that the server
 * rejects (for example with "invalid auth token" after a member restart) only reports an error.
 * Before this class, the listeners of {@link ETCDMetaStorage} ignored these errors, so a node
 * silently stopped seeing new fragments and storage units.
 *
 * <p>This class lists the prefix, then watches it from the next revision. Each event is handed to
 * the handler on its own; an exception is logged and does not end the watch. Whenever the watch
 * fails, is cancelled or is closed by jetcd, it is re-created after a backoff: the prefix is listed
 * again (this unary call also lets jetcd refresh an expired token), the difference to the last
 * known state is handed to the handler as PUT and DELETE events in revision order, and a new watch
 * starts right after the listed revision. While the configured etcd account cannot authenticate
 * (for example while etcd authentication is disabled), the list fails and is retried with
 * exponential backoff until it succeeds. The client keeps its credentials; it never falls back to
 * anonymous access.
 */
final class EtcdPrefixWatch implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(EtcdPrefixWatch.class);

  static final long MIN_BACKOFF_MS = 500;

  static final long MAX_BACKOFF_MS = 30_000;

  private static final long LIST_TIMEOUT_SECONDS = 30;

  private static final KeyValue ABSENT =
      new KeyValue(io.etcd.jetcd.api.KeyValue.getDefaultInstance(), ByteSequence.EMPTY);

  private final Client client;

  private final String prefix;

  private final Consumer<WatchEvent> handler;

  private final ScheduledExecutorService scheduler;

  private final Object lock = new Object();

  // guarded by lock
  private final Map<ByteSequence, KeyValue> known = new HashMap<>();

  private boolean seeded = false;

  private boolean closed = false;

  private boolean restartPending = false;

  private long generation = 0;

  private long backoffMs = MIN_BACKOFF_MS;

  private long startedAtNanos = 0;

  private Watch.Watcher watcher;

  private long restarts = 0;

  EtcdPrefixWatch(
      Client client,
      String prefix,
      Consumer<WatchEvent> handler,
      ScheduledExecutorService scheduler) {
    this.client = client;
    this.prefix = prefix;
    this.handler = handler;
    this.scheduler = scheduler;
  }

  /** Lists the prefix and starts watching; failures are retried in the background. */
  void start() {
    try {
      resync();
    } catch (Exception e) {
      LOGGER.warn("cannot start etcd watch on {}: {}", prefix, describe(e));
      scheduleRestart();
    }
  }

  /** Number of times the watch has been re-created (for tests and diagnostics). */
  long restarts() {
    synchronized (lock) {
      return restarts;
    }
  }

  @Override
  public void close() {
    Watch.Watcher toClose;
    synchronized (lock) {
      closed = true;
      generation++;
      toClose = watcher;
      watcher = null;
    }
    closeQuietly(toClose);
  }

  private void resync() throws Exception {
    ByteSequence key = ByteSequence.from(prefix.getBytes());
    GetResponse response =
        client
            .getKVClient()
            .get(key, GetOption.newBuilder().withPrefix(key).build())
            .get(LIST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    long revision = response.getHeader().getRevision();
    Watch.Watcher old;
    synchronized (lock) {
      if (closed) {
        return;
      }
      Map<ByteSequence, KeyValue> current = new HashMap<>();
      for (KeyValue kv : response.getKvs()) {
        current.put(kv.getKey(), kv);
      }
      if (seeded) {
        for (WatchEvent event : difference(current, revision)) {
          dispatch(event);
        }
      }
      known.clear();
      known.putAll(current);
      seeded = true;
      old = watcher;
      long watchGeneration = ++generation;
      watcher =
          client
              .getWatchClient()
              .watch(
                  key,
                  WatchOption.newBuilder()
                      .withPrefix(key)
                      .withPrevKV(true)
                      .withRevision(revision + 1)
                      .build(),
                  listener(watchGeneration));
      startedAtNanos = System.nanoTime();
    }
    closeQuietly(old);
  }

  /** Changes between the last known state and {@code current}, in revision order. */
  private List<WatchEvent> difference(Map<ByteSequence, KeyValue> current, long revision) {
    List<WatchEvent> puts = new ArrayList<>();
    for (KeyValue kv : current.values()) {
      KeyValue before = known.get(kv.getKey());
      if (before == null || before.getModRevision() != kv.getModRevision()) {
        puts.add(new WatchEvent(kv, before == null ? ABSENT : before, WatchEvent.EventType.PUT));
      }
    }
    puts.sort(Comparator.comparingLong(e -> e.getKeyValue().getModRevision()));
    List<WatchEvent> events = new ArrayList<>(puts);
    for (KeyValue before : known.values()) {
      if (!current.containsKey(before.getKey())) {
        KeyValue tombstone =
            new KeyValue(
                io.etcd.jetcd.api.KeyValue.newBuilder()
                    .setKey(com.google.protobuf.ByteString.copyFrom(before.getKey().getBytes()))
                    .setModRevision(revision)
                    .build(),
                ByteSequence.EMPTY);
        events.add(new WatchEvent(tombstone, before, WatchEvent.EventType.DELETE));
      }
    }
    if (!events.isEmpty()) {
      LOGGER.info(
          "etcd watch on {} recovered; replaying {} change(s) missed while it was down",
          prefix,
          events.size());
    }
    return events;
  }

  private Watch.Listener listener(long watchGeneration) {
    return new Watch.Listener() {
      @Override
      public void onNext(WatchResponse response) {
        synchronized (lock) {
          if (closed || watchGeneration != generation) {
            return;
          }
          for (WatchEvent event : response.getEvents()) {
            if (event.getEventType() == WatchEvent.EventType.PUT) {
              known.put(event.getKeyValue().getKey(), event.getKeyValue());
            } else if (event.getEventType() == WatchEvent.EventType.DELETE) {
              known.remove(event.getKeyValue().getKey());
            }
            dispatch(event);
          }
        }
      }

      @Override
      public void onError(Throwable throwable) {
        if (isCurrent(watchGeneration)) {
          LOGGER.warn(
              "etcd watch on {} failed, it will be re-created: {}", prefix, describe(throwable));
          scheduleRestart();
        }
      }

      @Override
      public void onCompleted() {
        if (isCurrent(watchGeneration)) {
          LOGGER.warn("etcd watch on {} was closed by the client, it will be re-created", prefix);
          scheduleRestart();
        }
      }
    };
  }

  private boolean isCurrent(long watchGeneration) {
    synchronized (lock) {
      return !closed && watchGeneration == generation;
    }
  }

  // called with lock held
  private void dispatch(WatchEvent event) {
    try {
      handler.accept(event);
    } catch (Throwable t) {
      // Never let a handler failure reach gRPC: it would cancel the watch stream.
      LOGGER.error(
          "failed to apply etcd {} event for key {}",
          event.getEventType(),
          event.getKeyValue().getKey().toString(java.nio.charset.StandardCharsets.UTF_8),
          t);
    }
  }

  private void scheduleRestart() {
    Watch.Watcher old;
    long delay;
    synchronized (lock) {
      if (closed || restartPending) {
        return;
      }
      restartPending = true;
      generation++; // late callbacks of the failed watch are ignored from now on
      old = watcher;
      watcher = null;
      if (startedAtNanos != 0
          && System.nanoTime() - startedAtNanos > TimeUnit.MILLISECONDS.toNanos(MAX_BACKOFF_MS)) {
        backoffMs = MIN_BACKOFF_MS; // the last watch was healthy for a while
      }
      delay = backoffMs;
      backoffMs = Math.min(backoffMs * 2, MAX_BACKOFF_MS);
    }
    closeQuietly(old);
    try {
      scheduler.schedule(this::restart, delay, TimeUnit.MILLISECONDS);
    } catch (java.util.concurrent.RejectedExecutionException e) {
      LOGGER.debug("etcd watch on {} not re-created: scheduler stopped", prefix);
    }
  }

  private void restart() {
    synchronized (lock) {
      restartPending = false;
      if (closed) {
        return;
      }
      restarts++;
    }
    try {
      resync();
    } catch (Exception e) {
      LOGGER.warn("cannot re-create etcd watch on {} yet: {}", prefix, describe(e));
      scheduleRestart();
    }
  }

  private static void closeQuietly(Watch.Watcher watcher) {
    if (watcher == null) {
      return;
    }
    try {
      watcher.close();
    } catch (Exception e) {
      LOGGER.debug("ignore error when closing an etcd watcher", e);
    }
  }

  /** gRPC code and description only: never the request, which may carry credentials. */
  private static String describe(Throwable t) {
    Throwable cause = t;
    while (cause.getCause() != null
        && (cause instanceof java.util.concurrent.ExecutionException
            || cause instanceof java.util.concurrent.CompletionException)) {
      cause = cause.getCause();
    }
    Status status = Status.fromThrowable(cause);
    if (status.getCode() == Status.Code.UNKNOWN) {
      return cause.getClass().getSimpleName() + ": " + cause.getMessage();
    }
    return status.getCode() + " " + status.getDescription();
  }
}
