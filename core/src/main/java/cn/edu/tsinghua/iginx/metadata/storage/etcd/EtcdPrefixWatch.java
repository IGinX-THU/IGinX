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
 * the handler on its own; an exception is logged and does not end the watch or hold back other
 * keys. If the handler applies state ({@code retryFailed}), the failed change is handed to it again
 * after a backoff, together with whatever happened to the key since: the handler always sees the
 * change from the last state it applied to the latest one. A handler that reacts to notifications
 * instead (and must not see one twice) is called once per change. Whenever the watch fails, is
 * cancelled or is closed by jetcd, it is re-created after a backoff: the prefix is listed again
 * (this unary call also lets jetcd refresh an expired token), the difference to the last known
 * state is handed to the handler as PUT and DELETE events in revision order, and a new watch starts
 * right after the listed revision. While the configured etcd account cannot authenticate (for
 * example while etcd authentication is disabled), the list fails and is retried with exponential
 * backoff until it succeeds. The client keeps its credentials; it never falls back to anonymous
 * access.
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

  private final boolean retryFailed;

  private final ScheduledExecutorService scheduler;

  private final Object lock = new Object();

  // guarded by lock: the last state of each key that the handler applied
  private final Map<ByteSequence, KeyValue> known = new HashMap<>();

  // guarded by lock: changes the handler failed to apply, by key
  private final Map<ByteSequence, WatchEvent> failed = new HashMap<>();

  private boolean retryPending = false;

  private long retryBackoffMs = MIN_BACKOFF_MS;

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
      boolean retryFailed,
      ScheduledExecutorService scheduler) {
    this.client = client;
    this.prefix = prefix;
    this.handler = handler;
    this.retryFailed = retryFailed;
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
          deliver(event);
        }
      } else {
        known.putAll(current);
        seeded = true;
      }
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

  /** Changes between the last applied state and {@code current}, in revision order. */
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
    Map<ByteSequence, KeyValue> seen = new HashMap<>(known);
    for (WatchEvent event : failed.values()) {
      // The handler may have applied a part of a failed creation, so it must see the deletion too.
      seen.putIfAbsent(event.getKeyValue().getKey(), lastValue(event));
    }
    for (KeyValue before : seen.values()) {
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
            deliver(event);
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

  /** Hands a change to the handler and records whether it was applied; called with lock held. */
  private void deliver(WatchEvent event) {
    ByteSequence key = event.getKeyValue().getKey();
    WatchEvent earlier = failed.remove(key);
    if (earlier != null) {
      KeyValue applied = known.get(key);
      if (applied == null) {
        applied = event.getEventType() == WatchEvent.EventType.DELETE ? lastValue(earlier) : ABSENT;
      }
      event = new WatchEvent(event.getKeyValue(), applied, event.getEventType());
    }
    if (!dispatch(event) && retryFailed) {
      failed.put(key, event);
      scheduleRetry();
    } else if (event.getEventType() == WatchEvent.EventType.DELETE) {
      known.remove(key);
    } else {
      known.put(key, event.getKeyValue());
    }
  }

  /** The last value of the key that a change carries. */
  private static KeyValue lastValue(WatchEvent event) {
    return event.getEventType() == WatchEvent.EventType.DELETE
        ? event.getPrevKV()
        : event.getKeyValue();
  }

  private boolean dispatch(WatchEvent event) {
    try {
      handler.accept(event);
      return true;
    } catch (Throwable t) {
      // Never let a handler failure reach gRPC: it would cancel the watch stream.
      LOGGER.error(
          "failed to apply etcd {} event for key {}{}",
          event.getEventType(),
          event.getKeyValue().getKey().toString(java.nio.charset.StandardCharsets.UTF_8),
          retryFailed ? ", it will be retried" : "",
          t);
      return false;
    }
  }

  // called with lock held
  private void scheduleRetry() {
    if (retryPending) {
      return;
    }
    retryPending = true;
    long delay = retryBackoffMs;
    retryBackoffMs = Math.min(retryBackoffMs * 2, MAX_BACKOFF_MS);
    schedule(this::retry, delay);
  }

  private void retry() {
    synchronized (lock) {
      retryPending = false;
      if (closed) {
        return;
      }
      List<WatchEvent> events = new ArrayList<>(failed.values());
      events.sort(Comparator.comparingLong(e -> e.getKeyValue().getModRevision()));
      for (WatchEvent event : events) {
        deliver(event);
      }
      if (failed.isEmpty()) {
        retryBackoffMs = MIN_BACKOFF_MS;
      }
      if (!events.isEmpty()) {
        LOGGER.info(
            "retried {} failed etcd change(s) on {}, {} still failing",
            events.size(),
            prefix,
            failed.size());
      }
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
      startedAtNanos = 0; // reset once per started watch, not on every failed attempt after it
      delay = backoffMs;
      backoffMs = Math.min(backoffMs * 2, MAX_BACKOFF_MS);
    }
    closeQuietly(old);
    schedule(this::restart, delay);
  }

  private void schedule(Runnable task, long delayMs) {
    try {
      scheduler.schedule(task, delayMs, TimeUnit.MILLISECONDS);
    } catch (java.util.concurrent.RejectedExecutionException e) {
      LOGGER.debug("etcd watch on {}: scheduler stopped", prefix);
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
