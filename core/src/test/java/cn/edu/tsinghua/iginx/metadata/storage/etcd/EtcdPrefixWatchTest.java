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

import static org.junit.jupiter.api.Assertions.*;

import com.google.protobuf.ByteString;
import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.KV;
import io.etcd.jetcd.Watch;
import io.etcd.jetcd.api.Event;
import io.etcd.jetcd.api.KeyValue;
import io.etcd.jetcd.api.RangeResponse;
import io.etcd.jetcd.api.ResponseHeader;
import io.etcd.jetcd.kv.GetResponse;
import io.etcd.jetcd.watch.WatchEvent;
import io.etcd.jetcd.watch.WatchResponse;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** Retry and backoff of {@link EtcdPrefixWatch}, with a fake etcd and a manual clock. */
public class EtcdPrefixWatchTest {

  private static final String PREFIX = "/fragment";

  // ---- fake etcd

  private final Map<String, KeyValue> store = new TreeMap<>();

  private long revision = 1;

  private boolean down = false;

  private Watch.Listener listener;

  // ---- fake scheduler

  private final ArrayDeque<Runnable> tasks = new ArrayDeque<>();

  private final List<Long> delays = new ArrayList<>();

  // ---- the handler under watch

  private final List<String> applied = new ArrayList<>();

  private final Set<String> failing = new HashSet<>();

  private void handle(WatchEvent event) {
    String key = event.getKeyValue().getKey().toString(StandardCharsets.UTF_8);
    if (failing.contains(key)) {
      throw new IllegalStateException("cannot apply " + key);
    }
    applied.add(
        event.getEventType()
            + " "
            + key
            + " "
            + event.getPrevKV().getValue().toString(StandardCharsets.UTF_8)
            + (event.getPrevKV().getVersion() == 0 ? "(absent)" : "")
            + "->"
            + event.getKeyValue().getValue().toString(StandardCharsets.UTF_8));
  }

  @SuppressWarnings("unchecked")
  private static <T> T fake(Class<T> type, InvocationHandler handler) {
    return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler);
  }

  private EtcdPrefixWatch watch(boolean retryFailed) {
    KV kv =
        fake(
            KV.class,
            (proxy, method, args) -> {
              CompletableFuture<GetResponse> future = new CompletableFuture<>();
              if (down) {
                future.completeExceptionally(new IllegalStateException("etcd is down"));
                return future;
              }
              future.complete(
                  new GetResponse(
                      RangeResponse.newBuilder()
                          .setHeader(ResponseHeader.newBuilder().setRevision(revision))
                          .addAllKvs(store.values())
                          .build(),
                      ByteSequence.EMPTY));
              return future;
            });
    Watch watch =
        fake(
            Watch.class,
            (proxy, method, args) -> {
              listener = (Watch.Listener) args[args.length - 1];
              return fake(Watch.Watcher.class, (p, m, a) -> null);
            });
    Client client =
        fake(
            Client.class,
            (proxy, method, args) -> method.getName().equals("getKVClient") ? kv : watch);
    ScheduledExecutorService scheduler =
        fake(
            ScheduledExecutorService.class,
            (proxy, method, args) -> {
              assertEquals("schedule", method.getName());
              tasks.add((Runnable) args[0]);
              delays.add(((TimeUnit) args[2]).toMillis((Long) args[1]));
              return null;
            });
    EtcdPrefixWatch prefixWatch =
        new EtcdPrefixWatch(client, PREFIX, this::handle, retryFailed, scheduler);
    prefixWatch.start();
    return prefixWatch;
  }

  /** Writes a key ({@code null} deletes it) and returns the event etcd would send. */
  private Event write(String key, String value) {
    revision++;
    KeyValue before = store.get(key);
    KeyValue.Builder after =
        KeyValue.newBuilder().setKey(ByteString.copyFromUtf8(key)).setModRevision(revision);
    Event.Builder event = Event.newBuilder();
    if (before != null) {
      event.setPrevKv(before);
    }
    if (value == null) {
      store.remove(key);
      return event.setType(Event.EventType.DELETE).setKv(after).build();
    }
    after
        .setValue(ByteString.copyFromUtf8(value))
        .setCreateRevision(before == null ? revision : before.getCreateRevision())
        .setVersion(before == null ? 1 : before.getVersion() + 1);
    store.put(key, after.build());
    return event.setType(Event.EventType.PUT).setKv(after).build();
  }

  private void send(Event... events) {
    listener.onNext(
        new WatchResponse(
            io.etcd.jetcd.api.WatchResponse.newBuilder()
                .setHeader(ResponseHeader.newBuilder().setRevision(revision))
                .addAllEvents(Arrays.asList(events))
                .build(),
            ByteSequence.EMPTY));
  }

  private void breakWatch() {
    listener.onError(new IllegalStateException("stream lost"));
  }

  private void runScheduled() {
    tasks.remove().run();
  }

  @Test
  public void failedChangeIsRetriedAndDoesNotHoldBackOtherKeys() {
    watch(true);
    failing.add("/fragment/1");
    send(write("/fragment/1", "open"), write("/fragment/2", "open"));
    assertEquals(Collections.singletonList("PUT /fragment/2 (absent)->open"), applied);

    runScheduled(); // still failing
    failing.clear();
    runScheduled();
    assertEquals(
        Arrays.asList("PUT /fragment/2 (absent)->open", "PUT /fragment/1 (absent)->open"), applied);
    assertEquals(Arrays.asList(500L, 1000L), delays);
    assertTrue(tasks.isEmpty(), "nothing is left to retry");
  }

  @Test
  public void laterChangeOfAFailedKeyIsSeenFromTheLastAppliedState() {
    watch(true);
    failing.add("/fragment/1");
    send(write("/fragment/1", "open"));
    failing.clear();
    send(write("/fragment/1", "ended")); // etcd reports "open" as the previous value

    // The handler never applied the creation, so for the handler this is the creation.
    assertEquals(Collections.singletonList("PUT /fragment/1 (absent)->ended"), applied);
    runScheduled();
    assertEquals(1, applied.size(), "the older state is not applied afterwards");
  }

  @Test
  public void failedChangeIsReplayedWhenTheWatchIsRecreated() {
    watch(true);
    send(write("/fragment/1", "open"));
    failing.add("/fragment/1");
    send(write("/fragment/1", "ended"));
    failing.clear();
    breakWatch();
    tasks.removeLast().run(); // the re-creation, ahead of the retry
    assertEquals(
        Arrays.asList("PUT /fragment/1 (absent)->open", "PUT /fragment/1 open->ended"), applied);
    runScheduled();
    assertEquals(2, applied.size());
  }

  @Test
  public void keyDeletedAfterItsCreationFailedIsReportedAsDeleted() {
    watch(true);
    failing.add("/fragment/1");
    failing.add("/fragment/2");
    send(write("/fragment/1", "a"), write("/fragment/2", "b"));
    failing.clear();
    send(write("/fragment/1", null)); // on the live watch
    breakWatch();
    write("/fragment/2", null); // while the watch is down
    tasks.removeLast().run();
    // A handler may have applied a part of the creation, and needs the value to undo it.
    assertEquals(Arrays.asList("DELETE /fragment/1 a->", "DELETE /fragment/2 b->"), applied);
    runScheduled();
    assertEquals(2, applied.size());
  }

  @Test
  public void notificationHandlerSeesEachChangeOnce() {
    watch(false);
    failing.add("/fragment/1");
    send(write("/fragment/1", "a"));
    failing.clear();
    assertTrue(tasks.isEmpty());
    breakWatch();
    runScheduled();
    assertEquals(Collections.emptyList(), applied);
    send(write("/fragment/1", "b"));
    assertEquals(Collections.singletonList("PUT /fragment/1 a->b"), applied);
  }

  @Test
  public void changesMissedWhileTheWatchWasDownAreReplayedInRevisionOrder() {
    watch(true);
    send(write("/fragment/1", "open"), write("/fragment/3", "x"));
    applied.clear();
    breakWatch();
    write("/fragment/2", "open");
    write("/fragment/1", "ended");
    write("/fragment/3", null);
    runScheduled();
    assertEquals(
        Arrays.asList(
            "PUT /fragment/2 (absent)->open",
            "PUT /fragment/1 open->ended",
            "DELETE /fragment/3 x->"),
        applied);
  }

  /**
   * A watch that was healthy for long resets the backoff once, not on each attempt of an outage.
   */
  @Test
  public void backoffGrowsDuringAnOutageAfterALongHealthyWatch() throws Exception {
    EtcdPrefixWatch prefixWatch = watch(true);
    java.lang.reflect.Field startedAt = EtcdPrefixWatch.class.getDeclaredField("startedAtNanos");
    startedAt.setAccessible(true);
    startedAt.setLong(prefixWatch, System.nanoTime() - TimeUnit.HOURS.toNanos(1));

    down = true;
    breakWatch();
    for (int i = 0; i < 8; i++) {
      runScheduled();
    }
    assertEquals(
        Arrays.asList(500L, 1000L, 2000L, 4000L, 8000L, 16000L, 30000L, 30000L, 30000L), delays);

    down = false;
    runScheduled();
    send(write("/fragment/1", "open"));
    assertEquals(Collections.singletonList("PUT /fragment/1 (absent)->open"), applied);
  }

  @Test
  public void closedWatchDoesNotRetry() {
    EtcdPrefixWatch prefixWatch = watch(true);
    failing.add("/fragment/1");
    send(write("/fragment/1", "open"));
    failing.clear();
    prefixWatch.close();
    runScheduled();
    assertEquals(Collections.emptyList(), applied);
    assertTrue(tasks.isEmpty());
  }
}
