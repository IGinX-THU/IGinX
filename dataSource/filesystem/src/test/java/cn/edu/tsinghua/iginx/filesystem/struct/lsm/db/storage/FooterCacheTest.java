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
package cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;

public class FooterCacheTest {

  @Test
  public void concurrentReadersLoadAnEntryOnce() throws Exception {
    FooterCache cache = new FooterCache();
    AtomicInteger loads = new AtomicInteger();
    CountDownLatch start = new CountDownLatch(1);
    ExecutorService pool = Executors.newFixedThreadPool(8);
    try {
      List<Future<String>> readers = new ArrayList<>();
      for (int i = 0; i < 8; i++)
        readers.add(
            pool.submit(
                () -> {
                  start.await();
                  return cache.get(
                      "a",
                      () -> {
                        LockSupport.parkNanos(50_000_000);
                        return "footer " + loads.incrementAndGet();
                      },
                      footer -> 100);
                }));
      start.countDown();
      for (Future<String> reader : readers) assertEquals("footer 1", reader.get());
    } finally {
      pool.shutdownNow();
      cache.close();
    }
  }

  @Test
  public void unitsDoNotShareEntries() throws Exception {
    FooterCache first = new FooterCache();
    FooterCache second = new FooterCache();
    assertEquals("1", first.get("a", () -> "1", footer -> 100));
    assertEquals("2", second.get("a", () -> "2", footer -> 100));
    first.clear();
    assertEquals(0, first.size());
    assertEquals("2", second.get("a", () -> "3", footer -> 100));
    second.close();
  }

  @Test
  public void aClosedUnitKeepsNothing() throws Exception {
    FooterCache cache = new FooterCache();
    cache.get("a", () -> "1", footer -> 100);
    assertEquals(1, cache.size());
    cache.close();
    assertEquals(0, cache.size());
    // A stream may outlive its unit.
    assertEquals("2", cache.get("a", () -> "2", footer -> 100));
    assertEquals(0, cache.size());
  }

  @Test
  public void aFailedLoadIsReportedAndTriedAgain() throws Exception {
    FooterCache cache = new FooterCache();
    IOException failure = new IOException("broken");
    IOException reported =
        assertThrows(
            IOException.class,
            () ->
                cache.get(
                    "a",
                    () -> {
                      throw failure;
                    },
                    footer -> 100));
    assertSame(failure, reported);
    assertEquals("1", cache.get("a", () -> "1", footer -> 100));
    cache.close();
  }
}
