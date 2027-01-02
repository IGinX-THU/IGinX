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
package cn.edu.tsinghua.iginx.vectordb.tools;

import static org.junit.jupiter.api.Assertions.*;

import io.milvus.v2.exception.ErrorCode;
import io.milvus.v2.exception.MilvusClientException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

public class MilvusClientUtilsTest {
  private static MilvusClientException timeout() {
    return new MilvusClientException(ErrorCode.SERVER_ERROR, "Load collection timeout");
  }

  @Test
  public void rechecksStateBeforeRetryingLoad() {
    AtomicInteger loads = new AtomicInteger();
    MilvusClientUtils.ensureLoaded("db", "ready", () -> true, () -> fail("already loaded"));
    MilvusClientUtils.ensureLoaded(
        "db",
        "late",
        () -> loads.get() == 1,
        () -> {
          loads.incrementAndGet();
          throw timeout();
        });
    assertEquals(1, loads.get());
  }

  @Test
  public void retriesTransientTimeoutOnlyOnce() {
    AtomicInteger loads = new AtomicInteger();
    MilvusClientUtils.ensureLoaded(
        "db",
        "slow",
        () -> false,
        () -> {
          if (loads.incrementAndGet() == 1) throw timeout();
        });
    assertEquals(2, loads.get());
  }

  @Test
  public void propagatesPersistentAndNonTimeoutFailures() {
    assertFailure(timeout(), 2);
    assertFailure(new MilvusClientException(ErrorCode.SERVER_ERROR, "load failed"), 1);
  }

  private static void assertFailure(MilvusClientException failure, int attempts) {
    AtomicInteger loads = new AtomicInteger();
    try {
      MilvusClientUtils.ensureLoaded(
          "db",
          "failed",
          () -> false,
          () -> {
            loads.incrementAndGet();
            throw failure;
          });
      fail("load failure was suppressed");
    } catch (MilvusClientException e) {
      assertSame(failure, e);
    }
    assertEquals(attempts, loads.get());
  }
}
