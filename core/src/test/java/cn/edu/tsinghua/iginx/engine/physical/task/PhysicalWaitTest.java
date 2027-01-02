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
package cn.edu.tsinghua.iginx.engine.physical.task;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.engine.physical.task.visitor.TaskVisitor;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

public class PhysicalWaitTest {
  @org.junit.jupiter.api.BeforeAll
  public static void initializeIds() {
    cn.edu.tsinghua.iginx.utils.SnowFlakeUtils.init(0);
  }

  private final AbstractPhysicalTask task =
      new AbstractPhysicalTask(TaskType.Memory, Collections.emptyList(), new RequestContext(1L)) {
        public void accept(TaskVisitor visitor) {}
      };

  @Test
  @Timeout(value = 3, threadMode = SEPARATE_THREAD)
  public void interruptReportsCauseAndClosesLateResult() {
    Thread.currentThread().interrupt();
    try {
      assertTrue(task.getResult().getException().getCause() instanceof InterruptedException);
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
    AtomicInteger closes = new AtomicInteger();
    task.setResult(
        new TaskExecuteResult(
            new RowStream() {
              public Header getHeader() {
                return null;
              }

              public void close() {
                closes.incrementAndGet();
              }

              public boolean hasNext() {
                return false;
              }

              public Row next() {
                throw new AssertionError();
              }
            }));
    assertEquals(1, closes.get());
    assertNotNull(task.getResult().getException());
  }

  @Test
  @Timeout(value = 3, threadMode = SEPARATE_THREAD)
  public void missingResultIsAnExplicitFailure() {
    task.setResult(null);
    assertNotNull(task.getResult().getException());
  }
}
