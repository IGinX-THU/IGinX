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
package cn.edu.tsinghua.iginx.transform.driver;

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.thrift.DataFlowType;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.thrift.TaskInfo;
import cn.edu.tsinghua.iginx.thrift.TaskType;
import cn.edu.tsinghua.iginx.transform.data.BatchData;
import cn.edu.tsinghua.iginx.transform.data.CollectionWriter;
import cn.edu.tsinghua.iginx.transform.exception.WriteBatchException;
import cn.edu.tsinghua.iginx.transform.pojo.PythonTask;
import cn.edu.tsinghua.iginx.transform.pojo.SQLTask;
import java.util.Collections;
import org.junit.Test;

public class PemjaWorkerTimeoutTest {

  private static BatchData sampleBatch() {
    Header header = new Header(Collections.singletonList(new Field("s1", DataType.LONG)));
    return new BatchData(header);
  }

  @Test
  public void taskTimeoutPrecedenceAndFallback() {
    TaskInfo sqlInfo = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
    sqlInfo.setSqlList(Collections.singletonList("SELECT * FROM test;"));
    assertEquals(0L, new SQLTask(sqlInfo).getEffectiveTimeoutMillis());

    sqlInfo.setTimeout(Long.MAX_VALUE);
    assertEquals(0L, new SQLTask(sqlInfo).getEffectiveTimeoutMillis());

    sqlInfo.setTimeout(2500L);
    assertEquals(2500L, new SQLTask(sqlInfo).getEffectiveTimeoutMillis());

    PythonTask explicitTimeout =
        new PythonTask(TaskType.PYTHON, DataFlowType.STREAM, 1500L, "MyTransformer");
    assertEquals(1500L, explicitTimeout.getEffectiveTimeoutMillis(10L));

    PythonTask fallbackTimeout =
        new PythonTask(TaskType.PYTHON, DataFlowType.STREAM, 0L, "MyTransformer");
    assertEquals(10000L, fallbackTimeout.getEffectiveTimeoutMillis(10L));
    assertEquals(0L, fallbackTimeout.getEffectiveTimeoutMillis(-1L));
    assertEquals(0L, fallbackTimeout.getEffectiveTimeoutMillis(0L));

    PythonTask maxLongTimeout =
        new PythonTask(TaskType.PYTHON, DataFlowType.STREAM, Long.MAX_VALUE, "MyTransformer");
    assertEquals(5000L, maxLongTimeout.getEffectiveTimeoutMillis(5L));
  }

  @Test
  public void timeoutWrapperCommandUsesLocaleRootSeconds() {
    assertEquals(
        "from timeout_handler import TimeoutSafeWrapper",
        PemjaWorker.buildTimeoutWrapperImportStatement());
    assertEquals(
        "__iginx_transform_safe_obj = TimeoutSafeWrapper(modCls, 0.250000)",
        PemjaWorker.buildTimeoutWrapperStatement("modCls", 0.25));
    assertEquals(0.001, PemjaWorker.nanosToTimeoutSeconds(100L), 1e-9);
    assertEquals(1.5, PemjaWorker.nanosToTimeoutSeconds(1_500_000_000L), 1e-9);
  }

  @Test
  public void processFailsFastWhenDeadlineAlreadyExpired() throws Exception {
    PemjaWorker worker =
        new PemjaWorker(
            "SlowTransformer", "mod", "SlowTransformer", null, new CollectionWriter(), 20L);
    worker.startExecution();
    Thread.sleep(40L);
    try {
      worker.process(sampleBatch());
      fail("Expected WriteBatchException after deadline expired");
    } catch (WriteBatchException expected) {
      assertTrue(expected.getMessage().contains("timed out"));
    }
  }

  @Test
  public void processFailsFastWhenThreadIsInterrupted() {
    PemjaWorker worker =
        new PemjaWorker(
            "AnyTransformer", "mod", "AnyTransformer", null, new CollectionWriter(), 5000L);
    worker.startExecution();
    Thread.currentThread().interrupt();
    try {
      worker.process(sampleBatch());
      fail("Expected WriteBatchException when interrupted");
    } catch (WriteBatchException expected) {
      assertTrue(expected.getMessage().contains("interrupted"));
    } finally {
      Thread.interrupted();
    }
  }
}
