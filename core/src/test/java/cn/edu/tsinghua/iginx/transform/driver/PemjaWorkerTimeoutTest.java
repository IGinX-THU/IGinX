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

import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.function.manager.ThreadInterpreterManager;
import cn.edu.tsinghua.iginx.engine.shared.function.udf.utils.CheckUtils;
import cn.edu.tsinghua.iginx.thrift.DataFlowType;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.thrift.TaskInfo;
import cn.edu.tsinghua.iginx.thrift.TaskType;
import cn.edu.tsinghua.iginx.transform.api.Writer;
import cn.edu.tsinghua.iginx.transform.data.BatchData;
import cn.edu.tsinghua.iginx.transform.data.CollectionWriter;
import cn.edu.tsinghua.iginx.transform.exception.WriteBatchException;
import cn.edu.tsinghua.iginx.transform.pojo.PythonTask;
import cn.edu.tsinghua.iginx.transform.pojo.SQLTask;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import pemja.core.PythonInterpreter;
import pemja.core.PythonInterpreterConfig;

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

  @Rule public TemporaryFolder temporary = new TemporaryFolder();

  @Test
  public void chainedPandasWorkersCanProcessRowsAcrossInterpreterLifetimes() throws Exception {
    String module = "pandas_probe_" + UUID.randomUUID().toString().replace("-", "");
    Files.write(
        temporary.getRoot().toPath().resolve(module + ".py"),
        ("import pandas as pd\n"
                + "class Probe:\n"
                + "    def transform(self, rows):\n"
                + "        frame = pd.DataFrame(rows[1:], columns=rows[0]) + 1\n"
                + "        return [frame.columns.tolist()] + frame.values.tolist()\n")
            .getBytes(StandardCharsets.UTF_8));
    Header header =
        new Header(Arrays.asList(new Field("s1", DataType.LONG), new Field("s2", DataType.LONG)));
    BatchData batch = new BatchData(header);
    for (int row = 0; row < 200; row++)
      batch.getRowList().add(new Row(header, new Object[] {(long) row, (long) row}));
    for (int iteration = 0; iteration < 16; iteration++) {
      ThreadInterpreterManager.setConfig(
          PythonInterpreterConfig.newBuilder()
              .setPythonExec(
                  System.getProperty(
                      "pemjax.python", ConfigDescriptor.getInstance().getConfig().getPythonCMD()))
              .addPythonPaths(temporary.getRoot().getAbsolutePath())
              .build());
      try {
        PythonInterpreter interpreter = ThreadInterpreterManager.getInterpreter();
        assertTrue(
            CheckUtils.importCheck(temporary.getRoot().toPath().resolve(module + ".py").toString())
                .isEmpty());
        interpreter.exec("import " + module);
        CollectionWriter output = new CollectionWriter();
        PemjaWorker downstream = new PemjaWorker("second", module, "Probe", interpreter, output);
        Writer forward =
            new Writer() {
              @Override
              public void reset() {}

              @Override
              public void writeBatch(BatchData data) throws WriteBatchException {
                downstream.process(data);
              }
            };
        new PemjaWorker("first", module, "Probe", interpreter, forward).process(batch);
        BatchData result = output.takeCollectedData();
        assertEquals(200, result.getRowList().size());
        assertArrayEquals(new Object[] {2L, 2L}, result.getRowList().get(0).getValues());
      } finally {
        ThreadInterpreterManager.cleanupInterpreter();
      }
    }
  }

  @Test(timeout = 20000)
  public void returnsBeforeNativeSleepFinishesButOwnsPendingCallAndDiscardsOutput()
      throws Exception {
    String module = "blocking_probe_" + UUID.randomUUID().toString().replace("-", "");
    java.nio.file.Path started = temporary.getRoot().toPath().resolve("started");
    Files.write(
        temporary.getRoot().toPath().resolve(module + ".py"),
        ("import time\nclass Probe:\n    def transform(self, data):\n"
                + "        open(r'"
                + started
                + "', 'w').close()\n"
                + "        time.sleep(4)\n        return data\n")
            .getBytes(StandardCharsets.UTF_8));
    AtomicInteger writes = new AtomicInteger();
    Writer output =
        new Writer() {
          @Override
          public void reset() {}

          @Override
          public void writeBatch(BatchData batch) {
            writes.incrementAndGet();
          }
        };
    PythonInterpreterConfig owner =
        PythonInterpreterConfig.newBuilder()
            .setPythonExec(
                System.getProperty(
                    "pemjax.python", ConfigDescriptor.getInstance().getConfig().getPythonCMD()))
            .addPythonPaths(temporary.getRoot().getAbsolutePath())
            .build();
    PemjaWorker worker =
        new PemjaWorker("probe", module, "Probe", null, output, 1500) {
          @Override
          PythonInterpreterConfig ownerConfig() {
            return owner;
          }
        };
    try {
      worker.process(sampleBatch());
      fail("Expected a timeout");
    } catch (WriteBatchException expected) {
      assertTrue(expected.getMessage(), expected.getMessage().contains("timed out"));
    } finally {
      worker.close();
    }
    assertTrue("Test must reach the actual Python call", Files.exists(started));
    assertTrue("Quartz should return before the Python worker exits", worker.isDraining());
    Thread.sleep(800);
    assertTrue("The Pemjax cancellation grace period is not proof of exit", worker.isDraining());
    long start = System.nanoTime();
    while (worker.isDraining() && System.nanoTime() - start < TimeUnit.SECONDS.toNanos(10))
      Thread.sleep(20);
    assertFalse(worker.isDraining());
    assertEquals(0, writes.get());
  }
}
