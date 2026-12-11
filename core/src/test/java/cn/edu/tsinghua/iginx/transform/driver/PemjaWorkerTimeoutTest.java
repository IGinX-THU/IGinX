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
import cn.edu.tsinghua.iginx.thrift.TaskType;
import cn.edu.tsinghua.iginx.transform.api.Writer;
import cn.edu.tsinghua.iginx.transform.data.BatchData;
import cn.edu.tsinghua.iginx.transform.data.CollectionWriter;
import cn.edu.tsinghua.iginx.transform.exception.WriteBatchException;
import cn.edu.tsinghua.iginx.transform.pojo.PythonTask;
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
  @Rule public TemporaryFolder temporary = new TemporaryFolder();

  private static BatchData sampleBatch() {
    return new BatchData(new Header(Collections.singletonList(new Field("s1", DataType.LONG))));
  }

  private String module(double seconds) throws Exception {
    String module = "probe_" + UUID.randomUUID().toString().replace("-", "");
    Files.write(
        temporary.getRoot().toPath().resolve(module + ".py"),
        ("import time\nclass Probe:\n    def transform(self, data):\n        time.sleep("
                + seconds
                + ")\n        return data\n")
            .getBytes(StandardCharsets.UTF_8));
    return module;
  }

  private PythonInterpreter interpreter(String module) {
    PythonInterpreterConfig config =
        PythonInterpreterConfig.newBuilder()
            .setPythonExec(
                System.getProperty(
                    "pemjax.python", ConfigDescriptor.getInstance().getConfig().getPythonCMD()))
            .addPythonPaths(temporary.getRoot().getAbsolutePath())
            .build();
    PythonInterpreter interpreter = new PythonInterpreter(config);
    interpreter.exec("import " + module);
    return interpreter;
  }

  @Test
  public void taskLimitsAreIndependentOfSqlUdfDefaults() {
    for (long unlimited : new long[] {0, -1, Long.MAX_VALUE}) {
      PythonTask task = new PythonTask(TaskType.PYTHON, DataFlowType.STREAM, unlimited, "Probe");
      assertEquals(0, task.getEffectiveTimeoutMillis());
      assertEquals(0, task.getEffectiveTimeoutMillis(1));
    }
    assertEquals(
        1500,
        new PythonTask(TaskType.PYTHON, DataFlowType.STREAM, 1500, "Probe")
            .getEffectiveTimeoutMillis(1));
  }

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

  @Test
  public void downstreamWriterAndIdleTimeDoNotConsumePythonBudget() throws Exception {
    String module = module(0.02);
    AtomicInteger writes = new AtomicInteger();
    Writer writer =
        new Writer() {
          @Override
          public void reset() {}

          @Override
          public void writeBatch(BatchData batch) throws WriteBatchException {
            writes.incrementAndGet();
            try {
              Thread.sleep(700);
            } catch (InterruptedException error) {
              Thread.currentThread().interrupt();
              throw new WriteBatchException("Unexpected interruption", error);
            }
          }
        };
    try (PythonInterpreter interpreter = interpreter(module)) {
      PemjaWorker worker = new PemjaWorker("Probe", module, "Probe", interpreter, writer, 1000);
      Thread.sleep(1100);
      for (int i = 0; i < 3; i++) worker.process(sampleBatch());
      assertEquals(3, writes.get());
    }
  }

  @Test
  public void PythonBudgetAccumulatesAcrossBatches() throws Exception {
    String module = module(0.2);
    AtomicInteger writes = new AtomicInteger();
    Writer writer =
        new Writer() {
          @Override
          public void reset() {}

          @Override
          public void writeBatch(BatchData batch) {
            writes.incrementAndGet();
          }
        };
    try (PythonInterpreter interpreter = interpreter(module)) {
      PemjaWorker worker = new PemjaWorker("Probe", module, "Probe", interpreter, writer, 500);
      worker.process(sampleBatch());
      try {
        for (int i = 0; i < 4; i++) worker.process(sampleBatch());
        fail("Expected a cumulative Python timeout");
      } catch (WriteBatchException expected) {
        assertTrue(expected.getMessage(), expected.getMessage().contains("timed out"));
        assertTrue(writes.get() < 3);
      }
    }
  }

  @Test
  public void timeoutWaitsForPythonExitAndDiscardsLateOutput() throws Exception {
    String module = module(0.3);
    AtomicInteger writes = new AtomicInteger();
    Writer writer =
        new Writer() {
          @Override
          public void reset() {}

          @Override
          public void writeBatch(BatchData batch) {
            writes.incrementAndGet();
          }
        };
    try (PythonInterpreter interpreter = interpreter(module)) {
      PemjaWorker worker = new PemjaWorker("Probe", module, "Probe", interpreter, writer, 100);
      long began = System.nanoTime();
      try {
        worker.process(sampleBatch());
        fail("Expected timeout");
      } catch (WriteBatchException expected) {
        assertTrue(expected.getMessage(), expected.getMessage().contains("timed out"));
      }
      assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began) >= 280);
      assertEquals(0, writes.get());
      interpreter.exec("from timeout_handler import pending_tasks; pending = len(pending_tasks())");
      assertEquals(0L, ((Number) interpreter.get("pending")).longValue());
    }
  }

  @Test
  public void processFailsFastWhenThreadIsInterrupted() {
    PemjaWorker worker =
        new PemjaWorker("Probe", "probe", "Probe", null, new CollectionWriter(), 1000);
    Thread.currentThread().interrupt();
    try {
      worker.process(sampleBatch());
      fail("Expected interruption");
    } catch (WriteBatchException expected) {
      assertTrue(expected.getMessage().contains("interrupted"));
    } finally {
      Thread.interrupted();
    }
  }
}
