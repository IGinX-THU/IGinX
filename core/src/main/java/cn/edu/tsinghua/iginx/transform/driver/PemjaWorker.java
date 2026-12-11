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

import static cn.edu.tsinghua.iginx.transform.utils.Constants.UDF_FUNC;

import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.constant.GlobalConstant;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.transform.api.Writer;
import cn.edu.tsinghua.iginx.transform.data.BatchData;
import cn.edu.tsinghua.iginx.transform.data.PemjaReader;
import cn.edu.tsinghua.iginx.transform.exception.ReadBatchException;
import cn.edu.tsinghua.iginx.transform.exception.WriteBatchException;
import cn.edu.tsinghua.iginx.transform.exec.TransformExecution;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import pemja.core.PythonInterpreter;

public class PemjaWorker {
  private static final AtomicLong IDS = new AtomicLong();
  private final String identifier;
  private final String moduleName;
  private final String className;
  private final PythonInterpreter interpreter;
  private final Writer writer;
  private final long timeoutMillis;
  private final long limitNanos;
  private final String prefix = "__iginx_transform_" + IDS.incrementAndGet() + "_";
  private long activeNanos;
  private TransformExecution execution;

  public PemjaWorker(
      String identifier,
      String moduleName,
      String className,
      PythonInterpreter interpreter,
      Writer writer) {
    this(identifier, moduleName, className, interpreter, writer, 0);
  }

  public PemjaWorker(
      String identifier,
      String moduleName,
      String className,
      PythonInterpreter interpreter,
      Writer writer,
      long timeoutMillis) {
    this.identifier = identifier;
    this.moduleName = moduleName;
    this.className = className;
    this.interpreter = interpreter;
    this.writer = writer;
    this.timeoutMillis = timeoutMillis > 0 && timeoutMillis < Long.MAX_VALUE ? timeoutMillis : 0;
    this.limitNanos = TimeUnit.MILLISECONDS.toNanos(this.timeoutMillis);
    startExecution();
  }

  public void startExecution() {
    activeNanos = 0;
    execution = TransformExecution.current();
    if (execution == null) execution = new TransformExecution();
  }

  public long getTimeoutMillis() {
    return timeoutMillis;
  }

  private String timeoutMessage() {
    return "Python transformer " + identifier + " timed out after " + timeoutMillis + " ms.";
  }

  private void checkCancellation() throws WriteBatchException {
    String failure = execution.getCancellation();
    if (failure != null) throw new WriteBatchException(failure);
    if (Thread.currentThread().isInterrupted()) {
      execution.cancel("Python transformer " + identifier + " was interrupted.");
      throw new WriteBatchException(execution.getCancellation());
    }
    if (limitNanos > 0 && activeNanos >= limitNanos) {
      execution.cancel(timeoutMessage());
      throw new WriteBatchException(timeoutMessage());
    }
  }

  private static String managedCallScript() throws WriteBatchException {
    try (InputStream input = PemjaWorker.class.getResourceAsStream("/transform/managed_call.py")) {
      if (input == null) throw new IOException("Missing managed Python call resource");
      ByteArrayOutputStream output = new ByteArrayOutputStream();
      byte[] buffer = new byte[4096];
      int count;
      while ((count = input.read(buffer)) != -1) output.write(buffer, 0, count);
      return new String(output.toByteArray(), StandardCharsets.UTF_8);
    } catch (IOException error) {
      throw new WriteBatchException("Cannot initialize managed Python call", error);
    }
  }

  private Object invoke(List<List<Object>> data) throws WriteBatchException {
    String input = prefix + "input";
    String object = prefix + "object";
    String call = prefix + "call";
    String result = prefix + "result";
    String done = prefix + "done";
    boolean started = false;
    long began = System.nanoTime();
    try {
      interpreter.exec(managedCallScript());
      interpreter.exec("import importlib; importlib.reload(" + moduleName + ")");
      interpreter.exec(object + " = " + moduleName + "." + className + "()");
      checkCancellation();
      interpreter.set(input, data);
      interpreter.exec(
          call + " = _IGINXTransformCall(" + object + ", '" + UDF_FUNC + "', " + input + ")");
      started = true;
      while (true) {
        long elapsed = System.nanoTime() - began;
        if (limitNanos > 0 && elapsed >= limitNanos - activeNanos)
          execution.cancel(timeoutMessage());
        if (Thread.currentThread().isInterrupted())
          execution.cancel("Python transformer " + identifier + " was interrupted.");
        // Only the interpreter-owning scheduler worker enters JNI. Cancellation callers set a flag.
        if (execution.getCancellation() != null) interpreter.exec(call + ".cancel()");
        interpreter.exec(done + " = " + call + ".poll()");
        if (Boolean.TRUE.equals(interpreter.get(done))) break;
      }
      checkCancellation();
      interpreter.exec(result + " = " + call + ".take_result()");
      return interpreter.get(result);
    } finally {
      long elapsed = Math.max(0, System.nanoTime() - began);
      activeNanos =
          elapsed >= Long.MAX_VALUE - activeNanos ? Long.MAX_VALUE : activeNanos + elapsed;
      // No result, input, owner or interpreter is released while a managed worker/hook is live.
      if (started) {
        interpreter.exec(done + " = " + call + ".poll()");
        while (!Boolean.TRUE.equals(interpreter.get(done))) {
          interpreter.exec(call + ".cancel(); " + done + " = " + call + ".poll()");
        }
      }
      interpreter.exec(
          "globals().pop('"
              + input
              + "', None); globals().pop('"
              + object
              + "', None); globals().pop('"
              + call
              + "', None); globals().pop('"
              + result
              + "', None); globals().pop('"
              + done
              + "', None)");
    }
  }

  public void process(BatchData batchData) throws WriteBatchException {
    checkCancellation();
    List<List<Object>> data = new ArrayList<>();
    List<Object> headerRow = new ArrayList<>();
    Header header = batchData.getHeader();
    if (header.hasKey()) headerRow.add(GlobalConstant.KEY_NAME);
    header.getFields().forEach(field -> headerRow.add(field.getFullName()));
    data.add(headerRow);
    batchData
        .getRowList()
        .forEach(
            row -> {
              List<Object> values = new ArrayList<>();
              if (row.getHeader().hasKey()) values.add(row.getKey());
              values.addAll(Arrays.asList(row.getValues()));
              data.add(values);
            });
    Object result = invoke(data);
    checkCancellation();
    PemjaReader reader = null;
    try {
      reader = new PemjaReader(result, ConfigDescriptor.getInstance().getConfig().getBatchSize());
      while (reader.hasNextBatch()) {
        checkCancellation();
        BatchData output = reader.loadNextBatch();
        writer.writeBatch(output);
        checkCancellation();
      }
    } catch (ReadBatchException error) {
      throw new WriteBatchException(
          "Failed to read data from python transformer " + identifier + ".", error);
    } finally {
      if (reader != null) reader.close();
    }
  }

  public String getIdentifier() {
    return identifier;
  }

  public Writer getWriter() {
    return writer;
  }

  public void close() {}
}
