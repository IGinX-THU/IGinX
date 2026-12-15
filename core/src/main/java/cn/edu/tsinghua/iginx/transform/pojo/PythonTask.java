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
package cn.edu.tsinghua.iginx.transform.pojo;

import cn.edu.tsinghua.iginx.thrift.DataFlowType;
import cn.edu.tsinghua.iginx.thrift.TaskInfo;
import cn.edu.tsinghua.iginx.thrift.TaskType;
import cn.edu.tsinghua.iginx.utils.TaskFromYAML;

public class PythonTask extends Task {

  private String pyTaskName = "";

  private String outputPrefix;

  public PythonTask(TaskInfo info) {
    super(info);
    if (info.isSetPyTaskName()) {
      pyTaskName = info.getPyTaskName().trim();
    } else {
      throw new IllegalArgumentException("Python task must have class name.");
    }
    if (info.isSetOutputPrefix()) {
      outputPrefix = info.getOutputPrefix().trim();
    }
  }

  public PythonTask(TaskFromYAML info) {
    super(info);
    if (info.getPyTaskName() != null) {
      pyTaskName = info.getPyTaskName().trim();
    } else {
      throw new IllegalArgumentException("Python task must have class name.");
    }
    if (info.isSetOutputPrefix()) {
      outputPrefix = info.getOutputPrefix().trim();
    }
  }

  // for test
  public PythonTask(
      TaskType taskType, DataFlowType dataFlowType, long timeLimit, String pyTaskName) {
    super(taskType, dataFlowType, timeLimit);
    this.pyTaskName = pyTaskName.trim();
  }

  public String getPyTaskName() {
    return pyTaskName;
  }

  public String getOutputPrefix() {
    return outputPrefix;
  }

  public boolean isSetOutputPrefix() {
    return outputPrefix != null && !outputPrefix.isEmpty();
  }

  /**
   * Returns the task timeout in milliseconds, falling back to {@code udfTimeoutSeconds} (in
   * seconds) when no task-level timeout is configured. Returns {@code 0} if unlimited.
   */
  public long getEffectiveTimeoutMillis(long udfTimeoutSeconds) {
    long taskTimeout = getEffectiveTimeoutMillis();
    if (taskTimeout > 0L) {
      return taskTimeout;
    }
    if (udfTimeoutSeconds > 0L) {
      long maxSeconds = (Long.MAX_VALUE - 1L) / 1000L;
      return Math.min(udfTimeoutSeconds, maxSeconds) * 1000L;
    }
    return 0L;
  }
}
