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

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RequestRowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class AbstractPhysicalTask implements PhysicalTask {

  private static final Logger LOGGER = LoggerFactory.getLogger(AbstractPhysicalTask.class);

  private final RequestContext context;

  private final TaskType type;

  private final List<Operator> operators;
  private final CountDownLatch resultLatch = new CountDownLatch(1);
  private PhysicalTask followerTask;
  private volatile TaskExecuteResult result;

  private int affectRows = 0;

  private long span = 0;

  public AbstractPhysicalTask(TaskType type, List<Operator> operators, RequestContext context) {
    this.type = type;
    this.operators = operators;
    this.context = context;
  }

  public RequestContext getContext() {
    return context;
  }

  public long getSessionId() {
    return context.getSessionId();
  }

  @Override
  public TaskType getType() {
    return type;
  }

  @Override
  public List<Operator> getOperators() {
    return operators;
  }

  @Override
  public PhysicalTask getFollowerTask() {
    return followerTask;
  }

  @Override
  public void setFollowerTask(PhysicalTask task) {
    this.followerTask = task;
  }

  @Override
  public TaskExecuteResult getResult() {
    try {
      while (!this.resultLatch.await(25, TimeUnit.MILLISECONDS)) {
        context.getExecution().check();
      }
      context.getExecution().check();
    } catch (InterruptedException e) {
      context.getExecution().cancel("SQL request interrupted while waiting for a physical task.");
      Thread.currentThread().interrupt();
      return new TaskExecuteResult(
          new PhysicalException(context.getExecution().getCancellation(), e));
    } catch (PhysicalException e) {
      return new TaskExecuteResult(e);
    }
    return result;
  }

  @Override
  public synchronized void setResult(TaskExecuteResult result) {
    if (result == null)
      result = new TaskExecuteResult(new PhysicalException("Physical task returned no result."));
    RowStream stream = result.getRowStream();
    // Materialized tables are passed directly to mapping operators and own no external resources.
    if (!(stream instanceof Table)) stream = RequestRowStream.wrap(stream, context);
    result.setRowStream(stream);
    if (this.result != null) {
      if (stream != null) {
        try {
          stream.close();
        } catch (PhysicalException e) {
          LOGGER.warn("Cannot close duplicate result", e);
        }
      }
      return;
    }
    this.result = result;
    this.affectRows = result.getAffectRows();
    this.resultLatch.countDown();
  }

  @Override
  public long getSpan() {
    return span;
  }

  @Override
  public void setSpan(long span) {
    this.span = span;
  }

  @Override
  public int getAffectedRows() {
    return affectRows;
  }

  @Override
  public String getInfo() {
    List<String> info =
        operators.stream()
            .map(op -> op.getType() + ":{" + op.getInfo() + "}")
            .collect(Collectors.toList());
    return String.join(",", info);
  }
}
