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

import cn.edu.tsinghua.iginx.auth.SessionManager;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.SqlControl;
import cn.edu.tsinghua.iginx.engine.shared.data.read.DeadlineRowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.security.SecurityConfig;
import cn.edu.tsinghua.iginx.sql.statement.StatementType;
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
  private TaskExecuteResult result;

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
    SqlControl control = context == null ? null : context.getSqlControl();
    try {
      if (watchesSession()) awaitWhileSessionOpen(control);
      else if (control == null) resultLatch.await();
      else control.await(resultLatch);
    } catch (PhysicalException cancelled) {
      return abortWait(cancelled);
    } catch (InterruptedException e) {
      if (control != null) control.cancel("SQL request interrupted.");
      Thread.currentThread().interrupt();
      return abortWait(new PhysicalException("Interrupted while waiting for a physical task.", e));
    }
    return result;
  }

  private boolean watchesSession() {
    return SecurityConfig.getInstance().isEnabled()
        && context != null
        && !context.isInternal()
        && context.getStatement() != null
        && context.getStatement().getType() == StatementType.SELECT;
  }

  /**
   * A closed session stops a public read. Acknowledged writes and internal replica work finish
   * independently of login state, so only SELECT waits poll the session.
   */
  private void awaitWhileSessionOpen(SqlControl control)
      throws PhysicalException, InterruptedException {
    long budget = control == null ? 0 : control.remainingMillis();
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(budget);
    if (control != null) control.check();
    while (!resultLatch.await(100, TimeUnit.MILLISECONDS)) {
      if (SessionManager.getInstance().isSessionClosed(context.getSessionId())) {
        if (control != null) control.cancel("Session has been closed");
        throw new PhysicalException("Session has been closed");
      }
      if (control != null) {
        if (budget != 0 && System.nanoTime() - deadline >= 0) {
          control.cancel("SQL request timed out.");
        }
        control.check();
      }
    }
    if (control != null) control.check();
  }

  private TaskExecuteResult abortWait(PhysicalException cause) {
    TaskExecuteResult failure = new TaskExecuteResult(cause);
    TaskExecuteResult pending;
    synchronized (resultLatch) {
      pending = result;
      result = failure;
      resultLatch.countDown();
    }
    if (pending != null) closeDiscarded(pending.getRowStream());
    return failure;
  }

  @Override
  public void setResult(TaskExecuteResult value) {
    if (value == null)
      value = new TaskExecuteResult(new PhysicalException("Missing physical task result."));
    if (context != null && context.getSqlControl() != null) {
      // getRowStream transfers ownership. Read it once and restore the result.
      RowStream stream = value.getRowStream();
      value.setRowStream(
          stream instanceof Table ? stream : DeadlineRowStream.wrap(stream, context));
    }
    synchronized (resultLatch) {
      if (result == null) {
        affectRows = value.getAffectRows();
        result = value;
        resultLatch.countDown();
        return;
      }
      if (result == value) return;
    }
    closeDiscarded(value.getRowStream());
  }

  private static void closeDiscarded(RowStream stream) {
    if (stream == null) return;
    try {
      stream.close();
    } catch (Exception e) {
      LOGGER.warn("Cannot close discarded physical result", e);
    }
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
