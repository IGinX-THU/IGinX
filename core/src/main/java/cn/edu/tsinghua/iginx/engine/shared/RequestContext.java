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
package cn.edu.tsinghua.iginx.engine.shared;

import cn.edu.tsinghua.iginx.engine.physical.task.PhysicalTask;
import cn.edu.tsinghua.iginx.sql.statement.Statement;
import cn.edu.tsinghua.iginx.thrift.SqlType;
import cn.edu.tsinghua.iginx.thrift.Status;
import cn.edu.tsinghua.iginx.utils.SnowFlakeUtils;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import lombok.Data;

@Data
public class RequestContext {

  // Null keeps ordinary SQL on the existing path, without timers or cursor wrappers.
  private SqlControl sqlControl;
  private boolean inheritedControl;

  public void inheritControl(RequestContext parent) {
    sqlControl = parent.getSqlControl();
    inheritedControl = true;
  }

  private long id;

  private long startTime;

  private long endTime;

  private long sessionId;

  // Server-only provenance; never populated from a wire request.
  private boolean internal;

  public RequestContext child(Statement statement, boolean stream) {
    RequestContext child = new RequestContext(sessionId, statement, stream);
    child.internal = internal;
    return child;
  }

  public RequestContext replicaContext() {
    RequestContext replica = child(statement, useStream);
    replica.internal = true;
    return replica;
  }

  private Map<String, Object> extraParams;

  private Status status;

  private String sql;

  private boolean fromSQL;

  private SqlType sqlType;

  private Statement statement;

  private Result result;

  private boolean useStream;

  private PhysicalTask physicalTree;

  private String loadCSVFileName;

  private ByteBuffer UDFModuleByteBuffer;

  private boolean isRemoteSession;

  /** Starts the warning of a read that was served by a replica known to have missed writes. */
  public static final String STALE_REPLICA = "STALE_REPLICA";

  private volatile String warningMsg;

  private void init() {
    this.id = SnowFlakeUtils.getInstance().nextId();
    this.startTime = System.currentTimeMillis();
    this.extraParams = new HashMap<>();
  }

  public RequestContext() {
    init();
  }

  public RequestContext(long sessionId) {
    init();
    this.sessionId = sessionId;
  }

  public RequestContext(long sessionId, Statement statement) {
    this(sessionId, statement, false);
  }

  public RequestContext(long sessionId, Statement statement, boolean useStream) {
    init();
    this.sessionId = sessionId;
    this.statement = statement;
    this.fromSQL = false;
    this.useStream = useStream;
  }

  public RequestContext(long sessionId, String sql) {
    this(sessionId, sql, false);
  }

  public RequestContext(long sessionId, String sql, boolean useStream) {
    init();
    this.sessionId = sessionId;
    this.sql = sql;
    this.fromSQL = true;
    this.sqlType = SqlType.Unknown;
    this.useStream = useStream;
  }

  public Object getExtraParam(String key) {
    return extraParams.getOrDefault(key, null);
  }

  public void setExtraParam(String key, Object value) {
    extraParams.put(key, value);
  }

  public boolean isUseStream() {
    return useStream;
  }

  public void setResult(Result result) {
    this.result = result;
    if (this.result != null) {
      this.result.setQueryId(id);
    }
    this.endTime = System.currentTimeMillis();
  }

  /** Adds a warning to the answer. Warnings accumulate: one never replaces another. */
  public synchronized void setWarningMsg(String warningMsg) {
    if (warningMsg == null || warningMsg.isEmpty()) {
      return;
    }
    String current = this.warningMsg;
    if (current == null || current.isEmpty()) {
      this.warningMsg = warningMsg;
    } else if (!current.contains(warningMsg)) {
      // what a caller must not miss comes first
      this.warningMsg =
          warningMsg.startsWith(STALE_REPLICA)
              ? warningMsg + " " + current
              : current + " " + warningMsg;
    }
  }

  public String getWarningMsg() {
    return warningMsg;
  }
}
