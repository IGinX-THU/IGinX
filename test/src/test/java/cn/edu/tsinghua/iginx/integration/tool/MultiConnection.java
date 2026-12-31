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
package cn.edu.tsinghua.iginx.integration.tool;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.*;
import static cn.edu.tsinghua.iginx.integration.controller.Controller.*;
import static org.junit.jupiter.api.Assertions.fail;

import cn.edu.tsinghua.iginx.exception.SessionException;
import cn.edu.tsinghua.iginx.pool.SessionPool;
import cn.edu.tsinghua.iginx.session.QueryDataSet;
import cn.edu.tsinghua.iginx.session.Session;
import cn.edu.tsinghua.iginx.session.SessionAggregateQueryDataSet;
import cn.edu.tsinghua.iginx.session.SessionExecuteSqlResult;
import cn.edu.tsinghua.iginx.session.SessionQueryDataSet;
import cn.edu.tsinghua.iginx.thrift.AggregateType;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import cn.edu.tsinghua.iginx.thrift.TagFilterType;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MultiConnection {

  private static final Logger LOGGER = LoggerFactory.getLogger(MultiConnection.class);

  private static Session session = null;

  private static SessionPool sessionPool = null;

  public MultiConnection(Session passedSession) {
    session = passedSession;
  }

  public MultiConnection(SessionPool passedSessionPool) {
    sessionPool = passedSessionPool;
  }

  public boolean isSession() {
    return session != null;
  }

  public boolean isSessionPool() {
    return sessionPool != null;
  }

  public boolean isClosed() {
    if (session != null) {
      return session.isClosed();
    }
    if (sessionPool != null) {
      return sessionPool.isClosed();
    }
    return true;
  }

  public void closeSession() throws SessionException {
    if (session != null) {
      session.closeSession();
    }
    if (sessionPool != null) {
      sessionPool.close();
    }
  }

  public void openSession() throws SessionException {
    if (session != null) {
      session.openSession();
    }
  }

  public void insertNonAlignedColumnRecords(
      List<String> paths,
      long[] timestamps,
      Object[] valuesList,
      List<DataType> dataTypeList,
      List<Map<String, String>> tagsList)
      throws SessionException {
    if (session != null) {
      session.insertNonAlignedColumnRecords(paths, timestamps, valuesList, dataTypeList, tagsList);
    } else if (sessionPool != null) {
      sessionPool.insertNonAlignedColumnRecords(
          paths, timestamps, valuesList, dataTypeList, tagsList);
    }
  }

  public void insertColumnRecords(
      List<String> paths,
      long[] timestamps,
      Object[] valuesList,
      List<DataType> dataTypeList,
      List<Map<String, String>> tagsList)
      throws SessionException {
    if (session != null) {
      session.insertColumnRecords(paths, timestamps, valuesList, dataTypeList, tagsList);
    } else if (sessionPool != null) {
      sessionPool.insertColumnRecords(paths, timestamps, valuesList, dataTypeList, tagsList);
    }
  }

  public void insertRowRecords(
      List<String> paths,
      long[] timestamps,
      Object[] valuesList,
      List<DataType> dataTypeList,
      List<Map<String, String>> tagsList)
      throws SessionException {
    if (session != null) {
      session.insertRowRecords(paths, timestamps, valuesList, dataTypeList, tagsList);
    } else if (sessionPool != null) {
      sessionPool.insertRowRecords(paths, timestamps, valuesList, dataTypeList, tagsList);
    }
  }

  public void insertNonAlignedRowRecords(
      List<String> paths,
      long[] timestamps,
      Object[] valuesList,
      List<DataType> dataTypeList,
      List<Map<String, String>> tagsList)
      throws SessionException {
    if (session != null) {
      session.insertNonAlignedRowRecords(paths, timestamps, valuesList, dataTypeList, tagsList);
    } else if (sessionPool != null) {
      sessionPool.insertNonAlignedRowRecords(paths, timestamps, valuesList, dataTypeList, tagsList);
    }
  }

  public void deleteColumns(List<String> paths) throws SessionException {
    deleteColumns(paths, null, null);
  }

  public void deleteColumns(
      List<String> paths, List<Map<String, List<String>>> tags, TagFilterType type)
      throws SessionException {
    try {
      if (session != null) {
        session.deleteColumns(paths, tags, type);
      } else if (sessionPool != null) {
        sessionPool.deleteColumns(paths, tags, type);
      }
    } catch (SessionException e) {
      if (e.toString().trim().contains(CLEAR_DUMMY_DATA_CAUTION)) {
        LOGGER.warn(CLEAR_DATA_WARNING);
      } else {
        LOGGER.error("Statement: \"{}\" execute fail. Caused by: ", CLEAR_DATA, e);
        fail();
      }
    }
  }

  public SessionAggregateQueryDataSet aggregateQuery(
      List<String> paths, long startKey, long endKey, AggregateType aggregateType)
      throws SessionException {
    if (session != null) {
      return session.aggregateQuery(paths, startKey, endKey, aggregateType);
    }
    if (sessionPool != null) {
      return sessionPool.aggregateQuery(paths, startKey, endKey, aggregateType);
    }
    return null;
  }

  // downsample query with time interval
  public SessionQueryDataSet downsampleQuery(
      List<String> paths, AggregateType aggregateType, long precision) throws SessionException {
    return downsampleQuery(paths, KEY_MIN_VAL, KEY_MAX_VAL, aggregateType, precision);
  }

  // downsample query without time interval
  public SessionQueryDataSet downsampleQuery(
      List<String> paths, long startKey, long endKey, AggregateType aggregateType, long precision)
      throws SessionException {
    if (session != null) {
      return session.downsampleQuery(paths, startKey, endKey, aggregateType, precision);
    }
    if (sessionPool != null) {
      return sessionPool.downsampleQuery(paths, startKey, endKey, aggregateType, precision);
    }
    return null;
  }

  public SessionQueryDataSet queryData(List<String> paths, long startKey, long endKey)
      throws SessionException {
    if (session != null) {
      return session.queryData(paths, startKey, endKey);
    }
    if (sessionPool != null) {
      return sessionPool.queryData(paths, startKey, endKey);
    }
    return null;
  }

  public SessionExecuteSqlResult executeSql(String statement) throws SessionException {
    if (session != null) {
      return session.executeSql(statement);
    }
    if (sessionPool != null) {
      return sessionPool.executeSql(statement);
    }
    return null;
  }

  public QueryDataSet executeSqlWithStream(String statement) throws SessionException {
    return executeSqlWithStream(statement, Integer.MAX_VALUE);
  }

  public QueryDataSet executeSqlWithStream(String statement, int fetchSize)
      throws SessionException {
    if (session != null) {
      return session.executeQuery(statement, fetchSize);
    }
    if (sessionPool != null) {
      return sessionPool.executeQuery(statement);
    }
    return null;
  }

  public void addStorageEngine(
      String ip, int port, StorageEngineType type, Map<String, String> extraParams)
      throws SessionException {
    if (session != null) {
      session.addStorageEngine(ip, port, type, extraParams);
    } else if (sessionPool != null) {
      sessionPool.addStorageEngine(ip, port, type, extraParams);
    }
  }

  public void deleteDataInColumns(List<String> paths, long startKey, long endKey)
      throws SessionException {
    deleteDataInColumns(paths, startKey, endKey, null, null);
  }

  public void deleteDataInColumns(
      List<String> paths,
      long startKey,
      long endKey,
      List<Map<String, List<String>>> tags,
      TagFilterType type)
      throws SessionException {
    try {
      if (session != null) {
        session.deleteDataInColumns(paths, startKey, endKey, tags, type);
      } else if (sessionPool != null) {
        sessionPool.deleteDataInColumns(paths, startKey, endKey, tags, type);
      }
    } catch (SessionException e) {
      if (e.toString().trim().contains(CLEAR_DUMMY_DATA_CAUTION)) {
        LOGGER.warn(CLEAR_DATA_WARNING);
      } else {
        LOGGER.error("Statement: \"{}\" execute fail. Caused by: ", CLEAR_DATA, e);
        fail();
      }
    }
  }

  public List<Long> getSessionIDs() {
    if (session != null) {
      return Collections.singletonList(session.getSessionId());
    } else if (sessionPool != null) {
      return sessionPool.getSessionIDs();
    } else {
      return new ArrayList<>();
    }
  }
}
