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
package cn.edu.tsinghua.iginx.rest;

import cn.edu.tsinghua.iginx.constant.GlobalConstant;
import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.utils.ByteUtils;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.stream.Collectors;

/** JSON response bodies of {@link SessionResource}. */
final class SessionViews {

  private SessionViews() {}

  /** An acknowledgement; a partial success explains what has been left out. */
  static Map<String, Object> done(Status status) {
    Map<String, Object> view = new LinkedHashMap<>();
    putWarning(view, status);
    return view;
  }

  private static void putWarning(Map<String, Object> view, Status status) {
    if (status.getCode() == cn.edu.tsinghua.iginx.utils.RpcUtils.PARTIAL_SUCCESS.getCode())
      view.put("warning", status.getMessage());
  }

  static Map<String, Object> error(String message) {
    return Collections.singletonMap("error", message);
  }

  static Map<String, Object> sql(ExecuteSqlResp resp) {
    requireServerSide(resp.getType());
    Map<String, Object> view = new LinkedHashMap<>();
    view.put("type", resp.getType());
    putWarning(view, resp.getStatus());
    switch (resp.getType()) {
      case Query:
        putTable(
            view,
            resp.isSetKeys() ? ByteUtils.getLongArrayFromByteBuffer(resp.bufferForKeys()) : null,
            resp.getPaths(),
            resp.getTagsList(),
            resp.getDataTypeList(),
            resp.getQueryDataSet());
        break;
      case ShowColumns:
        view.put("columns", columns(resp.getPaths(), resp.getDataTypeList()));
        break;
      case GetReplicaNum:
        view.put("replicaNum", resp.getReplicaNum());
        break;
      case CountPoints:
        view.put("pointsNum", resp.getPointsNum());
        break;
      case ShowClusterInfo:
        putCluster(
            view,
            resp.getIginxInfos(),
            resp.getStorageEngineInfos(),
            resp.getMetaStorageInfos(),
            resp.getLocalMetaStorageInfo());
        break;
      case RegisterTask:
        // For a relative path the worker does nothing but ask the client for the module.
        if (!new File(resp.getUDFModulePath()).isAbsolute())
          throw new IllegalArgumentException(
              "The module path is relative. Upload the module with POST /api/v1/functions, "
                  + "or use an absolute path on the server");
        break;
      case ShowRegisterTask:
        view.put("functions", functions(resp.getRegisterTaskInfos()));
        break;
      case ShowJobStatus:
        view.put("jobState", resp.getJobState());
        break;
      case ShowEligibleJob:
        view.put("jobs", jobs(resp.getJobStateMap()));
        break;
      case ShowConfig:
        view.put("configs", resp.getConfigs());
        break;
      case ShowSessionID:
        view.put("sessionIds", ids(resp.getSessionIDList()));
        break;
      case ShowRules:
        view.put("rules", resp.getRules());
        break;
      case ShowUser:
        List<Map<String, Object>> users = new ArrayList<>();
        for (int i = 0; i < resp.getUsernames().size(); i++) {
          Map<String, Object> user = new LinkedHashMap<>();
          user.put("username", resp.getUsernames().get(i));
          user.put("type", resp.getUserTypes().get(i));
          user.put("auths", resp.getAuths().get(i));
          users.add(user);
        }
        view.put("users", users);
        break;
      default:
        break;
    }
    return view;
  }

  /**
   * The server only parses these statements and leaves the actual work, which involves local files,
   * to the RPC client. Reporting success for them would be wrong.
   */
  static void requireServerSide(SqlType type) {
    switch (type) {
      case LoadCsv:
        throw new IllegalArgumentException("Send the file and the statement to /api/v1/load/csv");
      case CommitTransformJob:
        throw new IllegalArgumentException("Send the job to /api/v1/transform/jobs");
      case ExportCsv:
      case ExportStream:
        throw new IllegalArgumentException(
            "INTO OUTFILE writes files on the client. "
                + "Send the query without it to /api/v1/sql/stream");
      default:
        break;
    }
  }

  static Map<String, Object> last(LastQueryResp resp) {
    Map<String, Object> view = new LinkedHashMap<>();
    putTable(
        view,
        resp.getQueryDataSet() == null
            ? null
            : ByteUtils.getLongArrayFromByteBuffer(resp.getQueryDataSet().bufferForKeys()),
        resp.getPaths(),
        resp.getTagsList(),
        resp.getDataTypeList(),
        resp.getQueryDataSet());
    return view;
  }

  private static void putTable(
      Map<String, Object> view,
      long[] keys,
      List<String> paths,
      List<Map<String, String>> tags,
      List<DataType> types,
      QueryDataSet dataSet) {
    List<String> names = new ArrayList<>();
    List<DataType> allTypes = new ArrayList<>();
    List<Map<String, String>> allTags = new ArrayList<>();
    if (keys != null) {
      names.add(GlobalConstant.KEY_NAME);
      allTypes.add(DataType.LONG);
      allTags.add(Collections.emptyMap());
    }
    // An empty result has no types, and possibly an empty list of paths.
    if (paths != null && types != null) {
      names.addAll(paths);
      allTypes.addAll(types);
      if (tags != null) allTags.addAll(tags);
    }
    putHeader(view, names, allTags, allTypes);
    List<List<Object>> rows = new ArrayList<>();
    if (dataSet != null) {
      List<List<Object>> values =
          ByteUtils.getValuesFromBufferAndBitmaps(
              types, dataSet.getValuesList(), dataSet.getBitmapList());
      for (int i = 0; i < values.size(); i++) {
        List<Object> row = readable(values.get(i));
        if (keys != null) row.add(0, keys[i]);
        rows.add(row);
      }
    }
    view.put("values", rows);
  }

  static Map<String, Object> streamHeader(ExecuteStatementResp resp) {
    Map<String, Object> view = new LinkedHashMap<>();
    view.put("type", resp.getType());
    putWarning(view, resp.getStatus());
    if (resp.isSetColumns())
      putHeader(view, resp.getColumns(), resp.getTagsList(), resp.getDataTypeList());
    return view;
  }

  private static void putHeader(
      Map<String, Object> view,
      List<String> columns,
      List<Map<String, String>> tags,
      List<DataType> types) {
    view.put("columns", columns);
    view.put("types", types);
    if (tags != null && tags.stream().anyMatch(map -> map != null && !map.isEmpty()))
      view.put("tags", tags);
  }

  static List<List<Object>> streamRows(QueryDataSetV2 dataSet, List<DataType> types) {
    if (dataSet == null || types == null) return Collections.emptyList();
    List<List<Object>> rows =
        ByteUtils.getValuesFromBufferAndBitmaps(
            types, dataSet.getValuesList(), dataSet.getBitmapList());
    rows.forEach(SessionViews::readable);
    return rows;
  }

  private static List<Object> readable(List<Object> row) {
    row.replaceAll(
        value ->
            value instanceof byte[] ? new String((byte[]) value, StandardCharsets.UTF_8) : value);
    return row;
  }

  static List<Map<String, Object>> columns(List<String> paths, List<DataType> types) {
    List<Map<String, Object>> columns = new ArrayList<>();
    if (paths == null) return columns;
    for (int i = 0; i < paths.size(); i++) {
      Map<String, Object> column = new LinkedHashMap<>();
      column.put("path", paths.get(i));
      column.put("dataType", types.get(i));
      columns.add(column);
    }
    return columns;
  }

  static Map<String, Object> cluster(GetClusterInfoResp resp) {
    Map<String, Object> view = new LinkedHashMap<>();
    putCluster(
        view,
        resp.getIginxInfos(),
        resp.getStorageEngineInfos(),
        resp.getMetaStorageInfos(),
        resp.getLocalMetaStorageInfo());
    return view;
  }

  private static void putCluster(
      Map<String, Object> view,
      List<IginxInfo> iginxInfos,
      List<StorageEngineInfo> storageEngineInfos,
      List<MetaStorageInfo> metaStorageInfos,
      LocalMetaStorageInfo localMetaStorageInfo) {
    List<Map<String, Object>> iginxs = new ArrayList<>();
    for (IginxInfo info : iginxInfos) {
      Map<String, Object> iginx = new LinkedHashMap<>();
      iginx.put("id", info.getId());
      iginx.put("ip", info.getIp());
      iginx.put("port", info.getPort());
      iginx.put("connectable", info.getConnectable());
      iginxs.add(iginx);
    }
    view.put("iginxs", iginxs);
    List<Map<String, Object>> engines = new ArrayList<>();
    for (StorageEngineInfo info : storageEngineInfos) {
      Map<String, Object> engine = new LinkedHashMap<>();
      engine.put("id", info.getId());
      engine.put("ip", info.getIp());
      engine.put("port", info.getPort());
      engine.put("type", info.getType());
      // The worker spells a missing prefix as the string "null".
      engine.put(
          "schemaPrefix", "null".equals(info.getSchemaPrefix()) ? null : info.getSchemaPrefix());
      engine.put("dataPrefix", "null".equals(info.getDataPrefix()) ? null : info.getDataPrefix());
      engine.put("connectable", info.getConnectable());
      engines.add(engine);
    }
    view.put("storageEngines", engines);
    if (metaStorageInfos != null) {
      List<Map<String, Object>> metaStorages = new ArrayList<>();
      for (MetaStorageInfo info : metaStorageInfos) {
        Map<String, Object> metaStorage = new LinkedHashMap<>();
        metaStorage.put("ip", info.getIp());
        metaStorage.put("port", info.getPort());
        metaStorage.put("type", info.getType());
        metaStorages.add(metaStorage);
      }
      view.put("metaStorages", metaStorages);
    }
    if (localMetaStorageInfo != null)
      view.put("localMetaStoragePath", localMetaStorageInfo.getPath());
  }

  private static List<Map<String, Object>> functions(List<RegisterTaskInfo> infos) {
    List<Map<String, Object>> functions = new ArrayList<>();
    for (RegisterTaskInfo info : infos) {
      Map<String, Object> function = new LinkedHashMap<>();
      function.put("name", info.getName());
      function.put("className", info.getClassName());
      function.put("fileName", info.getFileName());
      function.put("type", info.getType());
      function.put(
          "iginxs",
          info.getIpPortPair().stream()
              .map(pair -> pair.getIp() + ":" + pair.getPort())
              .collect(Collectors.toList()));
      functions.add(function);
    }
    return functions;
  }

  static Map<JobState, List<String>> jobs(Map<JobState, List<Long>> jobs) {
    Map<JobState, List<String>> view = new TreeMap<>();
    jobs.forEach((state, jobIds) -> view.put(state, ids(jobIds)));
    return view;
  }

  /** Generated ids exceed 2^53, which many JSON parsers cannot represent as a number. */
  private static List<String> ids(List<Long> ids) {
    return ids.stream().map(String::valueOf).collect(Collectors.toList());
  }
}
