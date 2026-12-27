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
package cn.edu.tsinghua.iginx.session;

import cn.edu.tsinghua.iginx.constant.GlobalConstant;
import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.utils.FormatUtils;
import cn.edu.tsinghua.iginx.utils.TimeUtils;
import java.nio.ByteBuffer;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.regex.Pattern;

public class SessionExecuteSqlResult {

  // Older ordered responses also quoted the last node of a qualified path.
  private static final Pattern QUOTED_KEY = Pattern.compile("(?i)^([^{}]*\\.)?`(key)`(?=\\{|$)");
  private static final Pattern BARE_KEY = Pattern.compile("(?i)^(key)(?=\\{|$)");

  static String displayLabel(String label, ColumnRole role) {
    if (role != ColumnRole.VALUE) {
      return role == ColumnRole.ROW_KEY ? GlobalConstant.KEY_NAME : label;
    }
    String path = label.indexOf('`') < 0 ? label : QUOTED_KEY.matcher(label).replaceFirst("$1$2");
    return BARE_KEY.matcher(path).replaceFirst("`$1`");
  }

  /** Interpret a raw key in the requested display unit, without changing its stored value. */
  public static String formatRowKey(long key, String pattern, String precision) {
    long scale = TimeUtils.getTimeInNs(1, TimeUtils.strToTimePrecision(precision));
    try {
      Instant instant;
      if (scale <= 1_000_000_000L) {
        long perSecond = 1_000_000_000L / scale;
        instant =
            Instant.ofEpochSecond(
                Math.floorDiv(key, perSecond), Math.floorMod(key, perSecond) * scale);
      } else {
        instant = Instant.ofEpochSecond(Math.multiplyExact(key, scale / 1_000_000_000L));
      }
      return DateTimeFormatter.ofPattern(pattern).withZone(ZoneId.systemDefault()).format(instant);
    } catch (ArithmeticException | DateTimeException e) {
      return Long.toString(key); // A valid LONG may be outside the calendar's range.
    }
  }

  private SqlType sqlType;
  private long[] keys;
  private List<String> paths;
  private List<String> displayPaths;
  private List<List<Object>> values;
  private List<DataType> dataTypeList;
  private List<Map<String, String>> tagsList;
  private List<ColumnRole> columnRoles;
  private boolean retainAllNullRows;
  private int replicaNum;
  private long pointsNum;
  private String parseErrorMsg;
  private List<IginxInfo> iginxInfos;
  private List<StorageEngineInfo> storageEngineInfos;
  private List<MetaStorageInfo> metaStorageInfos;
  private LocalMetaStorageInfo localMetaStorageInfo;
  private List<RegisterTaskInfo> registerTaskInfos;
  private long jobId;
  private JobState jobState;
  private Map<JobState, List<Long>> jobStateMap;
  private String jobYamlPath;
  private Map<String, String> configs;
  private String loadCsvPath;
  private String UDFModulePath;
  private List<Long> sessionIDs;
  private List<String> usernames;
  private List<UserType> userTypes;
  private List<Set<AuthType>> auths;

  private Map<String, Boolean> rules;

  // Only for mock test
  public SessionExecuteSqlResult() {}

  // Only for mock test
  public SessionExecuteSqlResult(
      SqlType sqlType,
      long[] keys,
      List<String> paths,
      List<List<Object>> values,
      List<DataType> dataTypeList) {
    this.sqlType = sqlType;
    this.keys = keys;
    this.paths = paths;
    this.values = values;
    this.dataTypeList = dataTypeList;
  }

  public SessionExecuteSqlResult(ExecuteSqlResp resp) {
    this.sqlType = resp.getType();
    this.parseErrorMsg = resp.getParseErrorMsg();
    switch (resp.getType()) {
      case GetReplicaNum:
        this.replicaNum = resp.getReplicaNum();
        break;
      case CountPoints: // TODO 需要在底层屏蔽系统级时间序列以及注释索引数据点
        this.pointsNum = resp.getPointsNum();
        break;
      case Query:
        constructQueryResult(resp);
        break;
      case ShowColumns:
        this.paths = resp.getPaths();
        this.dataTypeList = resp.getDataTypeList();
        break;
      case ShowClusterInfo:
        this.iginxInfos = resp.getIginxInfos();
        this.storageEngineInfos = resp.getStorageEngineInfos();
        this.metaStorageInfos = resp.getMetaStorageInfos();
        this.localMetaStorageInfo = resp.getLocalMetaStorageInfo();
        break;
      case ShowRegisterTask:
        this.registerTaskInfos = resp.getRegisterTaskInfos();
        break;
      case CommitTransformJob:
        this.jobId = resp.getJobId();
        this.jobYamlPath = resp.getJobYamlPath();
        break;
      case ShowJobStatus:
        this.jobState = resp.getJobState();
        break;
      case ShowEligibleJob:
        this.jobStateMap = resp.getJobStateMap();
        break;
      case ShowConfig:
        this.configs = resp.getConfigs();
        break;
      case LoadCsv:
        this.loadCsvPath = resp.getLoadCsvPath();
        break;
      case RegisterTask:
        this.UDFModulePath = resp.getUDFModulePath();
        break;
      case ShowSessionID:
        this.sessionIDs = resp.getSessionIDList();
        break;
      case ShowRules:
        this.rules = resp.getRules();
        break;
      case ShowUser:
        this.usernames = resp.getUsernames();
        this.userTypes = resp.getUserTypes();
        this.auths = resp.getAuths();
        break;
      default:
        break;
    }
  }

  private void constructQueryResult(ExecuteSqlResp resp) {
    paths = resp.isSetPaths() ? resp.getPaths() : Collections.emptyList();
    dataTypeList =
        resp.isSetDataTypeList() ? resp.getDataTypeList() : Collections.nCopies(paths.size(), null);
    tagsList = resp.getTagsList();
    retainAllNullRows = resp.isRetainAllNullRows();
    boolean keyed = resp.isSetHasRowKey() ? resp.isHasRowKey() : resp.isSetKeys();
    if (resp.isSetColumnRoles()) {
      columnRoles = Collections.unmodifiableList(new ArrayList<>(resp.getColumnRoles()));
      int keyCount = Collections.frequency(columnRoles, ColumnRole.ROW_KEY);
      if (columnRoles.size() - keyCount != paths.size()
          || paths.size() != dataTypeList.size()
          || (tagsList != null && paths.size() != tagsList.size())
          || (resp.isSetHasRowKey() && keyed != (keyCount > 0))) {
        throw new IllegalArgumentException("Inconsistent SQL column layout");
      }
      keyed = keyCount > 0;

      // The path API exposes physical names; only SQL labels disambiguate bare VALUE names.
      List<String> labels = paths;
      displayPaths = new ArrayList<>(labels.size());
      paths = new ArrayList<>(labels.size());
      for (ColumnRole role : columnRoles) {
        if (role == ColumnRole.ROW_KEY) {
          continue;
        }
        String label = displayLabel(labels.get(paths.size()), role);
        displayPaths.add(label);
        paths.add(
            role == ColumnRole.VALUE && label.indexOf('`') >= 0
                ? QUOTED_KEY.matcher(label).replaceFirst("$1$2")
                : label);
      }
    }

    cn.edu.tsinghua.iginx.thrift.QueryDataSet data = resp.getQueryDataSet();
    if (keyed) {
      ByteBuffer buffer = resp.keys;
      if (buffer == null && data != null) {
        buffer = data.keys;
      }
      keys = new long[buffer == null ? 0 : buffer.remaining() / Long.BYTES];
      if (buffer != null) {
        buffer.asLongBuffer().get(keys);
      }
    }
    values = new ArrayList<>();
    if (data != null) {
      for (int i = 0; i < data.valuesList.size(); i++) {
        values.add(
            Arrays.asList(
                QueryDataSet.decodeRow(
                    dataTypeList, data.valuesList.get(i), data.bitmapList.get(i))));
      }
    }
    if (keyed && keys.length != values.size()) {
      throw new IllegalArgumentException("SQL row key and value counts differ");
    }
  }

  public List<ColumnRole> getColumnRoles() {
    if (columnRoles != null) {
      return columnRoles;
    }
    List<ColumnRole> roles = new ArrayList<>();
    if (keys != null) {
      roles.add(ColumnRole.ROW_KEY);
    }
    roles.addAll(Collections.nCopies(paths == null ? 0 : paths.size(), ColumnRole.VALUE));
    return Collections.unmodifiableList(roles);
  }

  public boolean hasRowKey() {
    return getColumnRoles().contains(ColumnRole.ROW_KEY);
  }

  public boolean isRetainAllNullRows() {
    return retainAllNullRows;
  }

  // getPaths/getDataTypeList/getValues retain the original split-key API.
  private <T> List<T> inDisplayOrder(List<T> fields, T key) {
    List<ColumnRole> roles = getColumnRoles();
    List<T> displayed = new ArrayList<>(roles.size());
    int field = 0;
    for (ColumnRole role : roles) {
      displayed.add(role == ColumnRole.ROW_KEY ? key : fields.get(field++));
    }
    return displayed;
  }

  public List<String> getColumnList() {
    return inDisplayOrder(displayPaths == null ? paths : displayPaths, GlobalConstant.KEY_NAME);
  }

  public List<DataType> getDisplayDataTypes() {
    return inDisplayOrder(dataTypeList, DataType.LONG);
  }

  public List<Map<String, String>> getDisplayTags() {
    List<Map<String, String>> tags =
        tagsList == null ? Collections.nCopies(paths.size(), Collections.emptyMap()) : tagsList;
    return inDisplayOrder(tags, Collections.emptyMap());
  }

  public List<Object> getDisplayRow(int row) {
    return inDisplayOrder(values.get(row), keys == null ? null : keys[row]);
  }

  public List<List<String>> getResultInList(
      boolean needFormatTime, String timeFormat, String timePrecision) {
    List<List<String>> result = new ArrayList<>();
    if (sqlType == SqlType.Query) {
      result = cacheResult(needFormatTime, timeFormat, timePrecision);
    } else if (sqlType == SqlType.ShowColumns) {
      result.add(new ArrayList<>(Arrays.asList("Path", "DataType")));
      if (paths != null) {
        for (int i = 0; i < paths.size(); i++) {
          result.add(Arrays.asList(paths.get(i) + "", dataTypeList.get(i) + ""));
        }
      }
    } else if (sqlType == SqlType.GetReplicaNum) {
      result.add(new ArrayList<>(Collections.singletonList("Replica num")));
      result.add(new ArrayList<>(Collections.singletonList(replicaNum + "")));
    } else if (sqlType == SqlType.CountPoints) {
      result.add(new ArrayList<>(Collections.singletonList("Points num")));
      result.add(new ArrayList<>(Collections.singletonList(pointsNum + "")));
    } else if (sqlType == SqlType.ShowClusterInfo) {
      result = buildShowClusterInfoListResult();
    } else if (sqlType == SqlType.ShowRegisterTask) {
      result = buildShowRegisterTaskListResult();
    } else {
      result.add(new ArrayList<>(Collections.singletonList("Empty set")));
    }
    return result;
  }

  public void print(boolean needFormatTime, String timePrecision) {
    System.out.print(getResultInString(needFormatTime, timePrecision));
    if (parseErrorMsg != null) {
      System.out.println(parseErrorMsg);
    }
  }

  public String getResultInString(boolean needFormatTime, String timePrecision) {
    switch (sqlType) {
      case Query:
        return buildQueryResult(needFormatTime, timePrecision);
      case ShowColumns:
        return buildShowColumnsResult();
      case ShowClusterInfo:
        return buildShowClusterInfoResult();
      case ShowRegisterTask:
        return buildShowRegisterTaskResult();
      case ShowEligibleJob:
        return buildShowEligibleJobResult();
      case ShowSessionID:
        return buildShowSessionIDResult();
      case ShowConfig:
        return buildShowConfigResult();
      case ShowRules:
        return buildShowRulesResult();
      case ShowUser:
        return buildShowUserResult();
      case GetReplicaNum:
        return "Replica num: " + replicaNum + "\n";
      case CountPoints:
        return "Points num: " + pointsNum + "\n";
      case CommitTransformJob:
        return "job id: " + jobId + "\n";
      case ShowJobStatus:
        return "Job status: " + jobState + "\n";
      default:
        return "No data to print." + "\n";
    }
  }

  private String buildQueryResult(boolean needFormatTime, String timePrecision) {
    StringBuilder builder = new StringBuilder();
    builder.append("ResultSets:").append("\n");

    List<List<String>> cache =
        cacheResult(needFormatTime, FormatUtils.DEFAULT_TIME_FORMAT, timePrecision);
    builder.append(FormatUtils.formatResult(cache));

    builder.append(FormatUtils.formatCount(cache.size() - 1));
    return builder.toString();
  }

  private List<List<String>> cacheResult(
      boolean needFormatTime, String timeFormat, String timePrecision) {
    List<List<String>> cache = new ArrayList<>();
    List<ColumnRole> roles = getColumnRoles();
    List<String> label = new ArrayList<>(getColumnList());
    int annotationPathIndex = paths.lastIndexOf("title.description"); // TODO 不展示系统级时间序列
    int annotationColumnIndex = label.lastIndexOf("title.description");
    if (annotationPathIndex >= 0) {
      label.remove(annotationColumnIndex);
    }
    cache.add(label);
    for (int i = 0; i < values.size(); i++) {
      if (keys != null && (keys[i] == Long.MAX_VALUE - 1 || keys[i] == Long.MAX_VALUE - 2)) {
        continue;
      }
      // Check the split fields before inserting ROW_KEY slots. A key-only row has no fields.
      List<Object> fields = values.get(i);
      boolean isNull = !fields.isEmpty();
      for (int j = 0; j < fields.size(); j++) {
        isNull &= j == annotationPathIndex || fields.get(j) == null;
      }
      if (isNull && !retainAllNullRows) {
        continue;
      }
      List<Object> row = getDisplayRow(i);
      List<String> rowCache = new ArrayList<>(roles.size());
      for (int j = 0; j < roles.size(); j++) {
        if (annotationPathIndex >= 0 && j == annotationColumnIndex) {
          continue;
        }
        if (needFormatTime && roles.get(j) == ColumnRole.ROW_KEY) {
          long key = (Long) row.get(j);
          // Pre-layout results retain their legacy timestamp presentation.
          rowCache.add(
              columnRoles == null
                  ? FormatUtils.formatTime(key, timeFormat, timePrecision)
                  : formatRowKey(key, timeFormat, timePrecision));
        } else {
          rowCache.add(FormatUtils.valueToString(row.get(j)));
        }
      }
      cache.add(rowCache);
    }
    return cache;
  }

  private String buildShowColumnsResult() {
    StringBuilder builder = new StringBuilder();
    builder.append("Columns:").append("\n");
    int num = 0;
    if (paths != null) {
      List<List<String>> cache = new ArrayList<>();
      cache.add(new ArrayList<>(Arrays.asList("Path", "DataType")));
      for (int i = 0; i < paths.size(); i++) {
        if (!paths.get(i).equals("title.description")) { // TODO 不展示系统级时间序列
          cache.add(new ArrayList<>(Arrays.asList(paths.get(i), dataTypeList.get(i).toString())));
          num++;
        }
      }
      builder.append(FormatUtils.formatResult(cache));
    }
    builder.append(FormatUtils.formatCount(num));
    return builder.toString();
  }

  private String buildShowClusterInfoResult() {
    StringBuilder builder = new StringBuilder();

    if (iginxInfos != null && !iginxInfos.isEmpty()) {
      builder.append("IginX infos:").append("\n");
      List<List<String>> cache = new ArrayList<>();
      cache.add(new ArrayList<>(Arrays.asList("ID", "IP", "PORT", "CONNECTED")));
      for (IginxInfo info : iginxInfos) {
        cache.add(
            new ArrayList<>(
                Arrays.asList(
                    String.valueOf(info.getId()),
                    info.getIp(),
                    String.valueOf(info.getPort()),
                    info.getConnectable())));
      }
      builder.append(FormatUtils.formatResult(cache));
    }

    if (storageEngineInfos != null && !storageEngineInfos.isEmpty()) {
      builder.append("Storage engine infos:").append("\n");
      List<List<String>> cache = new ArrayList<>();
      cache.add(
          new ArrayList<>(
              Arrays.asList(
                  "ID", "IP", "PORT", "TYPE", "SCHEMA_PREFIX", "DATA_PREFIX", "CONNECTED")));
      for (StorageEngineInfo info : storageEngineInfos) {
        cache.add(
            new ArrayList<>(
                Arrays.asList(
                    String.valueOf(info.getId()),
                    info.getIp(),
                    String.valueOf(info.getPort()),
                    info.getType().toString(),
                    info.getSchemaPrefix(),
                    info.getDataPrefix(),
                    info.getConnectable())));
      }
      builder.append(FormatUtils.formatResult(cache));
    }

    if (metaStorageInfos != null && !metaStorageInfos.isEmpty()) {
      builder.append("Meta Storage infos:").append("\n");
      List<List<String>> cache = new ArrayList<>();
      cache.add(new ArrayList<>(Arrays.asList("IP", "PORT", "TYPE")));
      for (MetaStorageInfo info : metaStorageInfos) {
        cache.add(
            new ArrayList<>(
                Arrays.asList(info.getIp(), String.valueOf(info.getPort()), info.getType())));
      }
      builder.append(FormatUtils.formatResult(cache));
    }

    if (localMetaStorageInfo != null) {
      builder.append("Meta Storage path:").append("\n");
      List<List<String>> cache = new ArrayList<>();
      cache.add(new ArrayList<>(Collections.singletonList("PATH")));
      cache.add(new ArrayList<>(Collections.singletonList(localMetaStorageInfo.getPath())));
      builder.append(FormatUtils.formatResult(cache));
    }

    return builder.toString();
  }

  private String buildShowRegisterTaskResult() {
    StringBuilder builder = new StringBuilder();

    if (registerTaskInfos != null && !registerTaskInfos.isEmpty()) {
      builder.append("Functions info:").append("\n");
      List<List<String>> cache = new ArrayList<>();
      cache.add(
          new ArrayList<>(Arrays.asList("NAME", "CLASS_NAME", "FILE_NAME", "IP:PORT", "UDF_TYPE")));
      for (RegisterTaskInfo info : registerTaskInfos) {
        StringJoiner joiner = new StringJoiner(", ");
        for (IpPortPair p : info.getIpPortPair()) {
          joiner.add(String.format("%s:%d", p.getIp(), p.getPort()));
        }
        cache.add(
            new ArrayList<>(
                Arrays.asList(
                    info.getName(),
                    info.getClassName(),
                    info.getFileName(),
                    joiner.toString(),
                    info.getType().toString())));
      }
      builder.append(FormatUtils.formatResult(cache));
    }

    return builder.toString();
  }

  private String buildShowSessionIDResult() {
    StringBuilder builder = new StringBuilder();
    if (sessionIDs != null) {
      builder.append("Session ID List:").append("\n");
      List<List<String>> cache = new ArrayList<>();
      cache.add(new ArrayList<>(Collections.singletonList("SessionID")));
      for (long sessionID : sessionIDs) {
        cache.add(new ArrayList<>(Collections.singletonList(String.valueOf(sessionID))));
      }
      builder.append(FormatUtils.formatResult(cache));
    }
    return builder.toString();
  }

  private String buildShowConfigResult() {
    StringBuilder builder = new StringBuilder();
    if (configs != null) {
      builder.append("Config Info:").append("\n");
      List<List<String>> cache = new ArrayList<>();
      cache.add(new ArrayList<>(Arrays.asList("ConfigName", "ConfigValue")));
      configs.forEach(
          (name, value) -> {
            cache.add(new ArrayList<>(Arrays.asList(name, value)));
          });
      builder.append(FormatUtils.formatResult(cache));
    }
    return builder.toString();
  }

  private String buildShowRulesResult() {
    StringBuilder builder = new StringBuilder();
    if (rules != null) {
      builder.append("Current Rules Info:").append("\n");
      List<List<String>> cache = new ArrayList<>();
      cache.add(new ArrayList<>(Arrays.asList("RuleName", "Status")));
      for (Map.Entry<String, Boolean> entry : rules.entrySet()) {
        cache.add(new ArrayList<>(Arrays.asList(entry.getKey(), entry.getValue() ? "ON" : "OFF")));
      }
      builder.append(FormatUtils.formatResult(cache));
    }
    return builder.toString();
  }

  private String buildShowUserResult() {
    if (sqlType != SqlType.ShowUser) {
      throw new IllegalStateException("sqlType is not ShowUser");
    }
    StringBuilder builder = new StringBuilder();
    builder.append("User Info:").append("\n");
    List<List<String>> cache = new ArrayList<>();
    cache.add(new ArrayList<>(Arrays.asList("name", "type", "auths")));
    for (int i = 0; i < usernames.size(); i++) {
      cache.add(
          new ArrayList<>(
              Arrays.asList(
                  usernames.get(i), userTypes.get(i).toString(), auths.get(i).toString())));
    }
    builder.append(FormatUtils.formatResult(cache));

    return builder.toString();
  }

  private String buildShowEligibleJobResult() {
    StringBuilder builder = new StringBuilder();

    if (jobStateMap != null) {
      builder.append("Transform Id List:").append("\n");
      List<List<String>> cache = new ArrayList<>();
      cache.add(new ArrayList<>(Arrays.asList("Job State", "JobIdList")));
      for (Map.Entry<JobState, List<Long>> entry : jobStateMap.entrySet()) {
        JobState state = entry.getKey();
        for (long jobId : entry.getValue()) {
          cache.add(new ArrayList<>(Arrays.asList(state.toString(), String.valueOf(jobId))));
        }
      }
      builder.append(FormatUtils.formatResult(cache));
    }

    return builder.toString();
  }

  private List<List<String>> buildShowRegisterTaskListResult() {
    List<List<String>> resList = new ArrayList<>();

    StringBuilder builder = new StringBuilder();

    if (registerTaskInfos != null && !registerTaskInfos.isEmpty()) {
      resList.add(
          new ArrayList<>(Arrays.asList("NAME", "CLASS_NAME", "FILE_NAME", "IP:PORT", "UDF_TYPE")));
      for (RegisterTaskInfo info : registerTaskInfos) {
        StringJoiner joiner = new StringJoiner(", ");
        for (IpPortPair p : info.getIpPortPair()) {
          joiner.add(String.format("%s:%d", p.getIp(), p.getPort()));
        }
        resList.add(
            new ArrayList<>(
                Arrays.asList(
                    info.getName(),
                    info.getClassName(),
                    info.getFileName(),
                    joiner.toString(),
                    info.getType().toString())));
      }
    }
    return resList;
  }

  private List<List<String>> buildShowClusterInfoListResult() {
    List<List<String>> resList = new ArrayList<>();

    if (iginxInfos != null && !iginxInfos.isEmpty()) {
      resList.add(new ArrayList<>(Arrays.asList("IginX infos:")));
      resList.add(new ArrayList<>(Arrays.asList("ID", "IP", "PORT")));
      for (IginxInfo info : iginxInfos) {
        resList.add(
            new ArrayList<>(
                Arrays.asList(
                    String.valueOf(info.getId()), info.getIp(), String.valueOf(info.getPort()))));
      }
    }

    if (storageEngineInfos != null && !storageEngineInfos.isEmpty()) {
      resList.add(new ArrayList<>(Arrays.asList("Storage engine infos:")));
      resList.add(
          new ArrayList<>(
              Arrays.asList("ID", "IP", "PORT", "TYPE", "SCHEMA_PREFIX", "DATA_PREFIX")));
      for (StorageEngineInfo info : storageEngineInfos) {
        resList.add(
            new ArrayList<>(
                Arrays.asList(
                    String.valueOf(info.getId()),
                    info.getIp(),
                    String.valueOf(info.getPort()),
                    info.getType().toString(),
                    info.getSchemaPrefix(),
                    info.getDataPrefix())));
      }
    }

    if (metaStorageInfos != null && !metaStorageInfos.isEmpty()) {
      resList.add(new ArrayList<>(Arrays.asList("Meta Storage infos:")));
      resList.add(new ArrayList<>(Arrays.asList("IP", "PORT", "TYPE")));
      for (MetaStorageInfo info : metaStorageInfos) {
        resList.add(
            new ArrayList<>(
                Arrays.asList(info.getIp(), String.valueOf(info.getPort()), info.getType())));
      }
    }

    if (localMetaStorageInfo != null) {
      resList.add(new ArrayList<>(Arrays.asList("Meta Storage path:")));
      resList.add(new ArrayList<>(Collections.singletonList("PATH")));
      resList.add(new ArrayList<>(Collections.singletonList(localMetaStorageInfo.getPath())));
    }

    return resList;
  }

  public SqlType getSqlType() {
    return sqlType;
  }

  public void setSqlType(SqlType sqlType) {
    this.sqlType = sqlType;
  }

  public long[] getKeys() {
    return keys;
  }

  public void setKeys(long[] keys) {
    this.keys = keys;
  }

  public List<String> getPaths() {
    return paths;
  }

  public void setPaths(List<String> paths) {
    this.paths = paths;
    this.displayPaths = null;
  }

  public List<List<Object>> getValues() {
    return values;
  }

  public void setValues(List<List<Object>> values) {
    this.values = values;
  }

  public List<DataType> getDataTypeList() {
    return dataTypeList;
  }

  public void setDataTypeList(List<DataType> dataTypeList) {
    this.dataTypeList = dataTypeList;
  }

  public int getReplicaNum() {
    return replicaNum;
  }

  public long getPointsNum() {
    return pointsNum;
  }

  public String getParseErrorMsg() {
    return parseErrorMsg;
  }

  public long getJobId() {
    return jobId;
  }

  public JobState getJobState() {
    return jobState;
  }

  public String getJobYamlPath() {
    return jobYamlPath;
  }

  public List<RegisterTaskInfo> getRegisterTaskInfos() {
    return registerTaskInfos;
  }

  public String getLoadCsvPath() {
    return loadCsvPath;
  }

  public String getUDFModulePath() {
    return UDFModulePath;
  }

  public List<Long> getSessionIDs() {
    return sessionIDs;
  }

  public Map<String, String> getConfigs() {
    return configs;
  }
}
