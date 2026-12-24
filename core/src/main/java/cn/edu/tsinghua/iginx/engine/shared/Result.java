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

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.file.CSVFile;
import cn.edu.tsinghua.iginx.engine.shared.file.write.ExportCsv;
import cn.edu.tsinghua.iginx.exception.StatusCode;
import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.utils.Bitmap;
import cn.edu.tsinghua.iginx.utils.ByteUtils;
import cn.edu.tsinghua.iginx.utils.RpcUtils;
import cn.edu.tsinghua.iginx.utils.TagKVUtils;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import lombok.Data;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Data
public class Result {

  private static final Logger LOGGER = LoggerFactory.getLogger(Result.class);
  private static final int DEFAULT_FETCH_SIZE = 1000;

  private Status status;
  private List<String> paths;
  private List<Map<String, String>> tagsList;
  private List<DataType> dataTypes;
  private Long[] keys;
  private List<ByteBuffer> valuesList;
  private List<ByteBuffer> bitmapList;

  // Rejection before parsing still needs the required type in both SQL response structs.
  private SqlType sqlType = SqlType.Unknown;
  private Long pointsNum;
  private Integer replicaNum;

  private List<IginxInfo> iginxInfos;
  private List<StorageEngineInfo> storageEngineInfos;
  private List<MetaStorageInfo> metaStorageInfos;
  private LocalMetaStorageInfo localMetaStorageInfo;

  private List<RegisterTaskInfo> registerTaskInfos;

  private long queryId;
  private JobState jobState;
  private RowStream resultStream;
  private Header queryHeader;
  private SqlLayout streamLayout;
  // In-process callers have no session. RPC callers supply the negotiated capability.
  private boolean supportsOrderedProjection = true;

  private long jobId;
  private Map<JobState, List<Long>> jobStateMap;
  private String jobYamlPath;

  private Map<String, String> configs;

  private String exportByteStreamDir;

  private ExportCsv exportCsv;

  private String loadCSVPath;
  private List<String> loadCSVColumns;
  private Long loadCSVRecordNum;

  private String UDFModulePath;

  private List<Long> sessionIDs;

  private Map<String, Boolean> rules;

  private List<String> usernames;
  private List<UserType> userTypes;
  private List<Set<AuthType>> auths;

  public Result(Status status) {
    this.status = status;
    this.pointsNum = 0L;
    this.replicaNum = 0;
  }

  /** An omitted Thrift i32 reads as zero, but an explicit zero is not a valid page size. */
  public static int resolveFetchSize(boolean specified, int requested) {
    return specified ? requested : DEFAULT_FETCH_SIZE;
  }

  public static Status invalidFetchSize() {
    return RpcUtils.status(StatusCode.STATEMENT_EXECUTION_ERROR, "fetchSize must be positive.");
  }

  /** Keep physical names for path APIs. Only SQL responses use display names. */
  public void setQueryHeader(Header header) {
    queryHeader = header;
    paths = new ArrayList<>();
    tagsList = new ArrayList<>();
    dataTypes = new ArrayList<>();
    for (Field field : header.getFields()) {
      paths.add(field.getFullName());
      tagsList.add(field.getTags());
      dataTypes.add(field.getType());
    }
  }

  private static class SqlLayout {
    final List<ColumnRole> roles;
    final List<String> columns = new ArrayList<>();
    final List<DataType> types = new ArrayList<>();
    final List<Map<String, String>> tags = new ArrayList<>();
    final boolean hasRowKey;
    final boolean retainAllNullRows;

    SqlLayout(Header header, boolean inlineKeys) {
      roles = header.getColumnRoles();
      hasRowKey = header.hasKey();
      retainAllNullRows = header.isRetainAllNullRows();
      int fieldIndex = 0;
      for (ColumnRole role : roles) {
        if (role == ColumnRole.ROW_KEY && !inlineKeys) {
          continue;
        }
        Field field = role == ColumnRole.ROW_KEY ? Field.KEY : header.getField(fieldIndex++);
        columns.add(displayName(field, role));
        types.add(field.getType());
        tags.add(field.getTags());
      }
    }

    private static String displayName(Field field, ColumnRole role) {
      String name = field.getName();
      if (role == ColumnRole.VALUE && name.equalsIgnoreCase(Field.KEY.getName())) {
        return TagKVUtils.toFullName("`" + name + "`", field.getTags());
      }
      return field.getFullName();
    }

    boolean requiresOrderedProjection() {
      if (roles.lastIndexOf(ColumnRole.ROW_KEY) > 0) {
        return true;
      }
      Set<String> seen = new HashSet<>();
      int firstField = hasRowKey && columns.size() == roles.size() ? 1 : 0;
      for (int i = firstField; i < columns.size(); i++) {
        String column = columns.get(i);
        if (!seen.add(column) || column.equals(Field.KEY.getName())) {
          return true;
        }
      }
      return false;
    }

    Object[] inline(Row row) {
      if (!hasRowKey) {
        return row.getValues();
      }
      Object[] values = new Object[roles.size()];
      int fieldIndex = 0;
      for (int i = 0; i < roles.size(); i++) {
        values[i] = roles.get(i) == ColumnRole.ROW_KEY ? row.getKey() : row.getValue(fieldIndex++);
      }
      return values;
    }
  }

  private Status layoutError(SqlLayout layout, Header header, boolean streaming) {
    if (exportByteStreamDir != null && header.getFieldSize() == 0) {
      return RpcUtils.status(
          StatusCode.STATEMENT_EXECUTION_ERROR, "AS STREAM requires a non-row-key column.");
    }
    // Legacy clients drop all-null value rows (but preserve zero-width key-only rows)
    // and assume that the first column of a byte stream is always the row key.
    if (!supportsOrderedProjection
        && (layout.requiresOrderedProjection()
            // executeSql has already serialized every row. A non-null value always takes
            // at least one byte (even empty BINARY has a length prefix). For a cursor we
            // cannot rule out a later all-null row before returning the first page.
            || (layout.retainAllNullRows
                && header.getFieldSize() > 0
                && (streaming
                    || (valuesList != null
                        && valuesList.stream().anyMatch(v -> !v.hasRemaining()))))
            || (exportByteStreamDir != null && !layout.hasRowKey))) {
      return RpcUtils.status(
          StatusCode.STATEMENT_EXECUTION_ERROR,
          "Upgrade the client to preserve this SQL result layout and its rows.");
    }
    return null;
  }

  public QueryDataResp getQueryDataResp() {
    QueryDataResp resp = new QueryDataResp(status);
    resp.setPaths(paths);
    resp.setTagsList(tagsList);
    resp.setDataTypeList(dataTypes);
    if (keys == null || keys.length == 0) {
      resp.setQueryDataSet(
          new QueryDataSet(ByteBuffer.allocate(0), new ArrayList<>(), new ArrayList<>()));
      return resp;
    }
    ByteBuffer keyBuffer = ByteUtils.getByteBufferFromLongArray(keys);
    resp.setQueryDataSet(new QueryDataSet(keyBuffer, valuesList, bitmapList));
    return resp;
  }

  public AggregateQueryResp getAggregateQueryResp() {
    AggregateQueryResp resp = new AggregateQueryResp(status);
    resp.setPaths(paths);
    resp.setTagsList(tagsList);
    resp.setDataTypeList(dataTypes);
    if (valuesList == null || valuesList.size() == 0) {
      resp.setValuesList(ByteBuffer.allocate(0));
      return resp;
    }
    resp.setValuesList(valuesList.get(0));
    return resp;
  }

  public DownsampleQueryResp getDownSampleQueryResp() {
    DownsampleQueryResp resp = new DownsampleQueryResp(status);
    resp.setPaths(paths);
    resp.setTagsList(tagsList);
    resp.setDataTypeList(dataTypes);
    if (keys == null || keys.length == 0) {
      resp.setQueryDataSet(
          new QueryDataSet(ByteBuffer.allocate(0), new ArrayList<>(), new ArrayList<>()));
      return resp;
    }
    ByteBuffer keyBuffer = ByteUtils.getByteBufferFromLongArray(keys);
    resp.setQueryDataSet(new QueryDataSet(keyBuffer, valuesList, bitmapList));
    return resp;
  }

  public LastQueryResp getLastQueryResp() {
    LastQueryResp resp = new LastQueryResp(status);
    resp.setPaths(paths);
    resp.setTagsList(tagsList);
    resp.setDataTypeList(dataTypes);
    if (keys == null || keys.length == 0) {
      resp.setQueryDataSet(
          new QueryDataSet(ByteBuffer.allocate(0), new ArrayList<>(), new ArrayList<>()));
      return resp;
    }
    ByteBuffer keyBuffer = ByteUtils.getByteBufferFromLongArray(keys);
    resp.setQueryDataSet(new QueryDataSet(keyBuffer, valuesList, bitmapList));
    return resp;
  }

  public ShowColumnsResp getShowColumnsResp() {
    ShowColumnsResp resp = new ShowColumnsResp(status);
    resp.setPaths(paths);
    resp.setTagsList(tagsList);
    resp.setDataTypeList(dataTypes);
    return resp;
  }

  public ExecuteSqlResp getExecuteSqlResp() {
    ExecuteSqlResp resp = new ExecuteSqlResp(status, sqlType);
    if (status != RpcUtils.SUCCESS && status.code != StatusCode.PARTIAL_SUCCESS.getStatusCode()) {
      resp.setParseErrorMsg(status.getMessage());
      return resp;
    }

    resp.setReplicaNum(replicaNum);
    resp.setPointsNum(pointsNum);
    resp.setPaths(paths);
    resp.setTagsList(tagsList);
    resp.setDataTypeList(dataTypes);

    if (queryHeader != null) {
      SqlLayout layout = new SqlLayout(queryHeader, false);
      Status error = layoutError(layout, queryHeader, false);
      if (error != null) {
        return new ExecuteSqlResp(error, sqlType).setParseErrorMsg(error.getMessage());
      }
      resp.setPaths(layout.columns);
      resp.setDataTypeList(layout.types);
      resp.setTagsList(layout.tags);
      resp.setHasRowKey(layout.hasRowKey);
      resp.setColumnRoles(layout.roles);
      resp.setRetainAllNullRows(layout.retainAllNullRows);
    }

    if (valuesList != null) {
      if (keys != null) {
        ByteBuffer keyBuffer = ByteUtils.getByteBufferFromLongArray(keys);
        resp.setKeys(keyBuffer);
        resp.setQueryDataSet(new QueryDataSet(keyBuffer, valuesList, bitmapList));
      } else {
        resp.setQueryDataSet(new QueryDataSet(ByteBuffer.allocate(0), valuesList, bitmapList));
      }
    }

    resp.setIginxInfos(iginxInfos);
    resp.setStorageEngineInfos(storageEngineInfos);
    resp.setMetaStorageInfos(metaStorageInfos);
    resp.setLocalMetaStorageInfo(localMetaStorageInfo);
    resp.setRegisterTaskInfos(registerTaskInfos);
    resp.setJobId(jobId);
    resp.setJobState(jobState);
    resp.setJobStateMap(jobStateMap);
    resp.setJobYamlPath(jobYamlPath);
    resp.setConfigs(configs);
    // INFILE AS CSV
    resp.setLoadCsvPath(loadCSVPath);
    resp.setSessionIDList(sessionIDs);
    resp.setRules(rules);
    // import udf
    resp.setUDFModulePath(UDFModulePath);
    // SHOW USER
    resp.setUsernames(usernames);
    resp.setUserTypes(userTypes);
    resp.setAuths(auths);
    return resp;
  }

  public ExecuteStatementResp getExecuteStatementResp(int fetchSize) {
    ExecuteStatementResp resp = new ExecuteStatementResp(status, sqlType);
    resp.setWarningMsg(status.getMessage());
    if (status != RpcUtils.SUCCESS && status.code != StatusCode.PARTIAL_SUCCESS.getStatusCode()) {
      return resp;
    }
    if (fetchSize <= 0) {
      Status error = invalidFetchSize();
      return resp.setStatus(error).setWarningMsg(error.getMessage());
    }
    resp.setQueryId(queryId);
    // Successful commands such as INSERT have no row stream, but still own a query id.
    if (resultStream == null) return resp;
    try {
      Header header = resultStream.getHeader();
      streamLayout = new SqlLayout(header, true);
      Status error = layoutError(streamLayout, header, true);
      if (error != null) {
        status = error;
        resultStream.close();
        return resp.setStatus(error).setWarningMsg(error.getMessage());
      }

      // 先估算元信息大小
      int metadataSize =
          SizeLimiter.estimateMetadataSize(
                  streamLayout.columns, streamLayout.tags, streamLayout.types)
              + Integer.BYTES * streamLayout.roles.size();
      LOGGER.info("metadataSize: {}", metadataSize);
      if (metadataSize > SizeLimiter.DEFAULT_MAX_BYTES) {
        LOGGER.warn(
            "size of metadata is {} bytes, which exceeds DEFAULT_MAX_BYTES(100MB)", metadataSize);
      }

      // 收集行，直到达到 fetchSize 或超过默认最大字节数（100MB）
      SizeLimiter.LimitedResult limitedResult =
          SizeLimiter.collectRowsUntilLimit(resultStream, streamLayout, fetchSize, metadataSize);
      LOGGER.debug(
          "fetch {} rows, total size: {} bytes", limitedResult.rowCount, limitedResult.totalSize);

      resp.setColumns(streamLayout.columns);
      resp.setTagsList(streamLayout.tags);
      resp.setDataTypeList(streamLayout.types);
      resp.setHasRowKey(streamLayout.hasRowKey);
      resp.setColumnRoles(streamLayout.roles);
      resp.setRetainAllNullRows(streamLayout.retainAllNullRows);
      resp.setQueryDataSet(new QueryDataSetV2(limitedResult.valuesList, limitedResult.bitmapList));

      // OUTFILE AS STREAM
      resp.setExportStreamDir(exportByteStreamDir);

      // OUTFILE AS CSV
      if (exportCsv != null) {
        CSVFile csvFile = exportCsv.getCsvFile();
        resp.setExportCSV(
            new ExportCSV(
                exportCsv.getFilepath(),
                exportCsv.isExportHeader(),
                csvFile.getDelimiter(),
                csvFile.isOptionallyQuote(),
                (short) csvFile.getQuote(),
                (short) csvFile.getEscaped(),
                csvFile.getRecordSeparator()));
      }
    } catch (PhysicalException e) {
      LOGGER.error("unexpected error when load row stream: ", e);
      if (resultStream instanceof cn.edu.tsinghua.iginx.engine.shared.data.read.DeadlineRowStream) {
        resultStream.getContext().getSqlControl().cancel("SQL result read failed.");
        resp.setStatus(RpcUtils.status(StatusCode.STATEMENT_EXECUTION_ERROR, e.getMessage()));
      } else resp.setStatus(RpcUtils.FAILURE);
    }
    return resp;
  }

  public LoadCSVResp getLoadCSVResp() {
    LoadCSVResp resp = new LoadCSVResp(status);
    if (status != RpcUtils.SUCCESS && status.code != StatusCode.PARTIAL_SUCCESS.getStatusCode()) {
      resp.setParseErrorMsg(status.getMessage());
      return resp;
    }
    resp.setColumns(loadCSVColumns);
    resp.setRecordsNum(loadCSVRecordNum);
    return resp;
  }

  public LoadUDFResp getLoadUDFResp() {
    LoadUDFResp resp = new LoadUDFResp(status);

    if (status != RpcUtils.SUCCESS && status.code != StatusCode.PARTIAL_SUCCESS.getStatusCode()) {
      resp.setParseErrorMsg(status.getMessage());
      return resp;
    }
    resp.setUDFModulePath(UDFModulePath);
    return resp;
  }

  public FetchResultsResp fetch(int fetchSize) {
    FetchResultsResp resp = new FetchResultsResp(status, false);
    if (status != RpcUtils.SUCCESS && status.code != StatusCode.PARTIAL_SUCCESS.getStatusCode()) {
      return resp;
    }
    if (fetchSize <= 0) {
      return resp.setStatus(invalidFetchSize());
    }
    if (resultStream == null) return resp;
    try {
      if (streamLayout == null) {
        streamLayout = new SqlLayout(resultStream.getHeader(), true);
      }

      // 收集行，直到达到 fetchSize 或超过默认最大字节数（100MB）
      SizeLimiter.LimitedResult limitedResult =
          SizeLimiter.collectRowsUntilLimit(resultStream, streamLayout, fetchSize, 0);
      LOGGER.debug(
          "fetch {} rows, total size: {} bytes", limitedResult.rowCount, limitedResult.totalSize);

      resp.setHasMoreResults(resultStream.hasNext());
      resp.setQueryDataSet(new QueryDataSetV2(limitedResult.valuesList, limitedResult.bitmapList));
    } catch (PhysicalException e) {
      LOGGER.error("unexpected error when load row stream: ", e);
      if (resultStream instanceof cn.edu.tsinghua.iginx.engine.shared.data.read.DeadlineRowStream) {
        resultStream.getContext().getSqlControl().cancel("SQL result read failed.");
        resp.setStatus(RpcUtils.status(StatusCode.STATEMENT_EXECUTION_ERROR, e.getMessage()));
      } else resp.setStatus(RpcUtils.FAILURE);
    }
    return resp;
  }

  static class SizeLimiter {

    static final int DEFAULT_MAX_BYTES = 100 * 1024 * 1024; // 100MB

    static class LimitedResult {
      public final List<ByteBuffer> valuesList;
      public final List<ByteBuffer> bitmapList;
      public final int totalSize;
      public final int rowCount;

      public LimitedResult(
          List<ByteBuffer> valuesList, List<ByteBuffer> bitmapList, int totalSize, int rowCount) {
        this.valuesList = valuesList;
        this.bitmapList = bitmapList;
        this.totalSize = totalSize;
        this.rowCount = rowCount;
      }
    }

    public static int estimateMetadataSize(
        List<String> paths, List<Map<String, String>> tagsList, List<DataType> types) {
      int size = 0;
      for (String path : paths) {
        size += path.getBytes(StandardCharsets.UTF_8).length;
      }
      for (Map<String, String> tags : tagsList) {
        for (Map.Entry<String, String> entry : tags.entrySet()) {
          size += entry.getKey().getBytes(StandardCharsets.UTF_8).length;
          size += entry.getValue().getBytes(StandardCharsets.UTF_8).length;
        }
      }
      size += types.size();
      return size;
    }

    public static LimitedResult collectRowsUntilLimit(
        RowStream resultStream, SqlLayout layout, int fetchSize, int initialSize)
        throws PhysicalException {
      List<ByteBuffer> valuesList = new ArrayList<>();
      List<ByteBuffer> bitmapList = new ArrayList<>();

      int totalSize = initialSize;
      int rowCount = 0;
      while (rowCount < fetchSize && resultStream.hasNext()) {
        Object[] rowValues = layout.inline(resultStream.next());
        ByteBuffer valueBuf = ByteUtils.getRowByteBuffer(rowValues, layout.types);
        Bitmap bitmap = new Bitmap(rowValues.length);
        for (int i = 0; i < rowValues.length; i++) {
          if (rowValues[i] != null) {
            bitmap.mark(i);
          }
        }
        ByteBuffer bitmapBuf = ByteBuffer.wrap(bitmap.getBytes());
        valuesList.add(valueBuf);
        bitmapList.add(bitmapBuf);
        rowCount++;
        totalSize += valueBuf.remaining() + bitmapBuf.remaining();
        if (totalSize > DEFAULT_MAX_BYTES) {
          break;
        }
      }

      return new LimitedResult(valuesList, bitmapList, totalSize, rowCount);
    }
  }
}
