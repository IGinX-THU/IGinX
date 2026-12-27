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
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import lombok.Data;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Data
public class Result {

  private static final Logger LOGGER = LoggerFactory.getLogger(Result.class);

  private Status status;
  private List<String> paths;
  private List<Map<String, String>> tagsList;
  private List<DataType> dataTypes;
  private Long[] keys;
  private List<ByteBuffer> valuesList;
  private List<ByteBuffer> bitmapList;
  private boolean retainAllNullRows;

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
    if (retainAllNullRows) {
      resp.setRetainAllNullRows(true);
    }
    resp.setPaths(paths);
    resp.setTagsList(tagsList);
    resp.setDataTypeList(dataTypes);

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
    resp.setQueryId(queryId);
    // Successful commands such as INSERT have no row stream, but still own a query id.
    if (resultStream == null) return resp;
    try {
      List<String> paths = new ArrayList<>();
      List<Map<String, String>> tagsList = new ArrayList<>();
      List<DataType> types = new ArrayList<>();

      Header header = resultStream.getHeader();

      if (header.hasKey()) {
        paths.add(Field.KEY.getFullName());
        types.add(Field.KEY.getType());
        tagsList.add(new HashMap<>());
      }

      header
          .getFields()
          .forEach(
              field -> {
                // Unlike executeSql, this response shares one column list with the system key.
                String name = field.getFullName();
                paths.add(Field.KEY.getFullName().equals(name) ? "`key`" : name);
                types.add(field.getType());
                if (field.getTags() == null) {
                  tagsList.add(new HashMap<>());
                } else {
                  tagsList.add(field.getTags());
                }
              });

      // 先估算元信息大小
      int metadataSize = SizeLimiter.estimateMetadataSize(paths, tagsList, types);
      LOGGER.info("metadataSize: {}", metadataSize);
      if (metadataSize > SizeLimiter.DEFAULT_MAX_BYTES) {
        LOGGER.warn(
            "size of metadata is {} bytes, which exceeds DEFAULT_MAX_BYTES(100MB)", metadataSize);
      }

      // 收集行，直到达到 fetchSize 或超过默认最大字节数（100MB）
      SizeLimiter.LimitedResult limitedResult =
          SizeLimiter.collectRowsUntilLimit(
              resultStream, types, header.hasKey(), fetchSize, metadataSize);
      LOGGER.debug(
          "fetch {} rows, total size: {} bytes", limitedResult.rowCount, limitedResult.totalSize);

      resp.setColumns(paths);
      resp.setTagsList(tagsList);
      resp.setDataTypeList(types);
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
    if (resultStream == null) return resp;

    if (status != RpcUtils.SUCCESS && status.code != StatusCode.PARTIAL_SUCCESS.getStatusCode()) {
      return resp;
    }
    try {
      List<DataType> types = new ArrayList<>();

      Header header = resultStream.getHeader();

      if (header.hasKey()) {
        types.add(Field.KEY.getType());
      }

      resultStream.getHeader().getFields().forEach(field -> types.add(field.getType()));

      // 收集行，直到达到 fetchSize 或超过默认最大字节数（100MB）
      SizeLimiter.LimitedResult limitedResult =
          SizeLimiter.collectRowsUntilLimit(resultStream, types, header.hasKey(), fetchSize, 0);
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
        RowStream resultStream,
        List<DataType> types,
        boolean hasKey,
        int fetchSize,
        int initialSize)
        throws PhysicalException {
      List<ByteBuffer> valuesList = new ArrayList<>();
      List<ByteBuffer> bitmapList = new ArrayList<>();

      int totalSize = initialSize;
      int rowCount = 0;
      while (resultStream.hasNext() && rowCount < fetchSize) {
        Row row = resultStream.next();
        Object[] rawValues = row.getValues();
        Object[] rowValues = rawValues;
        if (hasKey) {
          rowValues = new Object[rawValues.length + 1];
          rowValues[0] = row.getKey();
          System.arraycopy(rawValues, 0, rowValues, 1, rawValues.length);
        }
        ByteBuffer valueBuf = ByteUtils.getRowByteBuffer(rowValues, types);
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
