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
package cn.edu.tsinghua.iginx.relational.query.entity;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.DOT;
import static cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils.validate;
import static cn.edu.tsinghua.iginx.relational.tools.Constants.*;
import static cn.edu.tsinghua.iginx.relational.tools.HashUtils.toHash;
import static cn.edu.tsinghua.iginx.relational.tools.TagKVUtils.splitFullName;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.exception.RowFetchException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils;
import cn.edu.tsinghua.iginx.engine.physical.storage.utils.TagKVUtils;
import cn.edu.tsinghua.iginx.engine.shared.RequestJdbc;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.FilterType;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.relational.meta.AbstractRelationalMeta;
import cn.edu.tsinghua.iginx.relational.meta.JDBCMeta;
import cn.edu.tsinghua.iginx.relational.tools.BinaryShadowUtils;
import cn.edu.tsinghua.iginx.relational.tools.RelationSchema;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.io.IOException;
import java.io.Reader;
import java.sql.*;
import java.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RelationQueryRowStream implements RowStream {

  private static final Logger LOGGER = LoggerFactory.getLogger(RelationQueryRowStream.class);

  private final List<ResultSet> resultSets;

  private final Header header;

  private List<Field> rawFields; // 数据库结果集里的列，原列和它的影子列是分开的两列

  private List<String> rawColumnNames; // rawFields 中每一列在数据库中的列名

  private int[] rawToOutput; // rawFields 中每一列对应返回给 IGinX 的第几列，原列和它的影子列对应同一列

  private boolean hasShadow = false; // 结果集里是否有影子列，没有时不需要合并

  private final boolean isDummy;

  private final boolean isAgg;

  private final Filter filter;

  private boolean[] gotNext; // 标记每个结果集是否已经获取到下一行，如果是，则在下次调用 next() 时无需再调用该结果集的 next()

  private long[] cachedKeys; // 缓存每个结果集当前的 key 列的值

  private Object[] cachedValues; // 缓存每列当前的值

  private int[] resultSetSizes; // 记录每个结果集的列数

  private Row cachedRow;

  private boolean hasCachedRow;

  private List<Boolean> resultSetHasColumnWithTheSameName;

  private List<Connection> connList;

  private AbstractRelationalMeta relationalMeta;

  private Map<String, String> fullName2Name; // 记录带tagkv的fullname到不带tagkv的name的映射

  private String fullKeyName = KEY_NAME;

  private boolean isPushDown = false;

  private Map<String, DataType> sumResType; // 记录聚合下推的sum的返回类型（需要提前计算，因为PG会统一返回小数）

  private boolean needFilter = false;

  private String engine;

  public RelationQueryRowStream(
      List<String> databaseNameList,
      List<ResultSet> resultSets,
      boolean isDummy,
      Filter filter,
      TagFilter tagFilter,
      List<Connection> connList,
      AbstractRelationalMeta relationalMeta)
      throws SQLException {
    this(
        databaseNameList,
        resultSets,
        isDummy,
        filter,
        tagFilter,
        connList,
        relationalMeta,
        null,
        null,
        false);
  }

  public RelationQueryRowStream(
      List<String> databaseNameList,
      List<ResultSet> resultSets,
      boolean isDummy,
      Filter filter,
      TagFilter tagFilter,
      List<Connection> connList,
      AbstractRelationalMeta relationalMeta,
      Map<String, DataType> sumResType,
      Map<String, String> fullName2Name,
      boolean isAgg)
      throws SQLException {
    this.resultSets = resultSets;
    this.isDummy = isDummy;
    this.filter = filter;
    this.connList = connList;
    this.relationalMeta = relationalMeta;
    this.isAgg = isAgg;
    this.sumResType = sumResType;

    if (resultSets.isEmpty()) {
      this.header = new Header(Field.KEY, Collections.emptyList());
      return;
    }

    boolean filterByTags = tagFilter != null;

    Field key = null;
    List<Field> fields = new ArrayList<>();
    this.resultSetSizes = new int[resultSets.size()];
    this.rawColumnNames = new ArrayList<>();
    List<Boolean> rawIsShadow = new ArrayList<>();
    this.resultSetHasColumnWithTheSameName = new ArrayList<>();

    needFilter = (!isAgg && resultSets.size() != 1) || isDummy;
    Set<FilterType> filterTypes = FilterUtils.getFilterType(filter);
    needFilter |= filterTypes.contains(FilterType.Expr);

    JDBCMeta jdbcMeta = (JDBCMeta) relationalMeta;
    this.engine = jdbcMeta.getStorageEngineMeta().getExtraParams().get("engine");
    for (int i = 0; i < resultSets.size(); i++) {
      ResultSetMetaData resultSetMetaData = resultSets.get(i).getMetaData();

      Set<String> columnNameSet = new HashSet<>(); // 用于检查该resultSet中是否有同名的column

      int cnt = 0;
      for (int j = 1; j <= resultSetMetaData.getColumnCount(); j++) {
        String tableName = resultSetMetaData.getTableName(j);
        String columnName = resultSetMetaData.getColumnLabel(j);
        String columnType = resultSetMetaData.getColumnTypeName(j);
        int precision = resultSetMetaData.getPrecision(j);
        int scale = resultSetMetaData.getScale(j);

        if (j == 1 && columnName.contains(KEY_NAME) && columnName.contains(DOT)) {
          isPushDown = true;
        }

        if (!relationalMeta.isSupportFullJoin() && isPushDown) {
          System.out.println(columnName);
          RelationSchema relationSchema =
              new RelationSchema(columnName, isDummy, relationalMeta.getQuote());
          tableName = relationSchema.getTableName();
          columnName = relationSchema.getColumnName();
        }

        columnNameSet.add(columnName);

        if (j == 1 && columnName.equals(KEY_NAME)) {
          key = Field.KEY;
          this.fullKeyName = resultSetMetaData.getColumnLabel(j);
          continue;
        }
        boolean isShadow = !isAgg && BinaryShadowUtils.isShadow(columnName);
        Pair<String, Map<String, String>> namesAndTags =
            splitFullName(isShadow ? BinaryShadowUtils.toBase(columnName) : columnName);
        Field field;
        DataType type =
            isShadow
                ? DataType.BINARY
                : relationalMeta
                    .getDataTypeTransformer()
                    .fromEngineType(columnType, precision, scale);
        if (isAgg
            && sumResType != null
            && sumResType.containsKey(fullName2Name.getOrDefault(columnName, columnName))) {
          type = sumResType.get(fullName2Name.getOrDefault(columnName, columnName));
        }
        String databaseName = databaseNameList.get(i);
        String path;
        if (isDummy) {
          path =
              databaseName
                  + DOT
                  + (isAgg || !relationalMeta.jdbcSupportGetTableNameFromResultSet()
                      ? ""
                      : tableName + DOT)
                  + namesAndTags.k;
        } else {
          path =
              (isAgg || !relationalMeta.jdbcSupportGetTableNameFromResultSet()
                      ? ""
                      : getLogicalTableName(tableName) + DOT)
                  + namesAndTags.k;
          if (!isAgg && !relationalMeta.isSupportCreateDatabase()) {
            path = path.substring(databaseName.length() + 1);
          }
        }

        if (isAgg && fullName2Name.containsKey(path)) {
          field = new Field(fullName2Name.get(path), path, type, namesAndTags.v);
        } else {
          field = new Field(path, type, namesAndTags.v);
        }

        if (filterByTags && !TagKVUtils.match(namesAndTags.v, tagFilter)) {
          continue;
        }
        rawColumnNames.add(columnName);
        rawIsShadow.add(isShadow);
        fields.add(field);
        cnt++;
      }
      resultSetSizes[i] = cnt;

      if (columnNameSet.size() != resultSetMetaData.getColumnCount()) {
        resultSetHasColumnWithTheSameName.add(true);
      } else {
        resultSetHasColumnWithTheSameName.add(false);
      }
    }

    this.rawFields = fields;
    this.header = new Header(key, mergeShadowFields(fields, rawIsShadow));
    hasShadow = rawIsShadow.contains(true);
    needFilter |= hasShadow;

    this.gotNext = new boolean[resultSets.size()];
    Arrays.fill(gotNext, false);
    this.cachedKeys = new long[resultSets.size()];
    Arrays.fill(cachedKeys, Long.MAX_VALUE);
    this.cachedValues = new Object[rawFields.size()];
    Arrays.fill(cachedValues, null);
    this.cachedRow = null;
    this.hasCachedRow = false;
  }

  @Override
  public Header getHeader() {
    return header;
  }

  @Override
  public void close() {
    try {
      for (ResultSet resultSet : resultSets) {
        resultSet.close();
      }
      for (Connection conn : connList) {
        conn.close();
      }
    } catch (SQLException e) {
      LOGGER.error("error occurred when closing resultSets or connections", e);
    }
  }

  @Override
  public boolean hasNext() throws PhysicalException {
    if (resultSets.isEmpty()) {
      return false;
    }

    try {
      if (!hasCachedRow) {
        cacheOneRow();
      }
    } catch (SQLException | PhysicalException e) {
      throw new RowFetchException("unexpected error: ", e);
    }

    return cachedRow != null;
  }

  @Override
  public Row next() throws PhysicalException {
    try {
      Row row;
      if (!hasCachedRow) {
        cacheOneRow();
      }
      row = cachedRow;
      hasCachedRow = false;
      cachedRow = null;
      return row;
    } catch (SQLException | PhysicalException e) {
      throw new RowFetchException("unexpected error: ", e);
    }
  }

  private void cacheOneRow() throws SQLException, PhysicalException {
    while (true) {
      boolean hasNext = false;
      long key;
      Object[] values = new Object[rawFields.size()];

      int startIndex = 0;
      int endIndex = 0;
      for (int i = 0; i < resultSets.size(); i++) {
        ResultSet resultSet = resultSets.get(i);
        if (resultSetSizes[i] == 0) {
          continue;
        }
        endIndex += resultSetSizes[i];
        if (!gotNext[i]) {
          int resultIndex = i;
          int firstColumn = startIndex;
          int lastColumn = endIndex;
          hasNext |=
              RequestJdbc.readRow(
                  resultSet, rows -> cacheNextRow(rows, resultIndex, firstColumn, lastColumn));
        } else {
          hasNext = true;
        }
        startIndex = endIndex;
      }

      if (hasNext) {
        key = Arrays.stream(cachedKeys).min().getAsLong();
        startIndex = 0;
        endIndex = 0;
        for (int i = 0; i < resultSets.size(); i++) {
          endIndex += resultSetSizes[i];
          if (cachedKeys[i] == key) {
            for (int j = 0; j < resultSetSizes[i]; j++) {
              values[startIndex + j] = cachedValues[startIndex + j];
            }
            gotNext[i] = false;
          } else {
            for (int j = 0; j < resultSetSizes[i]; j++) {
              values[startIndex + j] = null;
            }
            gotNext[i] = true;
          }
          startIndex = endIndex;
        }
        cachedRow = new Row(header, key, mergeShadowValues(values));
        // Agg状态下，所有表join在一起，不需要后过滤
        if (needFilter && !validate(filter, cachedRow)) {
          continue;
        }
      } else {
        cachedRow = null;
      }
      break;
    }
    hasCachedRow = true;
  }

  private boolean cacheNextRow(ResultSet rows, int resultIndex, int startIndex, int endIndex)
      throws SQLException {
    boolean hasNext = rows.next();
    gotNext[resultIndex] = true;
    if (!hasNext) {
      cachedKeys[resultIndex] = Long.MAX_VALUE;
      for (int j = startIndex; j < endIndex; j++) {
        cachedValues[j] = null;
      }
      return false;
    }

    Set<String> tableNameSet = new HashSet<>();
    for (int j = 0; j < resultSetSizes[resultIndex]; j++) {
      String columnName = rawColumnNames.get(startIndex + j);
      RelationSchema schema =
          new RelationSchema(
              rawFields.get(startIndex + j).getName(), isDummy, relationalMeta.getQuote());
      String tableName = schema.getTableName();
      tableNameSet.add(tableName);
      Object value;
      try {
        value = getResultSetObject(rows, resultIndex, columnName, tableName);
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
      DataType type = rawFields.get(startIndex + j).getType();
      cachedValues[startIndex + j] = convertToIginxValue(value, type);
    }
    if (!isAgg) {
      if (isDummy) {
        // Dummy joins concatenate one key per table; retain the first table's key.
        String keyString = rows.getString(fullKeyName);
        keyString = keyString.substring(0, keyString.length() / tableNameSet.size());
        cachedKeys[resultIndex] = toHash(keyString);
      } else {
        cachedKeys[resultIndex] = rows.getLong(fullKeyName);
      }
    }
    return true;
  }

  /**
   * 生成返回给 IGinX 的列：原列和它的影子列合并成一个 BINARY 列，同时填好 {@link #rawToOutput}。
   *
   * <p>只查到影子列、没查到原列的（例如原列在另一张物理表），以影子列代表这个 BINARY 列，排在最后。
   */
  private List<Field> mergeShadowFields(List<Field> fields, List<Boolean> isShadow) {
    rawToOutput = new int[fields.size()];
    List<Field> outputFields = new ArrayList<>();
    Map<String, Integer> textFieldIndex = new HashMap<>();
    for (int i = 0; i < fields.size(); i++) {
      if (!isShadow.get(i)) {
        rawToOutput[i] = outputFields.size();
        textFieldIndex.putIfAbsent(fields.get(i).getFullName(), outputFields.size());
        outputFields.add(fields.get(i));
      }
    }
    for (int i = 0; i < fields.size(); i++) {
      if (isShadow.get(i)) {
        String fullName = fields.get(i).getFullName();
        Integer index = textFieldIndex.get(fullName);
        if (index == null) {
          index = outputFields.size();
          textFieldIndex.put(fullName, index);
          outputFields.add(fields.get(i));
        }
        rawToOutput[i] = index;
      }
    }
    return outputFields;
  }

  /** 把数据库返回的一行按 {@link #rawToOutput} 合并成返回给 IGinX 的一行：原列和影子列中取非空的那个值。 */
  private Object[] mergeShadowValues(Object[] rawValues) {
    if (!hasShadow) {
      return rawValues;
    }
    Object[] values = new Object[header.getFieldSize()];
    for (int i = 0; i < rawValues.length; i++) {
      if (rawValues[i] != null && values[rawToOutput[i]] == null) {
        values[rawToOutput[i]] = rawValues[i];
      }
    }
    return values;
  }

  private Object convertToIginxValue(Object value, DataType type) {
    if (value == null) {
      return null;
    }
    switch (type) {
      case BOOLEAN:
        if (value instanceof Boolean) {
          return value;
        } else {
          return ((Number) value).doubleValue() != 0;
        }
      case INTEGER:
        return ((Number) value).intValue();
      case LONG:
        return ((Number) value).longValue();
      case FLOAT:
        return ((Number) value).floatValue();
      case DOUBLE:
        return ((Number) value).doubleValue();
      case BINARY:
        if (value instanceof byte[]) {
          return value;
        }
        return value.toString().getBytes();
      default:
        throw new IllegalArgumentException("Unsupported data type: " + type);
    }
  }

  private String getLogicalTableName(String physicalTableName) {
    if (physicalTableName == null || physicalTableName.isEmpty()) {
      return physicalTableName;
    }

    // 找到最后一个分隔符的位置
    int lastUnderlineIndex = physicalTableName.lastIndexOf(TABLE_SUFFIX_DELIMITER);
    if (lastUnderlineIndex >= 0 && lastUnderlineIndex < physicalTableName.length() - 1) {
      // 检查下划线后面的部分是否是纯数字
      String suffix = physicalTableName.substring(lastUnderlineIndex + 1);
      if (suffix.matches("\\d+")) {
        // 确认是物理表名格式（table_数字），返回逻辑表名
        return physicalTableName.substring(0, lastUnderlineIndex);
      }
    }

    // 如果不符合物理表名格式，直接返回原名（可能本身就是逻辑表名）
    return physicalTableName;
  }

  /**
   * 从结果集中获取指定column、指定table的值 不用resultSet.getObject(String
   * columnLabel)是因为：在pg的filter下推中，可能会存在column名字相同，但是table不同的情况 这时候用resultSet.getObject(String
   * columnLabel)就只能取到第一个column的值
   */
  private Object getResultSetObject(
      ResultSet rs, int resultIndex, String columnName, String tableName)
      throws SQLException, IOException {
    Object obj;
    if (!relationalMeta.isSupportFullJoin() && isPushDown) {
      obj = rs.getObject(tableName + DOT + columnName);
    } else if (!resultSetHasColumnWithTheSameName.get(resultIndex)) {
      obj = rs.getObject(columnName);
    } else {
      ResultSetMetaData meta = rs.getMetaData();
      obj = null;
      for (int j = 1; j <= meta.getColumnCount(); j++) {
        String tempColumnName = meta.getColumnLabel(j);
        String tempTableName;
        if (!isDummy) {
          tempTableName = getLogicalTableName(meta.getTableName(j));
        } else {
          tempTableName = meta.getTableName(j);
        }
        if (!relationalMeta.isSupportCreateDatabase()) {
          int idx = tempTableName.indexOf(DOT);
          tempTableName = tempTableName.substring(idx + 1);
        }
        if (tempColumnName.equals(columnName)
            && (tempTableName.isEmpty() || tempTableName.equals(tableName))) {
          obj = rs.getObject(j);
          break;
        }
      }
    }

    if (obj instanceof Blob) {
      return BinaryShadowUtils.readBlob((Blob) obj);
    }

    // 如果是 CLOB 类型，统一读取内容
    if (obj instanceof Clob) {
      Clob clob = (Clob) obj;
      StringBuilder sb = new StringBuilder();
      try (Reader reader = clob.getCharacterStream()) {
        char[] buffer = new char[2048];
        int len;
        while ((len = reader.read(buffer)) != -1) {
          sb.append(buffer, 0, len);
        }
      } catch (IOException e) {
        throw new SQLException("Failed to read CLOB content", e);
      }
      return sb.toString();
    }

    return obj;
  }
}
