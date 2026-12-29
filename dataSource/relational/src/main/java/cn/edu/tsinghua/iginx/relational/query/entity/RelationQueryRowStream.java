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
import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MAX_VAL;
import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MIN_VAL;
import static cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils.validate;
import static cn.edu.tsinghua.iginx.relational.tools.Constants.*;
import static cn.edu.tsinghua.iginx.relational.tools.HashUtils.toHash;
import static cn.edu.tsinghua.iginx.relational.tools.TagKVUtils.splitFullName;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.exception.RowFetchException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils;
import cn.edu.tsinghua.iginx.engine.physical.storage.utils.TagKVUtils;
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

  // JDBC label lookup is case-insensitive and returns the first match. Keep the original
  // ordinals even when a tag filter removes some fields from the output.
  private List<Integer> rawColumnIndices;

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

  private List<Connection> connList;

  private AbstractRelationalMeta relationalMeta;

  private Map<String, String> fullName2Name; // 记录带tagkv的fullname到不带tagkv的name的映射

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
        false,
        Collections.nCopies(resultSets.size(), null));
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
      boolean isAgg,
      List<List<String>> columnTables)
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
    this.rawColumnIndices = new ArrayList<>();
    List<Boolean> rawIsShadow = new ArrayList<>();

    needFilter = (!isAgg && resultSets.size() != 1) || isDummy;
    Set<FilterType> filterTypes = FilterUtils.getFilterType(filter);
    needFilter |= filterTypes.contains(FilterType.Expr);

    JDBCMeta jdbcMeta = (JDBCMeta) relationalMeta;
    this.engine = jdbcMeta.getStorageEngineMeta().getExtraParams().get("engine");
    for (int i = 0; i < resultSets.size(); i++) {
      ResultSetMetaData resultSetMetaData = resultSets.get(i).getMetaData();

      boolean qualifiedLabels =
          !isAgg
              && !relationalMeta.isSupportFullJoin()
              && resultSetMetaData.getColumnLabel(1).endsWith(DOT + KEY_NAME);

      int cnt = 0;
      for (int j = 1; j <= resultSetMetaData.getColumnCount(); j++) {
        // All non-aggregate projections explicitly select the physical (or synthetic) key first.
        if (!isAgg && j == 1) {
          key = Field.KEY;
          continue;
        }
        String tableName =
            columnTables.get(i) == null
                ? resultSetMetaData.getTableName(j)
                : columnTables.get(i).get(j - 2); // the key comes first
        String columnName = resultSetMetaData.getColumnLabel(j);
        String columnType = resultSetMetaData.getColumnTypeName(j);
        int precision = resultSetMetaData.getPrecision(j);
        int scale = resultSetMetaData.getScale(j);

        if (qualifiedLabels) {
          RelationSchema relationSchema = new RelationSchema(columnName, relationalMeta.getQuote());
          tableName = relationSchema.getTableName();
          columnName = relationSchema.getColumnName();
        }

        if (!isAgg && !isDummy && fullName2Name != null && !fullName2Name.isEmpty()) {
          int start = columnName.lastIndexOf(DOT) + 1;
          String physical = columnName.substring(start);
          if (fullName2Name.containsKey(physical)) {
            columnName = columnName.substring(0, start) + fullName2Name.get(physical);
            needFilter = true;
          }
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
        rawColumnIndices.add(j);
        rawIsShadow.add(isShadow);
        fields.add(field);
        cnt++;
      }
      resultSetSizes[i] = cnt;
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
          boolean tempHasNext = resultSet.next();
          // Full native scans omit the two unselective SQL bounds. Never feed a reserved
          // key into the merge (Long.MAX_VALUE also marks an exhausted cursor).
          if (!isDummy && !isAgg) {
            while (tempHasNext) {
              long physicalKey = resultSet.getLong(1);
              // An unmatched side of a pushed-down FULL JOIN can have a NULL key.
              // JDBC getLong reports zero for NULL as well as for a real zero.
              if (!resultSet.wasNull() && physicalKey >= KEY_MIN_VAL && physicalKey < KEY_MAX_VAL) {
                cachedKeys[i] = physicalKey;
                break;
              }
              tempHasNext = resultSet.next();
            }
          }
          hasNext |= tempHasNext;
          gotNext[i] = true;

          if (tempHasNext) {
            Set<String> tableNameSet = new HashSet<>();

            for (int j = 0; j < resultSetSizes[i]; j++) {
              if (isDummy) {
                RelationSchema schema =
                    new RelationSchema(
                        rawFields.get(startIndex + j).getName(), true, relationalMeta.getQuote());
                tableNameSet.add(schema.getTableName());
              }

              Object value = null;
              try {
                value = getResultSetObject(resultSet, rawColumnIndices.get(startIndex + j));
              } catch (IOException e) {
                throw new RuntimeException(e);
              }
              DataType type = rawFields.get(startIndex + j).getType();
              cachedValues[startIndex + j] = convertToIginxValue(value, type);
            }
            if (!isAgg && isDummy) {
              // 在Dummy查询的Join操作中，key列的值是由多个Join表的所有列的值拼接而成的，但实际上的Key列仅由一个表的所有列的值拼接而成
              // 所以在这里需要将key列的值截断为一个表的所有列的值，因为能合并在一行里的不同表的数据一定是key相同的
              // 所以查询出来的KEY值一定是（我们需要的KEY值 * 表的数量），因此只需要裁剪取第一个表的key列的值即可
              String keyString = resultSet.getString(1);
              keyString = keyString.substring(0, keyString.length() / tableNameSet.size());
              cachedKeys[i] = toHash(keyString);
            }

          } else {
            cachedKeys[i] = Long.MAX_VALUE;
            for (int j = startIndex; j < endIndex; j++) {
              cachedValues[j] = null;
            }
          }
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

  private Object getResultSetObject(ResultSet rs, int columnIndex)
      throws SQLException, IOException {
    Object obj = rs.getObject(columnIndex);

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
