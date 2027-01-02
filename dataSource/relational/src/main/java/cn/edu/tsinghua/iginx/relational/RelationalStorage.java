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
package cn.edu.tsinghua.iginx.relational;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.DOT;
import static cn.edu.tsinghua.iginx.relational.tools.Constants.*;
import static cn.edu.tsinghua.iginx.relational.tools.TagKVUtils.splitFullName;
import static cn.edu.tsinghua.iginx.relational.tools.TagKVUtils.toFullName;

import cn.edu.tsinghua.iginx.engine.logical.utils.LogicalFilterUtils;
import cn.edu.tsinghua.iginx.engine.logical.utils.OperatorUtils;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.exception.StorageInitializationException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.ExprUtils;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils;
import cn.edu.tsinghua.iginx.engine.physical.storage.IStorage;
import cn.edu.tsinghua.iginx.engine.physical.storage.domain.Column;
import cn.edu.tsinghua.iginx.engine.physical.storage.domain.DataArea;
import cn.edu.tsinghua.iginx.engine.physical.storage.utils.TagKVUtils;
import cn.edu.tsinghua.iginx.engine.physical.task.TaskExecuteResult;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.read.ClearEmptyRowStreamWrapper;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.write.BitmapView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.ColumnDataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RowDataView;
import cn.edu.tsinghua.iginx.engine.shared.expr.*;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionCall;
import cn.edu.tsinghua.iginx.engine.shared.function.system.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.relational.exception.RelationalException;
import cn.edu.tsinghua.iginx.relational.exception.RelationalTaskExecuteFailureException;
import cn.edu.tsinghua.iginx.relational.meta.AbstractRelationalMeta;
import cn.edu.tsinghua.iginx.relational.meta.JDBCMeta;
import cn.edu.tsinghua.iginx.relational.query.entity.RelationQueryRowStream;
import cn.edu.tsinghua.iginx.relational.strategy.DatabaseStrategy;
import cn.edu.tsinghua.iginx.relational.strategy.DatabaseStrategyFactory;
import cn.edu.tsinghua.iginx.relational.tools.BinaryShadowUtils;
import cn.edu.tsinghua.iginx.relational.tools.ColumnField;
import cn.edu.tsinghua.iginx.relational.tools.FilterTransformer;
import cn.edu.tsinghua.iginx.relational.tools.QuoteBaseExpressionDecorator;
import cn.edu.tsinghua.iginx.relational.tools.RelationSchema;
import cn.edu.tsinghua.iginx.relational.tools.SqlStringUtils;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.BinaryValueUtils;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.JdkFutureAdapters;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import io.reactivex.rxjava3.core.Flowable;
import java.io.IOException;
import java.io.InputStream;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RelationalStorage implements IStorage {

  private static final Logger LOGGER = LoggerFactory.getLogger(RelationalStorage.class);

  private final StorageEngineMeta meta;

  private AbstractRelationalMeta relationalMeta;

  private final String engineName;

  private final FilterTransformer filterTransformer;

  private final DatabaseStrategy dbStrategy;

  private final ExecutorService executor =
      Executors.newCachedThreadPool(
          new ThreadFactoryBuilder().setNameFormat("RelationalStorage-%d").build());

  private static final Set<String> SUPPORTED_AGGREGATE_FUNCTIONS =
      new HashSet<>(Arrays.asList(Count.COUNT, Sum.SUM, Avg.AVG, Max.MAX, Min.MIN));

  private final String escape;

  private final char quote;
  private final boolean foldsColumnCase;
  private final String mappingTableName;

  private final int maxSingleRowSizeLimit;

  private final int maxColumnNumLimit;

  private static final int MAX_CREATE_ATTEMPTS = 5;

  /** 每个数据库一把锁，建表和加列时使用 */
  private final Map<String, Object> schemaLocks = new ConcurrentHashMap<>();

  public RelationalStorage(StorageEngineMeta meta)
      throws StorageInitializationException, SQLException {
    this.meta = meta;
    try {
      buildRelationalMeta();
    } catch (RelationalTaskExecuteFailureException e) {
      throw new StorageInitializationException("cannot build relational meta: ", e);
    }
    engineName = meta.getExtraParams().get("engine");
    dbStrategy = DatabaseStrategyFactory.create(relationalMeta, meta);
    if (!testConnection(this.meta)) {
      throw new StorageInitializationException("cannot connect to " + meta.toString());
    }
    filterTransformer = new FilterTransformer(relationalMeta);
    Connection conn = dbStrategy.initConnection();
    DatabaseMetaData metadata = conn.getMetaData();
    escape = metadata.getSearchStringEscape();
    quote = relationalMeta.getQuote();
    foldsColumnCase = dbStrategy.foldsColumnCase(conn);
    mappingTableName = ColumnMappings.tableName(metadata);
    // 限制：maxSingleRowSizeLimit需要减8,maxColumnNumLimit需要减1，留出一列给Key
    maxSingleRowSizeLimit = buildSingleRowSizeLimit() - 8;
    maxColumnNumLimit = buildMaxColumnNumLimit() - 1;
  }

  private void buildRelationalMeta() throws RelationalTaskExecuteFailureException {
    String engineName = meta.getExtraParams().get("engine");
    if (engineName == null) {
      throw new RelationalTaskExecuteFailureException("engine name is not provided");
    }
    // load jdbc meta from properties file
    String propertiesPath = meta.getExtraParams().get("meta_properties_path");
    try {
      Properties properties = getProperties(engineName, propertiesPath);
      relationalMeta = new JDBCMeta(meta, properties);
    } catch (IOException | URISyntaxException e) {
      throw new RelationalTaskExecuteFailureException("failed to load meta properties", e);
    }
  }

  private int buildSingleRowSizeLimit() {
    // 保留一列给key
    int systemLimit = relationalMeta.getMaxSingleRowSizeLimit();
    String configValue = meta.getExtraParams().get("max_single_row_size");
    if (configValue == null) {
      LOGGER.info("max_single_row_size is not provided, using default limit {}", systemLimit);
      return systemLimit;
    }
    try {
      // 解析用户配置
      int configuredLimit = Integer.parseInt(configValue);
      // 最小值校验：至少要能存下一个 Binary 和 LONG 类型的数据
      // 假设 Binary 是最小单位，防止用户配出负数或 0
      int minLimit =
          relationalMeta.getDataTypeTransformer().getDataTypeSize(DataType.BINARY)
              + relationalMeta.getDataTypeTransformer().getDataTypeSize(DataType.LONG);
      if (configuredLimit < minLimit) {
        LOGGER.warn(
            "Configured max_single_row_size ({}) is too small (valid payload < {}). Using default limit {}",
            configValue,
            minLimit,
            systemLimit);
        return systemLimit;
      }
      return configuredLimit;
    } catch (NumberFormatException e) {
      LOGGER.warn(
          "Invalid format for max_single_row_size: '{}'. Using default limit {}",
          configValue,
          systemLimit);
      return systemLimit;
    }
  }

  private int buildMaxColumnNumLimit() {
    int systemLimit = relationalMeta.getMaxColumnNumLimit();
    String configValue = meta.getExtraParams().get("max_column_num");
    if (configValue == null) {
      LOGGER.info("max_column_num is not provided, using default {}", systemLimit);
      return systemLimit;
    }
    try {
      int configuredLimit = Integer.parseInt(configValue);
      if (configuredLimit < 2) {
        LOGGER.warn(
            "Configured max_column_num ({}) is too small. Using default limit {}",
            configValue,
            systemLimit);
        return systemLimit;
      }
      return configuredLimit;
    } catch (NumberFormatException e) {
      LOGGER.warn(
          "Invalid format for max_column_num: '{}'. Using default limit {}",
          configValue,
          systemLimit);
      return systemLimit;
    }
  }

  private static final String DEFAULT_META_FILE = "default-meta.properties";

  private Properties getProperties(String engine, @Nullable String propertiesPath)
      throws URISyntaxException, IOException {
    if (propertiesPath != null) {
      try (InputStream propertiesIS = Files.newInputStream(Paths.get(propertiesPath))) {
        Properties properties = new Properties();
        properties.load(propertiesIS);
        return properties;
      } catch (IOException e) {
        LOGGER.warn("failed to load properties from path: {}", propertiesPath, e);
      }
    }

    // 先加载 default-meta（PostgreSQL 基线），再按 engine 覆盖差异，减少各 engine 配置量
    URL defaultUrl = getClass().getClassLoader().getResource(DEFAULT_META_FILE);
    if (defaultUrl == null) {
      throw new IOException("cannot find default meta: " + DEFAULT_META_FILE);
    }
    Properties properties = new Properties();
    try (InputStream is = defaultUrl.openStream()) {
      properties.load(is);
    }
    String metaFileName = engine.toLowerCase() + META_TEMPLATE_SUFFIX;
    URL engineUrl = getClass().getClassLoader().getResource(metaFileName);
    if (engineUrl != null) {
      LOGGER.info(
          "loading engine '{}' overrides from {} (base: {})",
          engine,
          metaFileName,
          DEFAULT_META_FILE);
      try (InputStream is = engineUrl.openStream()) {
        Properties overrides = new Properties();
        overrides.load(is);
        properties.putAll(overrides);
      }
    } else {
      LOGGER.info("no engine-specific '{}', using {} only", metaFileName, DEFAULT_META_FILE);
    }
    return properties;
  }

  @Override
  public boolean testConnection(StorageEngineMeta meta) {
    try {
      Class.forName(relationalMeta.getDriverClass());
      try (Connection conn = DriverManager.getConnection(dbStrategy.getConnectUrl())) {
        // Connection is automatically closed by try-with-resources
        return true;
      }
    } catch (SQLException | ClassNotFoundException e) {
      LOGGER.error("Cannot connect to {}", meta, e);
      return false;
    }
  }

  /**
   * 通过JDBC获取ENGINE的所有数据库名称
   *
   * @return 数据库名称列表
   */
  private List<String> getDatabaseNames(boolean isDummy) throws SQLException {
    List<String> databaseNames = new ArrayList<>();
    String DefaultDatabaseName = relationalMeta.getDefaultDatabaseName();
    String query =
        (isDummy || relationalMeta.isSupportCreateDatabase())
            ? relationalMeta.getDummyDatabaseQuerySql()
            : relationalMeta.getDatabaseQuerySql();
    try (Connection conn = dbStrategy.getConnection(DefaultDatabaseName);
        Statement statement = conn.createStatement();
        ResultSet rs = statement.executeQuery(query)) {
      while (rs.next()) {
        String databaseName = dbStrategy.getDatabaseNameFromResultSet(rs);
        if (relationalMeta.getSystemDatabaseName().contains(databaseName)
            || relationalMeta.getDefaultDatabaseName().equals(databaseName)) {
          continue;
        }
        databaseNames.add(databaseName);
      }
    }
    return databaseNames;
  }

  private List<String> getTables(String databaseName, String tablePattern, boolean isDummy)
      throws SQLException {
    return getTables(databaseName, tablePattern, isDummy, false);
  }

  private List<String> getTables(
      String databaseName, String tablePattern, boolean isDummy, boolean includeMappingTable)
      throws SQLException {
    String databasePattern = dbStrategy.getDatabasePattern(databaseName, isDummy);
    String schemaPattern = dbStrategy.getSchemaPattern(databaseName, isDummy);
    if (!isDummy) {
      tablePattern = reshapeTableNameBeforeQuery(tablePattern, databaseName);
    }
    if (relationalMeta.jdbcNeedQuote()) {
      tablePattern = quote + tablePattern + quote;
    }
    final String metadataTablePattern = tablePattern;
    return JdbcMetadataReader.read(
        dbStrategy,
        databaseName,
        conn -> {
          DatabaseMetaData databaseMetaData = conn.getMetaData();
          List<String> tableNames = new ArrayList<>();
          try (ResultSet rs =
              databaseMetaData.getTables(
                  databasePattern, schemaPattern, metadataTablePattern, new String[] {"TABLE"})) {
            while (rs.next()) {
              String tableName = rs.getString("TABLE_NAME");
              if (!isDummy) {
                tableName = reshapeTableNameAfterQuery(tableName, databaseName);
                if (!includeMappingTable && mappingTableName.equals(tableName)) {
                  continue;
                }
              }
              tableNames.add(tableName);
            }
          }
          return tableNames;
        });
  }

  private List<ColumnField> getColumns(
      String databaseName, String tableName, String columnNamePattern, boolean isDummy)
      throws SQLException {
    String databasePattern = dbStrategy.getDatabasePattern(databaseName, isDummy);
    String schemaPattern = dbStrategy.getSchemaPattern(databaseName, isDummy);
    if (!isDummy) {
      tableName = reshapeTableNameBeforeQuery(tableName, databaseName);
    }
    final String metadataTableName = tableName;
    return JdbcMetadataReader.read(
        dbStrategy,
        databaseName,
        conn -> {
          List<ColumnField> columnFields = new ArrayList<>();
          DatabaseMetaData databaseMetaData = conn.getMetaData();
          try (ResultSet rs =
              databaseMetaData.getColumns(
                  databasePattern, schemaPattern, metadataTableName, columnNamePattern)) {
            while (rs.next()) {
              String columnName = rs.getString("COLUMN_NAME");
              String columnType = rs.getString("TYPE_NAME");
              String columnTable = rs.getString("TABLE_NAME");
              // Every managed table is created with this column as its primary key, and a user
              // column of the same name is stored under a mapped one.
              boolean rowKey = !isDummy && KEY_NAME.equals(columnName);
              String logicalName = columnName;
              if (!isDummy) {
                columnTable = reshapeTableNameAfterQuery(columnTable, databaseName);
                if (mappingTableName.equals(columnTable)) {
                  continue;
                }
                if (ColumnMappings.isMapped(columnName)) {
                  logicalName = columnMappings(conn, databaseName).decode(columnName);
                }
              }
              int columnSize = rs.getInt("COLUMN_SIZE");
              int decimalDigits = rs.getInt("DECIMAL_DIGITS");
              columnFields.add(
                  new ColumnField(
                      columnTable,
                      columnName,
                      columnType,
                      columnSize,
                      decimalDigits,
                      logicalName,
                      rowKey));
            }
          }
          return columnFields;
        });
  }

  private ColumnMappings columnMappings(Connection conn, String databaseName) {
    String table = reshapeTableNameBeforeQuery(mappingTableName, databaseName);
    return new ColumnMappings(conn, table, getQuotName(table));
  }

  /**
   * 查询表的列信息，结果里同时包含 BINARY 列的影子列。
   *
   * <p>列名模式含通配符时，影子列（列名加 $bin）本来就能被匹配到；不含通配符时只能精确匹配原列名，所以要再按影子列名查一次。
   */
  private List<ColumnField> getColumnsWithShadow(
      String databaseName, String tableName, String columnNamePattern, boolean isDummy)
      throws SQLException {
    List<ColumnField> columnFields =
        getColumns(databaseName, tableName, columnNamePattern, isDummy);
    if (!columnNamePattern.contains("%")) {
      columnFields.addAll(
          getColumns(
              databaseName, tableName, BinaryShadowUtils.toShadow(columnNamePattern), isDummy));
    }
    return columnFields;
  }

  private boolean filterContainsType(List<FilterType> types, Filter filter) {
    boolean res = false;
    if (types.contains(filter.getType())) {
      return true;
    }
    switch (filter.getType()) {
      case And:
        List<Filter> andChildren = ((AndFilter) filter).getChildren();
        for (Filter child : andChildren) {
          res |= filterContainsType(types, child);
        }
        break;
      case Or:
        List<Filter> orChildren = ((OrFilter) filter).getChildren();
        for (Filter child : orChildren) {
          res |= filterContainsType(types, child);
        }
        break;
      case Not:
        Filter notChild = ((NotFilter) filter).getChild();
        res |= filterContainsType(types, notChild);
        break;
      default:
        break;
    }
    return res;
  }

  @Override
  public Flowable<Column> getColumns(Set<String> patterns, TagFilter tagFilter)
      throws RelationalTaskExecuteFailureException {
    List<Column> columns = new ArrayList<>();
    Set<String> columnKeys = new HashSet<>();
    Map<String, String> extraParams = meta.getExtraParams();
    try {
      String colPattern;
      // non-dummy
      for (String databaseName : getDatabaseNames(false)) {
        if ((extraParams.get("has_data") == null || extraParams.get("has_data").equals("false"))
            && !databaseName.startsWith(DATABASE_PREFIX)) {
          continue;
        }
        boolean isDummy =
            extraParams.get("has_data") != null
                && extraParams.get("has_data").equalsIgnoreCase("true")
                && !databaseName.startsWith(DATABASE_PREFIX);
        if (isDummy) {
          continue;
        }

        Map<String, String> tableAndColPattern = new HashMap<>();

        if (patterns != null && patterns.size() != 0) {
          tableAndColPattern = splitAndMergeQueryPatterns(databaseName, patterns);
        } else {
          for (String table : getTables(databaseName, "%", false)) {
            tableAndColPattern.put(table, "%");
          }
        }
        for (String tableName : tableAndColPattern.keySet()) {
          colPattern = tableAndColPattern.get(tableName);
          for (String colName : colPattern.split(", ")) {
            List<ColumnField> columnFieldList = getColumns(databaseName, tableName, colName, false);
            for (ColumnField columnField : columnFieldList) {
              if (!tableName.equals(columnField.getTableName())
                  || columnField.isRowKey()
                  || (!colName.equals("%") && !colName.equals(columnField.getColumnName()))) {
                continue;
              }
              String columnName = columnField.getLogicalName();
              boolean isShadow = BinaryShadowUtils.isShadow(columnName);
              Pair<String, Map<String, String>> nameAndTags =
                  splitFullName(isShadow ? BinaryShadowUtils.toBase(columnName) : columnName);
              columnName = getLogicalTableName(tableName) + DOT + nameAndTags.k;
              if (tagFilter != null && !TagKVUtils.match(nameAndTags.v, tagFilter)) {
                continue;
              }
              addColumn(
                  columns,
                  columnKeys,
                  new Column(
                      columnName,
                      isShadow
                          ? DataType.BINARY
                          : relationalMeta
                              .getDataTypeTransformer()
                              .fromEngineType(
                                  columnField.getColumnType(),
                                  columnField.getColumnSize(),
                                  columnField.getDecimalDigits()),
                      nameAndTags.v,
                      isDummy));
            }
          }
        }
      }

      // dummy
      Set<String> patternSet = new HashSet<>();
      for (String databaseName : getDatabaseNames(true)) {
        if ((extraParams.get("has_data") == null || extraParams.get("has_data").equals("false"))
            && !databaseName.startsWith(DATABASE_PREFIX)) {
          continue;
        }
        boolean isDummy =
            extraParams.get("has_data") != null
                && extraParams.get("has_data").equalsIgnoreCase("true")
                && !databaseName.startsWith(DATABASE_PREFIX);
        if (!isDummy) {
          continue;
        }
        // find pattern that match <databaseName>.* to avoid creating databases after.
        if (patterns == null || patterns.size() == 0) {
          patternSet.add(databaseName + ".*");
          continue;
        }
        for (String p : patterns) {
          // dummy path starts with <bucketName>.
          if (Pattern.matches(
              StringUtils.reformatPath(p.substring(0, p.indexOf("."))), databaseName)) {
            patternSet.add(p);
          }
        }
      }

      Map<String, Map<String, String>> dummyRes = splitAndMergeHistoryQueryPatterns(patternSet);
      Map<String, String> table2cols;
      // seemingly there are 4 nested loops, but it's only the consequence of special data structure
      // and reused methods.
      // the loops would not affect complexity
      for (String databaseName : dummyRes.keySet()) {
        table2cols = dummyRes.get(databaseName);
        for (String tableName : table2cols.keySet()) {
          // 对于不支持database创建的数据库，unit前缀的databaseName将会作为表名前缀混入dummy中，需要进行过滤
          if (!relationalMeta.isSupportCreateDatabase() && tableName.startsWith(DATABASE_PREFIX)) {
            continue;
          }
          colPattern = table2cols.get(tableName);
          for (String colName : colPattern.split(", ")) {
            List<ColumnField> columnFieldList = getColumns(databaseName, tableName, colName, true);
            for (ColumnField columnField : columnFieldList) {
              String columnName = columnField.getColumnName();

              if (!tableName.equals(columnField.getTableName())
                  || (!colName.equals("%") && !colName.equals(columnName))) {
                continue;
              }
              boolean isShadow = BinaryShadowUtils.isShadow(columnName);
              Pair<String, Map<String, String>> nameAndTags =
                  splitFullName(isShadow ? BinaryShadowUtils.toBase(columnName) : columnName);
              columnName = databaseName + DOT + tableName + DOT + nameAndTags.k;
              if (tagFilter != null && !TagKVUtils.match(nameAndTags.v, tagFilter)) {
                continue;
              }
              addColumn(
                  columns,
                  columnKeys,
                  new Column(
                      columnName,
                      isShadow
                          ? DataType.BINARY
                          : relationalMeta
                              .getDataTypeTransformer()
                              .fromEngineType(
                                  columnField.getColumnType(),
                                  columnField.getColumnSize(),
                                  columnField.getDecimalDigits()),
                      nameAndTags.v,
                      true));
            }
          }
        }
      }
    } catch (SQLException e) {
      throw new RelationalTaskExecuteFailureException("failed to get columns ", e);
    }
    return Flowable.fromIterable(columns);
  }

  /** 往列信息结果里加一列，已经加过的同名列不再重复加：原列和它的影子列对外是同一个 BINARY 列，只显示一次。 */
  private static void addColumn(List<Column> columns, Set<String> columnKeys, Column column) {
    Map<String, String> tags = column.getTags() == null ? new TreeMap<>() : column.getTags();
    String key = column.getPath() + new TreeMap<>(tags) + column.isDummy();
    if (columnKeys.add(key)) {
      columns.add(column);
    }
  }

  // A full-domain range on the physical primary key can force an index scan (notably
  // on Dameng). Native row scans discard reserved keys when reading the JDBC cursor.
  // Dummy data and pushed-down aggregates still need their original fragment filters.
  static Filter managedScanFilter(DataArea area, Filter predicate) {
    if (KeyInterval.getDefaultKeyInterval().equals(area.getKeyInterval())) {
      return predicate == null ? new BoolFilter(true) : predicate.copy();
    }
    return area.restrict(predicate);
  }

  @Override
  public TaskExecuteResult executeProject(Project project, DataArea dataArea) {
    return executeProjectWithFilter(project, managedScanFilter(dataArea, null), dataArea);
  }

  @Override
  public TaskExecuteResult executeProjectDummy(Project project, DataArea dataArea) {
    return executeProjectDummyWithFilter(project, dataArea.restrict(null));
  }

  @Override
  public boolean isSupportProjectWithSelect() {
    return true;
  }

  @Override
  public TaskExecuteResult executeProjectWithSelect(
      Project project, Select select, DataArea dataArea) {
    return executeProjectWithFilter(
        project, managedScanFilter(dataArea, select.getFilter()), dataArea);
  }

  /** 获取ProjectWithFilter中将所有table join到一起进行查询的SQL语句 */
  private String getProjectWithFilterSQL(
      String databaseName,
      Filter filter,
      Map<String, String> tableNameToColumnNames,
      boolean isAgg) {
    Map<String, List<String>> logicalTableToPhysicalTableNames = new LinkedHashMap<>();
    Map<String, List<String>> logicalTableToColumnNames = new LinkedHashMap<>();
    List<List<String>> fullColumnNamesList = new ArrayList<>();
    List<List<String>> fullColumnNamesListForExpandFilter = new ArrayList<>();
    for (Map.Entry<String, String> entry : tableNameToColumnNames.entrySet()) {
      String physicalTableName = reshapeTableNameBeforeQuery(entry.getKey(), databaseName);
      String logicalTableName = getLogicalTableName(physicalTableName);
      logicalTableToPhysicalTableNames
          .computeIfAbsent(logicalTableName, k -> new ArrayList<>())
          .add(physicalTableName);
      List<String> fullColumnNames = new ArrayList<>(Arrays.asList(entry.getValue().split(", ")));

      // 将columnNames中的列名加上tableName前缀
      if (isAgg || !relationalMeta.jdbcSupportGetTableNameFromResultSet()) {
        fullColumnNamesList.add(
            fullColumnNames.stream()
                .map(
                    s ->
                        RelationSchema.getQuoteFullName(logicalTableName, s, quote)
                            + " AS "
                            + getQuotName(RelationSchema.getFullName(logicalTableName, s)))
                .collect(Collectors.toList()));
      } else {
        fullColumnNamesList.add(
            fullColumnNames.stream()
                .map(s -> RelationSchema.getQuoteFullName(logicalTableName, s, quote))
                .collect(Collectors.toList()));
      }
      logicalTableToColumnNames
          .computeIfAbsent(logicalTableName, k -> new ArrayList<>())
          .addAll(
              fullColumnNames.stream()
                  .map(s -> RelationSchema.getQuoteFullName(physicalTableName, s, quote))
                  .collect(Collectors.toList()));
      fullColumnNamesListForExpandFilter.add(
          fullColumnNames.stream()
              .map(s -> RelationSchema.getFullName(logicalTableName, s))
              .collect(Collectors.toList()));
    }

    StringBuilder fullColumnNames = new StringBuilder();
    // 模拟 full join 时每一行都以某张表为主，结果中第一张表的key就是该行的key
    String keyColumn =
        relationalMeta.isSupportFullJoin()
            ? getJoinedKey(logicalTableToPhysicalTableNames.keySet())
            : RelationSchema.getQuoteFullName(
                logicalTableToPhysicalTableNames.keySet().iterator().next(), KEY_NAME, quote);
    fullColumnNames.append(keyColumn);
    if (relationalMeta.isSupportFullJoin()) {
      fullColumnNames.append(" AS ").append(getQuotName(KEY_NAME));
    }
    for (List<String> columnNames : fullColumnNamesList) {
      for (String columnName : columnNames) {
        fullColumnNames.append(", ").append(columnName);
      }
    }

    // 将所有表进行full join
    String fullTableName =
        getFullJoinTables(
            logicalTableToPhysicalTableNames,
            logicalTableToColumnNames,
            fullColumnNamesList,
            filter);

    // 将条件中的通配符和省略标签的列名替换成对应的列名
    filter =
        LogicalFilterUtils.mergeTrue(
            expandFilter(filter, fullColumnNamesListForExpandFilter, false));

    String fullColumnNamesStr = fullColumnNames.toString();
    String filterStr = new FilterTransformer(relationalMeta, keyColumn).toString(filter);
    String orderByKey = keyColumn;
    if (!relationalMeta.isSupportFullJoin()) {
      // 如果不支持full join,需要为left join + union模拟的full join表起别名，同时select、where、order by的部分都要调整
      fullColumnNamesStr = fullColumnNamesStr.replaceAll("`\\.`", ".");
      filterStr = filterStr.replaceAll("`\\.`", ".");
      orderByKey = orderByKey.replaceAll("`\\.`", ".");
    }
    return String.format(
        relationalMeta.getQueryTableWithoutKeyStatement(),
        fullColumnNamesStr,
        fullTableName,
        filterStr.isEmpty() ? "" : "WHERE " + filterStr,
        orderByKey);
  }

  private String getProjectDummyWithSQL(
      Filter filter, String databaseName, Map<String, String> tableNameToColumnNames)
      throws SQLException {
    List<String> tableNames = new ArrayList<>();
    List<List<String>> fullColumnNamesList = new ArrayList<>();
    List<List<String>> fullQuoteColumnNamesList = new ArrayList<>();

    // 这里获取所有table的所有列名，用于concat时生成key列。
    Map<String, List<String>> allColumnNameForTable =
        getAllColumnNameForTable(databaseName, tableNameToColumnNames);

    // 将columnNames中的列名加上tableName前缀，带JOIN的查询语句中需要用到
    for (Map.Entry<String, String> entry : tableNameToColumnNames.entrySet()) {
      String tableName = entry.getKey();
      tableNames.add(tableName);
      List<String> columnNames = new ArrayList<>(Arrays.asList(entry.getValue().split(", ")));
      columnNames.replaceAll(s -> RelationSchema.getFullName(tableName, s));
      fullColumnNamesList.add(columnNames);

      List<String> fullColumnNames = new ArrayList<>(Arrays.asList(entry.getValue().split(", ")));
      fullColumnNames.replaceAll(s -> RelationSchema.getQuoteFullName(tableName, s, quote));
      fullQuoteColumnNamesList.add(fullColumnNames);
    }

    String fullTableName = getDummyFullJoinTables(tableNames, allColumnNameForTable);

    Filter copyFilter =
        dummyFilterSetTrueByColumnNames(
            cutFilterDatabaseNameForDummy(filter.copy(), databaseName),
            fullColumnNamesList.stream().flatMap(List::stream).collect(Collectors.toList()));

    // 对通配符做处理，将通配符替换成对应的列名
    if (filterTransformer.toString(copyFilter).contains("*")) {
      // 把fullColumnNamesList中的列名全部用removeFullColumnNameQuote去掉引号
      fullColumnNamesList.replaceAll(
          columnNames -> {
            List<String> newColumnNames = new ArrayList<>();
            for (String columnName : columnNames) {
              newColumnNames.add(removeFullColumnNameQuote(columnName));
            }
            return newColumnNames;
          });
      copyFilter = expandFilter(copyFilter, fullColumnNamesList, true);
      copyFilter = LogicalFilterUtils.mergeTrue(copyFilter);
    }

    String filterStr = filterTransformer.toString(copyFilter);
    String orderByKey =
        buildConcat(
            fullQuoteColumnNamesList.stream()
                .flatMap(List::stream)
                .filter(s -> !isQuotedShadow(s))
                .collect(Collectors.toList()));
    if (!relationalMeta.isSupportFullJoin()) {
      // 如果不支持full join,需要为left join + union模拟的full join表起别名，同时select、where、order by的部分都要调整
      fullQuoteColumnNamesList.forEach(
          columnNames -> columnNames.replaceAll(s -> s.replaceAll(quote + "\\." + quote, ".")));
      filterStr = filterStr.replaceAll("`\\.`", ".");
      filterStr =
          filterStr.replace(getQuotName(KEY_NAME), getQuotName(tableNames.get(0) + DOT + KEY_NAME));
      orderByKey = getQuotName(tableNames.get(0) + DOT + KEY_NAME);
    }

    return String.format(
        relationalMeta.getConcatQueryStatement(),
        buildConcat(
            fullQuoteColumnNamesList.stream()
                .flatMap(List::stream)
                .filter(s -> !isQuotedShadow(s))
                .collect(Collectors.toList())),
        fullQuoteColumnNamesList.stream().flatMap(List::stream).collect(Collectors.joining(", ")),
        fullTableName,
        filterStr.isEmpty() ? "" : "WHERE " + filterStr,
        orderByKey);
  }

  /** A failed read must never publish an empty or partial stream, especially to DELETE NOT IN. */
  static final class QueryBatch implements AutoCloseable {
    private final DatabaseStrategy dbStrategy;
    private final AbstractRelationalMeta relationalMeta;
    private final List<Connection> connections = new ArrayList<>();
    private final List<String> databases = new ArrayList<>();
    private final List<ResultSet> results = new ArrayList<>();
    private final List<List<String>> columnTables = new ArrayList<>();
    private boolean handedOff;

    QueryBatch(DatabaseStrategy dbStrategy, AbstractRelationalMeta relationalMeta) {
      this.dbStrategy = dbStrategy;
      this.relationalMeta = relationalMeta;
    }

    Connection connect(String database) throws SQLException {
      Connection connection = dbStrategy.getConnection(database);
      if (connection == null) {
        throw new SQLTransientConnectionException(
            "Cannot connect to database " + database, "08001");
      }
      connections.add(connection);
      return connection;
    }

    void execute(Connection connection, String database, String sql) throws SQLException {
      execute(connection, database, sql, null);
    }

    /** @param tables 除key外每个结果列所在的物理表；为 null 时由驱动返回。达梦的驱动不返回子查询中的列所在的表 */
    void execute(Connection connection, String database, String sql, List<String> tables)
        throws SQLException {
      LOGGER.info("[Query] execute query: {}", sql);
      ResultSet result = connection.createStatement().executeQuery(sql);
      if (result == null) {
        throw new SQLException("Missing query result from database " + database);
      }
      databases.add(database);
      results.add(result);
      columnTables.add(tables);
    }

    TaskExecuteResult finish(
        boolean dummy,
        Filter filter,
        TagFilter tags,
        Map<String, DataType> sumTypes,
        Map<String, String> names,
        boolean aggregate)
        throws SQLException {
      RowStream stream =
          new RelationQueryRowStream(
              databases,
              results,
              dummy,
              filter,
              tags,
              connections,
              relationalMeta,
              sumTypes,
              names,
              aggregate,
              columnTables);
      TaskExecuteResult result = new TaskExecuteResult(new ClearEmptyRowStreamWrapper(stream));
      handedOff = true;
      return result;
    }

    @Override
    public void close() {
      if (!handedOff) {
        // Closing each connection also releases its statements and any earlier successful cursors.
        for (Connection connection : connections) {
          try {
            connection.close();
          } catch (SQLException e) {
            LOGGER.warn("Failed to close connection after query failure", e);
          }
        }
      }
    }
  }

  private TaskExecuteResult executeProjectWithFilter(
      Project project, Filter filter, DataArea dataArea) {
    try (QueryBatch batch = new QueryBatch(dbStrategy, relationalMeta)) {
      String databaseName = dataArea.getStorageUnit();
      Connection conn = batch.connect(databaseName);

      Set<String> patterns = project.getPatterns().stream().collect(Collectors.toSet());
      Map<String, String> mappedColumns = new HashMap<>();
      Map<String, String> physicalTableToColumnNames =
          splitAndMergeQueryPatterns(databaseName, patterns, mappedColumns);
      Map<String, String> logicalTableToColumnNames =
          physicalTableToColumnNames.entrySet().stream()
              .collect(
                  Collectors.toMap(
                      entry -> getLogicalTableName(entry.getKey()),
                      Map.Entry::getValue,
                      (v1, v2) -> v1 + ", " + v2));

      if (!relationalMeta.isSupportCreateDatabase()) {
        filter = reshapeFilterBeforeQuery(filter, databaseName);
      }
      Set<String> shadowedPaths =
          getShadowedPaths(
              physicalTableToColumnNames,
              relationalMeta.isSupportCreateDatabase() ? null : databaseName,
              false);
      Filter pushDownFilter =
          shadowedPaths.isEmpty()
              ? filter
              : BinaryShadowUtils.pushDownFilter(filter.copy(), shadowedPaths);
      if (!mappedColumns.isEmpty()) {
        // Expand wildcards and compare values only after restoring logical names and merging
        // binary shadows. SQL must not bind a logical name to a different case or to the PK.
        pushDownFilter =
            LogicalFilterUtils.superSetPushDownIfMatch(
                filter,
                f ->
                    f instanceof ValueFilter
                        || f instanceof InFilter
                        || f instanceof PathFilter
                        || f.getType() == FilterType.Expr);
      }

      // 按列顺序加上表名
      Filter expandFilter =
          expandFilter(pushDownFilter.copy(), logicalTableToColumnNames, databaseName, false);

      String statement;
      // 如果table>1的情况下存在Value、Path或In Filter，说明filter的匹配需要跨table，此时需要将所有table join到一起进行查询
      if (!mappedColumns.isEmpty()
          || (FilterUtils.getAllPathsFromFilter(filter).stream().noneMatch(s -> s.contains("*"))
              && !(physicalTableToColumnNames.size() > 1
                  && filterContainsType(
                      Arrays.asList(FilterType.Value, FilterType.Path, FilterType.In), filter)))) {
        for (Map.Entry<String, String> entry : physicalTableToColumnNames.entrySet()) {
          String physicalTableName = entry.getKey();
          String logicalTableName = getLogicalTableName(physicalTableName);
          physicalTableName = reshapeTableNameBeforeQuery(physicalTableName, databaseName);
          logicalTableName = reshapeTableNameBeforeQuery(logicalTableName, databaseName);
          String quotColumnNames = getQuotColumnNames(entry.getValue());
          if (!relationalMeta.jdbcSupportGetTableNameFromResultSet()) {
            quotColumnNames = getQuotTableAndColumnNames(logicalTableName, entry.getValue());
          }

          String filterStr = filterTransformer.toString(expandFilter);
          statement =
              String.format(
                  relationalMeta.getQueryTableStatement(),
                  getQuotName(KEY_NAME),
                  quotColumnNames,
                  getQuotName(physicalTableName) + " " + getQuotName(logicalTableName),
                  filterStr.isEmpty() ? "" : "WHERE " + filterStr,
                  getQuotName(KEY_NAME));

          batch.execute(conn, databaseName, statement);
        }
      }
      // table中带有了通配符，将所有table都join到一起进行查询，以便输入filter.
      else if (!physicalTableToColumnNames.isEmpty()) {
        statement =
            getProjectWithFilterSQL(
                databaseName, pushDownFilter.copy(), physicalTableToColumnNames, false);

        batch.execute(
            conn,
            databaseName,
            statement,
            getColumnTables(
                physicalTableToColumnNames,
                table -> reshapeTableNameBeforeQuery(table, databaseName)));
      }

      if (!relationalMeta.isSupportCreateDatabase()) {
        filter = reshapeFilterAfterQuery(filter, databaseName);
      }

      return batch.finish(false, filter, project.getTagFilter(), null, mappedColumns, false);
    } catch (SQLException e) {
      LOGGER.error("unexpected error: ", e);
      return new TaskExecuteResult(
          new RelationalTaskExecuteFailureException(
              String.format("execute project task in %s failure", engineName), e));
    }
  }

  /**
   * 找出本次查询涉及的列里，哪些有影子列，返回它们在 IGinX 中的路径（不含 tag），格式和过滤条件里的路径一致。
   *
   * <p>用于决定过滤条件要不要改写（见 {@code BinaryShadowUtils.pushDownFilter}）。
   *
   * @param tableNameToColumnNames 表名到本次查询的列名（多个列名用 ", " 分隔）
   * @param pathPrefix 路径前缀：dummy 为库名，不支持建库的方言为存储单元名，其余为 null
   */
  private Set<String> getShadowedPaths(
      Map<String, String> tableNameToColumnNames, @Nullable String pathPrefix, boolean isDummy) {
    Set<String> shadowedPaths = new HashSet<>();
    for (Map.Entry<String, String> entry : tableNameToColumnNames.entrySet()) {
      for (String columnName : entry.getValue().split(", ")) {
        if (!BinaryShadowUtils.isShadow(columnName)) {
          continue;
        }
        String name = splitFullName(BinaryShadowUtils.toBase(columnName)).k;
        String tableName = isDummy ? entry.getKey() : getLogicalTableName(entry.getKey());
        shadowedPaths.add((pathPrefix == null ? "" : pathPrefix + DOT) + tableName + DOT + name);
      }
    }
    return shadowedPaths;
  }

  /** 判断带引号的列名是不是影子列。 */
  private boolean isQuotedShadow(String quotedFullName) {
    return quotedFullName.endsWith(BINARY_SHADOW_SUFFIX + quote);
  }

  private String reshapeTableNameBeforeQuery(String tableName, String databaseName) {
    if (!relationalMeta.isSupportCreateDatabase()) {
      tableName = databaseName + "." + tableName;
    }
    return tableName;
  }

  private String reshapeTableNameAfterQuery(String tableName, String databaseName) {
    if (!relationalMeta.isSupportCreateDatabase()) {
      tableName = tableName.substring(databaseName.length() + 1);
    }
    return tableName;
  }

  /** 多张表连接后每个结果列所在的表；模拟 full join 时列名中已带表名，返回 null */
  private List<String> getColumnTables(
      Map<String, String> tableToColumnNames, Function<String, String> tableName) {
    if (!relationalMeta.isSupportFullJoin()) {
      return null;
    }
    List<String> tables = new ArrayList<>();
    tableToColumnNames.forEach(
        (table, columnNames) ->
            tables.addAll(
                Collections.nCopies(columnNames.split(", ").length, tableName.apply(table))));
    return tables;
  }

  /** 多张表 full join 后一行的key：没有匹配上的表key为 null，取第一个非 null 的 */
  private String getJoinedKey(Collection<String> tableNames) {
    String keys =
        tableNames.stream()
            .map(table -> RelationSchema.getQuoteFullName(table, KEY_NAME, quote))
            .collect(Collectors.joining(", "));
    return tableNames.size() == 1 ? keys : "COALESCE(" + keys + ")";
  }

  /** COALESCE 用不上主键索引，所以把条件中只涉及key的部分先用在每张表上；完整的条件在 join 之后仍会判断 */
  private void filterKeyBeforeJoin(List<String> tableNames, List<String> tables, Filter filter) {
    Filter keyFilter =
        LogicalFilterUtils.superSetPushDownIfMatch(
            filter,
            f ->
                f.getType() != FilterType.Key
                    && f.getType() != FilterType.Bool
                    && f.getType() != FilterType.And
                    && f.getType() != FilterType.Or
                    && f.getType() != FilterType.Not);
    if (!filterContainsType(Collections.singletonList(FilterType.Key), keyFilter)) {
      return;
    }
    for (int i = 0; i < tables.size(); i++) {
      String keyColumn = RelationSchema.getQuoteFullName(tableNames.get(i), KEY_NAME, quote);
      tables.set(
          i,
          String.format(
              "(SELECT * FROM %s WHERE %s) %s",
              tables.get(i),
              new FilterTransformer(relationalMeta, keyColumn).toString(keyFilter),
              getQuotName(tableNames.get(i))));
    }
  }

  private String getFullJoinTables(
      Map<String, List<String>> logicalTableToPhysicalTableNames,
      Map<String, List<String>> logicalTableToColumnNames,
      List<List<String>> fullColumnList,
      Filter filter) {
    StringBuilder fullTableName = new StringBuilder();
    List<String> logicalSubQueries = new ArrayList<>();
    if (relationalMeta.isSupportFullJoin()) {
      // 分组进行join：相同logicalTable下的PhysicalTable在JOIN后统一重命名
      // 组内JOIN，对key需要使用COALESCE，因为同一logicalTable下的PhysicalTable有的key可能为null
      for (Map.Entry<String, List<String>> entry : logicalTableToPhysicalTableNames.entrySet()) {
        StringBuilder groupSql = new StringBuilder();
        String logicalTableName = entry.getKey();
        List<String> physicalTableNames = entry.getValue();
        groupSql.append(getQuotName(physicalTableNames.get(0)));
        if (physicalTableNames.size() == 1) {
          // 只有一张物理表，直接作为子查询
          groupSql.append(" ").append(getQuotName(logicalTableName));
          logicalSubQueries.add(groupSql.toString());
          continue;
        }
        for (int i = 1; i < physicalTableNames.size(); i++) {
          groupSql.insert(0, "(");
          groupSql
              .append(" FULL OUTER JOIN ")
              .append(getQuotName(physicalTableNames.get(i)))
              .append(" ON ");
          groupSql
              .append(RelationSchema.getQuoteFullName(physicalTableNames.get(i), KEY_NAME, quote))
              .append(" = ")
              .append(getJoinedKey(physicalTableNames.subList(0, i)))
              .append(")");
        }
        // 给组内生成统一 key
        String coalesceKey = getJoinedKey(physicalTableNames) + " AS " + getQuotName(KEY_NAME);

        // 包成子查询，并加逻辑表别名
        // 排除key
        String colStr = String.join(", ", logicalTableToColumnNames.get(logicalTableName));
        groupSql =
            new StringBuilder("(SELECT ")
                .append(coalesceKey)
                .append(" , ")
                .append(colStr)
                .append(" FROM ")
                .append(groupSql)
                .append(") ")
                .append(getQuotName(logicalTableName));

        logicalSubQueries.add(groupSql.toString());
      }

      // 组间JOIN
      List<String> logicalNames = new ArrayList<>(logicalTableToPhysicalTableNames.keySet());
      if (logicalNames.size() > 1) {
        filterKeyBeforeJoin(logicalNames, logicalSubQueries, filter);
      }

      fullTableName.append(logicalSubQueries.get(0)); // 第一个逻辑表
      for (int i = 1; i < logicalSubQueries.size(); i++) {
        String currentLogical = logicalNames.get(i);

        fullTableName.insert(0, "(");
        fullTableName.append(" FULL OUTER JOIN ").append(logicalSubQueries.get(i)).append(" ON ");

        // 让当前组和之前所有组的 KEY 对齐
        fullTableName
            .append(RelationSchema.getQuoteFullName(currentLogical, KEY_NAME, quote))
            .append(" = ")
            .append(getJoinedKey(logicalNames.subList(0, i)))
            .append(")");
      }
    } else {
      // 不支持全连接，就要用Left Join+Union来模拟全连接
      StringBuilder allColumns = new StringBuilder();
      for (List<String> columnList : fullColumnList) {
        for (String column : columnList) {
          if (!column.contains(" AS ")) {
            column = String.format("%s AS %s", column, column.replaceAll("`\\.`", "."));
          }
          allColumns.append(column).append(", ");
        }
      }
      allColumns.delete(allColumns.length() - 2, allColumns.length());
      for (Map.Entry<String, List<String>> entry : logicalTableToPhysicalTableNames.entrySet()) {
        StringBuilder groupSql = new StringBuilder();
        String logicalTableName = entry.getKey();
        List<String> physicalTableNames = entry.getValue();
        List<String> columnNames = logicalTableToColumnNames.get(logicalTableName);
        // 按照","分隔开columnNames
        StringBuilder columnSql =
            columnNames.stream()
                .collect(
                    StringBuilder::new,
                    (sb, s) -> sb.append(s).append(", "),
                    StringBuilder::append);

        if (physicalTableNames.size() == 1) {
          // 只有一张物理表，直接作为子查询
          groupSql.append(
              String.format(
                  "(SELECT %s, %s FROM %s)",
                  RelationSchema.getQuoteFullName(physicalTableNames.get(0), KEY_NAME, quote),
                  columnSql.substring(0, columnSql.length() - 2),
                  getQuotName(physicalTableNames.get(0))));
          groupSql.append(" ").append(getQuotName(logicalTableName));
          logicalSubQueries.add(groupSql.toString());
          continue;
        }
        groupSql.append("(");
        for (int i = 0; i < physicalTableNames.size(); i++) {
          StringBuilder joinSql = new StringBuilder();
          joinSql.append(physicalTableNames.get(i));
          for (int j = 0; j < physicalTableNames.size(); j++) {
            if (i != j) {
              joinSql.append(
                  String.format(
                      " LEFT JOIN %s ON %s = %s",
                      getQuotName(physicalTableNames.get(j)),
                      RelationSchema.getQuoteFullName(physicalTableNames.get(i), KEY_NAME, quote),
                      RelationSchema.getQuoteFullName(physicalTableNames.get(j), KEY_NAME, quote)));
            }
          }
          groupSql.append(
              String.format(
                  "SELECT %s, %s FROM %s",
                  RelationSchema.getQuoteFullName(physicalTableNames.get(i), KEY_NAME, quote),
                  columnSql.substring(0, columnSql.length() - 2),
                  joinSql.toString()));
          if (i != physicalTableNames.size() - 1) {
            groupSql.append(" UNION ");
          }
        }
        groupSql.append(") ").append(getQuotName(logicalTableName));
        logicalSubQueries.add(groupSql.toString());
      }

      // -------- 组间 JOIN (不同逻辑表之间) --------
      List<String> logicalNames = new ArrayList<>(logicalTableToPhysicalTableNames.keySet());
      fullTableName.append("(");
      if (logicalNames.size() == 1) {
        // 只有一张逻辑表，直接作为子查询
        fullTableName.append(
            String.format(
                "SELECT %s.%s AS %s, %s FROM %s",
                getQuotName(logicalNames.get(0)),
                getQuotName(KEY_NAME),
                getQuotName(RelationSchema.getFullName(logicalNames.get(0), KEY_NAME)),
                allColumns,
                logicalSubQueries.get(0)));
        fullTableName.append(")").append(" AS derived ");
        return fullTableName.toString();
      }

      for (int i = 0; i < logicalSubQueries.size(); i++) {
        StringBuilder joinSql = new StringBuilder();
        String currentLogical = logicalNames.get(i);
        joinSql.append(logicalSubQueries.get(i));
        for (int j = 0; j < logicalSubQueries.size(); j++) {
          if (i != j) {
            joinSql.append(" LEFT JOIN ").append(logicalSubQueries.get(j)).append(" ON ");
            String prevLogical = logicalNames.get(j);
            joinSql
                .append(RelationSchema.getQuoteFullName(currentLogical, KEY_NAME, quote))
                .append(" = ")
                .append(RelationSchema.getQuoteFullName(prevLogical, KEY_NAME, quote));
          }
        }
        fullTableName.append(
            String.format(
                "SELECT %s.%s AS %s, %s FROM %s",
                getQuotName(currentLogical),
                getQuotName(KEY_NAME),
                getQuotName(RelationSchema.getFullName(currentLogical, KEY_NAME)),
                allColumns,
                joinSql.toString()));
        if (i != logicalSubQueries.size() - 1) {
          fullTableName.append(" UNION ");
        }
      }
      fullTableName.append(")").append(" AS derived ");
    }

    return fullTableName.toString();
  }

  /**
   * 通过columnNames构建concat语句，由于concat的参数个数有限，所以需要分批次嵌套concat
   * 由于pg、mysql一张表最大都不能超过2000列，因此嵌套2层，可达到最大10000列，已满足需求。
   *
   * @param columnNames 列名列表
   * @return concat语句
   */
  private String buildConcat(List<String> columnNames) {
    int n = columnNames.size();
    assert n > 0;
    List<List<String>> concatList = new ArrayList<>();
    for (int i = 0; i < n / 100 + 1; i++) {
      List<String> subList = columnNames.subList(i * 100, Math.min((i + 1) * 100, n));
      if (subList.size() == 0) {
        continue;
      }
      concatList.add(subList);
    }

    if (concatList.size() == 1) {
      return dbStrategy.formatConcatStatement(concatList.get(0));
    }

    StringBuilder concat = new StringBuilder();
    concat.append(" CONCAT(");
    for (int i = 0; i < concatList.size(); i++) {
      concat.append(dbStrategy.formatConcatStatement(concatList.get(i)));
      if (i != concatList.size() - 1) {
        concat.append(", ");
      }
    }
    concat.append(") ");
    return concat.toString();
  }

  private String getDummyFullJoinTables(
      List<String> tableNames, Map<String, List<String>> allColumnNameForTable) {
    StringBuilder fullTableName = new StringBuilder();
    if (relationalMeta.isSupportFullJoin()) {
      // table之间用FULL OUTER JOIN ON concat(table1所有列) = concat(table2所有列)
      // 连接，超过2个table的情况下，需要多次嵌套join
      fullTableName.append(getQuotName(tableNames.get(0)));
      for (int i = 1; i < tableNames.size(); i++) {
        fullTableName.insert(0, "(");
        fullTableName
            .append(" FULL OUTER JOIN ")
            .append(getQuotName(tableNames.get(i)))
            .append(" ON ");
        for (int j = 0; j < i; j++) {
          fullTableName.append(
              String.format(
                  "%s = %s",
                  buildConcat(allColumnNameForTable.get(tableNames.get(i))),
                  buildConcat(allColumnNameForTable.get(tableNames.get(j)))));
          if (j != i - 1) {
            fullTableName.append(" AND ");
          }
        }
        fullTableName.append(")");
      }
    } else {
      // 不支持全连接，就要用Left Join+Union来模拟全连接
      String allColumns =
          tableNames.stream()
              .map(allColumnNameForTable::get)
              .flatMap(List::stream)
              .map(s -> s + " AS " + s.replaceAll(quote + "\\." + quote, "."))
              .collect(Collectors.joining(", "));

      fullTableName.append("(");
      for (int i = 0; i < tableNames.size(); i++) {
        String keyStr =
            String.format(
                "%s AS %s", getQuotName(KEY_NAME), getQuotName(tableNames.get(i) + DOT + KEY_NAME));
        fullTableName.append(
            String.format(
                "SELECT %s FROM %s", keyStr + ", " + allColumns, getQuotName(tableNames.get(i))));
        for (int j = 0; j < tableNames.size(); j++) {
          if (i != j) {
            fullTableName.append(
                String.format(
                    " LEFT JOIN %s ON %s = %s",
                    getQuotName(tableNames.get(j)),
                    buildConcat(allColumnNameForTable.get(tableNames.get(i))),
                    buildConcat(allColumnNameForTable.get(tableNames.get(j)))));
          }
        }
        if (i != tableNames.size() - 1) {
          fullTableName.append(" UNION ");
        }
      }
      fullTableName.append(")");
      fullTableName.append(" AS derived ");
    }

    return fullTableName.toString();
  }

  private Filter expandFilter(
      Filter filter,
      Map<String, String> tableNameToColumnNames,
      String databaseName,
      boolean isDummy) {
    List<List<String>> fullColumnNamesList = new ArrayList<>();
    for (Map.Entry<String, String> entry : tableNameToColumnNames.entrySet()) {
      List<String> fullColumnNames = new ArrayList<>(Arrays.asList(entry.getValue().split(", ")));
      if (!relationalMeta.isSupportCreateDatabase() && !isDummy) {
        fullColumnNames.replaceAll(
            s -> RelationSchema.getQuoteFullName(databaseName + DOT + entry.getKey(), s, quote));
      } else {
        // 将columnNames中的列名加上tableName前缀
        fullColumnNames.replaceAll(s -> RelationSchema.getQuoteFullName(entry.getKey(), s, quote));
      }
      fullColumnNamesList.add(fullColumnNames);
    }
    // 把fullColumnNamesList中的列名全部用removeFullColumnNameQuote去掉引号
    fullColumnNamesList.replaceAll(
        columnNames -> {
          List<String> newColumnNames = new ArrayList<>();
          for (String columnName : columnNames) {
            newColumnNames.add(removeFullColumnNameQuote(columnName));
          }
          return newColumnNames;
        });
    filter = expandFilter(filter, fullColumnNamesList, isDummy);
    filter = LogicalFilterUtils.mergeTrue(filter);
    return filter;
  }

  private Filter reshapeFilterBeforeQuery(Filter filter, String databaseName) {
    switch (filter.getType()) {
      case And:
        List<Filter> andChildren = ((AndFilter) filter).getChildren();
        for (Filter child : andChildren) {
          Filter newFilter = reshapeFilterBeforeQuery(child, databaseName);
          andChildren.set(andChildren.indexOf(child), newFilter);
        }
        return new AndFilter(andChildren);
      case Or:
        List<Filter> orChildren = ((OrFilter) filter).getChildren();
        for (Filter child : orChildren) {
          Filter newFilter = reshapeFilterBeforeQuery(child, databaseName);
          orChildren.set(orChildren.indexOf(child), newFilter);
        }
        return new OrFilter(orChildren);
      case Not:
        Filter notChild = ((NotFilter) filter).getChild();
        Filter newFilter = reshapeFilterBeforeQuery(notChild, databaseName);
        return new NotFilter(newFilter);
      case Value:
        ValueFilter valueFilter = ((ValueFilter) filter);
        String path = valueFilter.getPath();
        valueFilter.setPath(databaseName + DOT + path);
        return valueFilter;
      case In:
        InFilter inFilter = (InFilter) filter;
        String inPath = inFilter.getPath();
        inFilter.setPath(databaseName + DOT + inPath);
        return inFilter;
      case Path:
        PathFilter pathFilter = (PathFilter) filter;
        String pathA = pathFilter.getPathA();
        String pathB = pathFilter.getPathB();
        pathFilter.setPathA(databaseName + DOT + pathA);
        pathFilter.setPathB(databaseName + DOT + pathB);
        return pathFilter;
      default:
        break;
    }
    return filter;
  }

  private Filter reshapeFilterAfterQuery(Filter filter, String databaseName) {
    switch (filter.getType()) {
      case And:
        List<Filter> andChildren = ((AndFilter) filter).getChildren();
        for (Filter child : andChildren) {
          Filter newFilter = reshapeFilterAfterQuery(child, databaseName);
          andChildren.set(andChildren.indexOf(child), newFilter);
        }
        return new AndFilter(andChildren);
      case Or:
        List<Filter> orChildren = ((OrFilter) filter).getChildren();
        for (Filter child : orChildren) {
          Filter newFilter = reshapeFilterAfterQuery(child, databaseName);
          orChildren.set(orChildren.indexOf(child), newFilter);
        }
        return new OrFilter(orChildren);
      case Not:
        Filter notChild = ((NotFilter) filter).getChild();
        Filter newFilter = reshapeFilterAfterQuery(notChild, databaseName);
        return new NotFilter(newFilter);
      case Value:
        ValueFilter valueFilter = ((ValueFilter) filter);
        String path = valueFilter.getPath();
        valueFilter.setPath(path.substring(path.indexOf(DOT) + 1));
        return valueFilter;
      case In:
        InFilter inFilter = (InFilter) filter;
        String inPath = inFilter.getPath();
        inFilter.setPath(inPath.substring(inPath.indexOf(DOT) + 1));
        return inFilter;
      case Path:
        PathFilter pathFilter = (PathFilter) filter;
        String pathA = pathFilter.getPathA();
        String pathB = pathFilter.getPathB();
        pathFilter.setPathA(pathA.substring(pathA.indexOf(DOT) + 1));
        pathFilter.setPathB(pathB.substring(pathB.indexOf(DOT) + 1));
        return pathFilter;
      default:
        break;
    }
    return filter;
  }

  /**
   * 把条件中的列名换成表中实际的列名，通配符和省略标签的列名可能对应多列。
   *
   * @param missing 列不存在时条件的取值。IGinX 管理的表中，不存在的列值为 null，条件不成立；历史数据的结果之后还会再过滤，因此先保留
   */
  static Filter expandFilter(Filter filter, List<List<String>> columnNamesList, boolean missing) {
    switch (filter.getType()) {
      case And:
        List<Filter> andChildren = ((AndFilter) filter).getChildren();
        andChildren.replaceAll(child -> expandFilter(child, columnNamesList, missing));
        return new AndFilter(andChildren);
      case Or:
        List<Filter> orChildren = ((OrFilter) filter).getChildren();
        orChildren.replaceAll(child -> expandFilter(child, columnNamesList, missing));
        return new OrFilter(orChildren);
      case Not:
        return new NotFilter(
            expandFilter(((NotFilter) filter).getChild(), columnNamesList, missing));
      case Value:
        ValueFilter valueFilter = (ValueFilter) filter;
        return combine(
            getMatchedPath(valueFilter.getPath(), columnNamesList).stream()
                .map(path -> new ValueFilter(path, valueFilter.getOp(), valueFilter.getValue()))
                .collect(Collectors.toList()),
            Op.isOrOp(valueFilter.getOp()),
            missing || valueFilter.getPath().contains("*"));
      case In:
        InFilter inFilter = (InFilter) filter;
        return combine(
            getMatchedPath(inFilter.getPath(), columnNamesList).stream()
                .map(path -> new InFilter(path, inFilter.getInOp(), inFilter.getValues()))
                .collect(Collectors.toList()),
            inFilter.getInOp().isOrOp(),
            missing || inFilter.getPath().contains("*"));
      case Path:
        PathFilter pathFilter = (PathFilter) filter;
        List<String> pathsB = getMatchedPath(pathFilter.getPathB(), columnNamesList);
        return combine(
            getMatchedPath(pathFilter.getPathA(), columnNamesList).stream()
                .flatMap(
                    pathA ->
                        pathsB.stream()
                            .map(pathB -> new PathFilter(pathA, pathFilter.getOp(), pathB)))
                .collect(Collectors.toList()),
            Op.isOrOp(pathFilter.getOp()),
            missing || (pathFilter.getPathA() + pathFilter.getPathB()).contains("*"));
      default:
        return filter;
    }
  }

  private static Filter combine(List<Filter> filters, boolean or, boolean missing) {
    if (filters.isEmpty()) {
      return new BoolFilter(missing);
    }
    if (filters.size() == 1) {
      return filters.get(0);
    }
    return or ? new OrFilter(filters) : new AndFilter(filters);
  }

  private static List<String> getMatchedPath(String path, List<List<String>> columnNamesList) {
    List<String> matchedPath = new ArrayList<>();
    path = StringUtils.reformatPath(path);
    Pattern pattern = Pattern.compile("^" + path + "$");
    for (List<String> columnNames : columnNamesList) {
      for (String columnName : columnNames) {
        if (BinaryShadowUtils.isShadow(columnName)) {
          continue;
        }
        Matcher matcher = pattern.matcher(splitFullName(columnName).k);
        if (matcher.find()) {
          matchedPath.add(columnName);
        }
      }
    }
    return matchedPath;
  }

  private String removeFullColumnNameQuote(String fullColumnName) {
    return fullColumnName
        .substring(1, fullColumnName.length() - 1)
        .replace(quote + "." + quote, ".");
  }

  private Filter cutFilterDatabaseNameForDummy(Filter filter, String databaseName) {
    switch (filter.getType()) {
      case And:
        List<Filter> andChildren = ((AndFilter) filter).getChildren();
        andChildren.replaceAll(child -> cutFilterDatabaseNameForDummy(child, databaseName));
        return new AndFilter(andChildren);
      case Or:
        List<Filter> orChildren = ((OrFilter) filter).getChildren();
        orChildren.replaceAll(child -> cutFilterDatabaseNameForDummy(child, databaseName));
        return new OrFilter(orChildren);
      case Not:
        return new NotFilter(
            cutFilterDatabaseNameForDummy(((NotFilter) filter).getChild(), databaseName));
      case Value:
        String path = ((ValueFilter) filter).getPath();
        if (path.startsWith(databaseName + DOT)) {
          return new ValueFilter(
              path.substring(databaseName.length() + 1),
              ((ValueFilter) filter).getOp(),
              ((ValueFilter) filter).getValue());
        }
        break;
      case In:
        InFilter inFilter = (InFilter) filter;
        String inPath = inFilter.getPath();
        if (inPath.startsWith(databaseName + DOT)) {
          return new InFilter(
              inPath.substring(databaseName.length() + 1),
              inFilter.getInOp(),
              inFilter.getValues());
        }
        break;
      case Path:
        boolean isChanged = false;
        String pathA = ((PathFilter) filter).getPathA();
        String pathB = ((PathFilter) filter).getPathB();
        if (pathA.startsWith(databaseName + DOT)) {
          pathA = pathA.substring(databaseName.length() + 1);
          isChanged = true;
        }
        if (pathB.startsWith(databaseName + DOT)) {
          pathB = pathB.substring(databaseName.length() + 1);
          isChanged = true;
        }
        if (isChanged) {
          return new PathFilter(pathA, ((PathFilter) filter).getOp(), pathB);
        }
        break;
      default:
        break;
    }
    return filter;
  }

  private Map<String, List<String>> getAllColumnNameForTable(
      String databaseName, Map<String, String> tableNameToColumnNames) throws SQLException {
    Map<String, List<String>> allColumnNameForTable = new HashMap<>();
    for (Map.Entry<String, String> entry : tableNameToColumnNames.entrySet()) {
      String tableName = entry.getKey();

      List<ColumnField> columnFieldList = getColumns(databaseName, tableName, "%", true);
      for (ColumnField columnField : columnFieldList) {
        String columnName = columnField.getColumnName();
        if (BinaryShadowUtils.isShadow(columnName)) {
          continue;
        }

        if (allColumnNameForTable.containsKey(tableName)) {
          allColumnNameForTable
              .get(tableName)
              .add(RelationSchema.getQuoteFullName(tableName, columnName, quote));
          continue;
        }

        List<String> columnNames = new ArrayList<>();
        columnNames.add(RelationSchema.getQuoteFullName(tableName, columnName, quote));
        allColumnNameForTable.put(tableName, columnNames);
      }
    }
    return allColumnNameForTable;
  }

  @Override
  public TaskExecuteResult executeProjectDummyWithSelect(
      Project project, Select select, DataArea dataArea) {
    return executeProjectDummyWithFilter(project, dataArea.restrict(select.getFilter()));
  }

  @Override
  public boolean isSupportProjectWithAgg(Operator agg, DataArea dataArea, boolean isDummy) {
    if (agg.getType() != OperatorType.GroupBy && agg.getType() != OperatorType.SetTransform) {
      return false;
    }
    List<FunctionCall> functionCalls = OperatorUtils.getFunctionCallList(agg);
    for (FunctionCall functionCall : functionCalls) {
      if (!SUPPORTED_AGGREGATE_FUNCTIONS.contains(functionCall.getFunction().getIdentifier())) {
        return false;
      }
      if (functionCall.getParams().isDistinct()) return false;
    }

    if (isDummy) {
      // Synthetic keys are computed on the client, after SQL aggregation would have run.
      if (!KeyInterval.getDefaultKeyInterval().equals(dataArea.getKeyInterval())) {
        return false;
      }
      Set<String> patterns = new HashSet<>();
      for (FunctionCall fc : functionCalls) {
        patterns.addAll(fc.getParams().getPaths());
      }
      try {
        Map<String, Map<String, String>> splitResults = splitAndMergeHistoryQueryPatterns(patterns);
        if (splitResults.size() != 1) {
          return false;
        }
      } catch (SQLException e) {
        return false;
      }
    }
    List<Expression> exprList = new ArrayList<>();
    functionCalls.forEach(fc -> exprList.addAll(fc.getParams().getExpressions()));
    // Group By Column和Function参数中不能带有函数，只能有四则运算表达式
    if (agg.getType() == OperatorType.GroupBy) {
      List<Expression> gbc = ((GroupBy) agg).getGroupByExpressions();
      exprList.addAll(gbc);
    }

    for (Expression expr : exprList) {
      final boolean[] isValid = {true};
      expr.accept(
          new ExpressionVisitor() {
            @Override
            public void visit(BaseExpression expression) {
              if (expression.getColumnName().contains("*")) {
                isValid[0] = false;
              }
            }

            @Override
            public void visit(BinaryExpression expression) {}

            @Override
            public void visit(BracketExpression expression) {}

            @Override
            public void visit(ConstantExpression expression) {}

            @Override
            public void visit(FromValueExpression expression) {
              isValid[0] = false;
            }

            @Override
            public void visit(FuncExpression expression) {
              isValid[0] = false;
            }

            @Override
            public void visit(MultipleExpression expression) {}

            @Override
            public void visit(UnaryExpression expression) {}

            @Override
            public void visit(CaseWhenExpression expression) {
              isValid[0] = false;
            }

            @Override
            public void visit(KeyExpression expression) {}

            @Override
            public void visit(SequenceExpression expression) {
              isValid[0] = false;
            }
          });

      if (!isValid[0]) {
        return false;
      }
    }

    Set<String> paths = new HashSet<>(ExprUtils.getPathFromExprList(exprList));
    functionCalls.forEach(fc -> paths.addAll(fc.getParams().getPaths()));
    return !hasShadowColumn(paths, dataArea, isDummy);
  }

  @Override
  public boolean isSupportProjectWithAggSelect(
      Operator agg, Select select, DataArea dataArea, boolean isDummy) {
    return isSupportProjectWithAgg(agg, dataArea, isDummy)
        && isSupportProjectWithSelect()
        && !hasShadowColumn(
            new HashSet<>(FilterUtils.getAllPathsFromFilter(select.getFilter())),
            dataArea,
            isDummy);
  }

  /**
   * 判断给定路径里有没有带影子列的列。
   *
   * <p>有影子列的列，值分散在原列和影子列两个物理列里，在数据库里做聚合（如 COUNT、MAX）只能算到其中一部分，所以这种情况下不能把聚合下推给数据库。
   *
   * @return true 表示至少有一列有影子列，不能下推聚合
   */
  private boolean hasShadowColumn(Set<String> paths, DataArea dataArea, boolean isDummy) {
    if (paths.isEmpty()) {
      return false;
    }
    try {
      Collection<String> columnNames;
      if (isDummy) {
        columnNames =
            splitAndMergeHistoryQueryPatterns(paths).values().stream()
                .flatMap(m -> m.values().stream())
                .collect(Collectors.toList());
      } else {
        columnNames = splitAndMergeQueryPatterns(dataArea.getStorageUnit(), paths).values();
      }
      return columnNames.stream()
          .flatMap(names -> Arrays.stream(names.split(", ")))
          .anyMatch(
              name ->
                  BinaryShadowUtils.isShadow(name) || (!isDummy && ColumnMappings.isMapped(name)));
    } catch (SQLException e) {
      LOGGER.error("failed to check shadow columns: ", e);
      return true;
    }
  }

  @Override
  public TaskExecuteResult executeProjectWithAggSelect(
      Project project, Select select, Operator agg, DataArea dataArea) {
    List<FunctionCall> functionCalls = OperatorUtils.getFunctionCallList(agg);
    List<Expression> gbc = new ArrayList<>();
    if (agg.getType() == OperatorType.GroupBy) {
      gbc = ((GroupBy) agg).getGroupByExpressions();
    }
    try (QueryBatch batch = new QueryBatch(dbStrategy, relationalMeta)) {
      String databaseName = dataArea.getStorageUnit();
      Connection conn = batch.connect(databaseName);
      Set<String> patterns = project.getPatterns().stream().collect(Collectors.toSet());
      Map<String, String> physicalTableToColumnNames =
          splitAndMergeQueryPatterns(databaseName, patterns);
      Map<String, String> logicalTableToColumnNames =
          physicalTableToColumnNames.entrySet().stream()
              .collect(
                  Collectors.toMap(
                      entry -> getLogicalTableName(entry.getKey()),
                      Map.Entry::getValue,
                      (v1, v2) -> v1 + ", " + v2));

      String statement =
          getProjectWithFilterSQL(
              databaseName,
              managedScanFilter(dataArea, select.getFilter()),
              physicalTableToColumnNames,
              true);
      if (statement.endsWith(";")) {
        statement = statement.substring(0, statement.length() - 1); // 去掉最后的分号
      }
      Map<String, String> fullName2Name = new HashMap<>();
      statement =
          generateAggSql(
              functionCalls,
              gbc,
              statement,
              logicalTableToColumnNames,
              fullName2Name,
              databaseName,
              false);

      batch.execute(conn, databaseName, statement);
      Map<String, DataType> columnTypeMap = getSumDataType(functionCalls);
      return batch.finish(
          false, select.getFilter(), project.getTagFilter(), columnTypeMap, fullName2Name, true);
    } catch (SQLException | RelationalTaskExecuteFailureException e) {
      LOGGER.error("unexpected error: ", e);
      return new TaskExecuteResult(
          new RelationalTaskExecuteFailureException(
              String.format("execute project task in %s failure", engineName), e));
    }
  }

  private Map<String, DataType> getSumDataType(List<FunctionCall> functionCalls)
      throws RelationalTaskExecuteFailureException {
    // 如果下推的函数有sum,需要判断结果是小数还是整数
    List<Column> columns = null;
    Map<String, DataType> columnTypeMap = new HashMap<>();
    for (FunctionCall fc : functionCalls) {
      if (fc.getFunction().getIdentifier().equalsIgnoreCase(Sum.SUM)) {
        if (columns == null) {
          columns = getColumns(null, null).toList().blockingGet();
        }
        if (isSumResultDouble(fc.getParams().getExpression(0), columns)) {
          columnTypeMap.put(fc.getFunctionStr(), DataType.DOUBLE);
        } else {
          columnTypeMap.put(fc.getFunctionStr(), DataType.LONG);
        }
      }
    }
    return columnTypeMap;
  }

  private String generateAggSql(
      List<FunctionCall> functionCalls,
      List<Expression> gbc,
      String statement,
      Map<String, String> table2Column,
      Map<String, String> fullName2Name,
      String databaseName,
      boolean isDummy) {
    List<String> fullColumnNames = new ArrayList<>();
    for (Map.Entry<String, String> entry : table2Column.entrySet()) {
      String tableName = entry.getKey();
      List<String> columnNames = new ArrayList<>(Arrays.asList(entry.getValue().split(", ")));
      for (String columnName : columnNames) {
        fullColumnNames.add(tableName + DOT + columnName);
      }
    }
    // 在statement的基础上添加group by和函数内容
    // 这里的处理形式是生成一个形如
    // SELECT max(derived."a") AS "max(test.a)", sum(derived."b") AS "sum(test.b)", derived."c" AS
    // "test.c"
    // FROM (SELECT a, b, c, d FROM test_1 test) AS derived GROUP BY c;
    // 的SQL语句
    // 几个注意的点，1. 嵌套子查询必须重命名，否则会报错，这里重命名为derived。
    // 2. 查询出来的结果也需要重命名来适配原始的列名，这里重命名为"max(test.a)"
    StringBuilder sqlColumnsStr = new StringBuilder();
    for (FunctionCall functionCall : functionCalls) {
      String functionName = functionCall.getFunction().getIdentifier();
      Expression param = functionCall.getParams().getExpressions().get(0);

      List<Expression> expandExprs = expandExpression(param, fullColumnNames);
      for (Expression expr : expandExprs) {
        String IGinXTagKVName =
            String.format(
                "%s(%s)", functionName, exprToIGinX(ExprUtils.copy(expr)).getColumnName());
        fullName2Name.put(IGinXTagKVName, functionCall.getFunctionStr());

        String format = "%s(%s)";
        // 如果是avg函数，且参数是base类型，在mysql下小数位数仅有5位，需要转换为decimal来补齐
        // 仅在mysql下这么做，pg也可以用，但会出现一些误差，例如3.200000和3.1999999的区别，测试不好通过
        if (functionName.equalsIgnoreCase(Avg.AVG)) {
          format = dbStrategy.getAvgCastExpression(param);
        }
        expr = reshapeExpressionColumnNameBeforeQuery(ExprUtils.copy(expr), databaseName, isDummy);
        sqlColumnsStr.append(
            String.format(
                format, functionName, getJdbcExpressionString(exprAdapt(ExprUtils.copy(expr)))));
        sqlColumnsStr.append(" AS ");
        sqlColumnsStr.append(quote).append(IGinXTagKVName).append(quote);
        sqlColumnsStr.append(", ");
      }
    }

    for (int i = 0; i < gbc.size(); i++) {
      Expression expr = gbc.get(i);
      String originColumnStr = quote + expr.getColumnName() + quote;
      expr =
          reshapeExpressionColumnNameBeforeQuery(ExprUtils.copy(gbc.get(i)), databaseName, isDummy);
      gbc.set(i, expr);
      sqlColumnsStr
          .append(getJdbcExpressionString(exprAdapt(ExprUtils.copy(expr))))
          .append(" AS ")
          .append(originColumnStr)
          .append(", ");
    }
    sqlColumnsStr.delete(sqlColumnsStr.length() - 2, sqlColumnsStr.length());

    statement = "SELECT " + sqlColumnsStr + " FROM (" + statement + ") derived";
    if (!gbc.isEmpty()) {
      statement +=
          " GROUP BY "
              + gbc.stream()
                  .map(e -> getJdbcExpressionString(exprAdapt(ExprUtils.copy(e))))
                  .collect(Collectors.joining(", "));
    }
    gbc.replaceAll(
        expression ->
            reshapeExpressionColumnNameAfterQuery(
                ExprUtils.copy(expression), databaseName, isDummy));
    return statement;
  }

  private String getJdbcExpressionString(Expression expr) {
    if (expr instanceof BinaryExpression) {
      BinaryExpression binaryExpr = (BinaryExpression) expr;
      cn.edu.tsinghua.iginx.engine.shared.expr.Operator op = binaryExpr.getOp();
      if (op == cn.edu.tsinghua.iginx.engine.shared.expr.Operator.MOD) {
        return String.format(
            "MOD(%s, %s)",
            getJdbcExpressionString(binaryExpr.getLeftExpression()),
            getJdbcExpressionString(binaryExpr.getRightExpression()));
      }
    }
    return expr.getCalColumnName();
  }

  private Expression reshapeExpressionColumnNameBeforeQuery(
      Expression expr, String databaseName, boolean isDummy) {
    Expression.ExpressionType expressionType = expr.getType();
    switch (expressionType) {
      case Base:
        // 不支持创建数据库的情况下，数据库名作为tableName的一部分
        BaseExpression baseExpr = (BaseExpression) expr;
        if (!relationalMeta.isSupportCreateDatabase() && !isDummy) {
          baseExpr.setPathName(databaseName + DOT + expr.getColumnName());
        }
        return baseExpr;
      case Binary:
        BinaryExpression binaryExpression = (BinaryExpression) expr;
        binaryExpression.setLeftExpression(
            reshapeExpressionColumnNameBeforeQuery(
                binaryExpression.getLeftExpression(), databaseName, isDummy));
        binaryExpression.setRightExpression(
            reshapeExpressionColumnNameBeforeQuery(
                binaryExpression.getRightExpression(), databaseName, isDummy));
        return binaryExpression;
      case Bracket:
        BracketExpression bracketExpression = (BracketExpression) expr;
        bracketExpression.setExpression(
            reshapeExpressionColumnNameBeforeQuery(
                bracketExpression.getExpression(), databaseName, isDummy));
        return bracketExpression;
      case Function:
        FuncExpression funcExpression = (FuncExpression) expr;
        funcExpression
            .getExpressions()
            .replaceAll(
                expression ->
                    reshapeExpressionColumnNameBeforeQuery(expression, databaseName, isDummy));
        return funcExpression;
      case Multiple:
        MultipleExpression multipleExpression = (MultipleExpression) expr;
        multipleExpression
            .getChildren()
            .replaceAll(
                expression ->
                    reshapeExpressionColumnNameBeforeQuery(expression, databaseName, isDummy));
        return multipleExpression;
      default:
        break;
    }
    return expr;
  }

  private Expression reshapeExpressionColumnNameAfterQuery(
      Expression expr, String databaseName, boolean isDummy) {
    Expression.ExpressionType expressionType = expr.getType();
    switch (expressionType) {
      case Base:
        // 不支持创建数据库的情况下，数据库名作为tableName的一部分
        BaseExpression baseExpr = (BaseExpression) expr;
        if (!relationalMeta.isSupportCreateDatabase() && !isDummy) {
          baseExpr.setPathName(expr.getColumnName().substring(databaseName.length() + 1));
        }
        return baseExpr;
      case Binary:
        BinaryExpression binaryExpression = (BinaryExpression) expr;
        binaryExpression.setLeftExpression(
            reshapeExpressionColumnNameAfterQuery(
                binaryExpression.getLeftExpression(), databaseName, isDummy));
        binaryExpression.setRightExpression(
            reshapeExpressionColumnNameAfterQuery(
                binaryExpression.getRightExpression(), databaseName, isDummy));
        return binaryExpression;
      case Bracket:
        BracketExpression bracketExpression = (BracketExpression) expr;
        bracketExpression.setExpression(
            reshapeExpressionColumnNameAfterQuery(
                bracketExpression.getExpression(), databaseName, isDummy));
        return bracketExpression;
      case Function:
        FuncExpression funcExpression = (FuncExpression) expr;
        funcExpression
            .getExpressions()
            .replaceAll(
                expression ->
                    reshapeExpressionColumnNameAfterQuery(expression, databaseName, isDummy));
        return funcExpression;
      case Multiple:
        MultipleExpression multipleExpression = (MultipleExpression) expr;
        multipleExpression
            .getChildren()
            .replaceAll(
                expression ->
                    reshapeExpressionColumnNameAfterQuery(expression, databaseName, isDummy));
        return multipleExpression;
      default:
        break;
    }
    return expr;
  }

  /**
   * 表达式适配下推到PG的形式 1.将baseExpression转换为QuoteBaseExpression，以让其在SQL中被引号包裹
   * 如果SQL使用了JOIN,那列名形如`table.column`，如果没有，则形如`table`.`column`
   */
  private Expression exprAdapt(Expression expr) {
    if (expr instanceof BaseExpression) {
      return new QuoteBaseExpressionDecorator((BaseExpression) expr, quote);
    }
    expr.accept(
        new ExpressionVisitor() {
          @Override
          public void visit(BaseExpression expression) {}

          @Override
          public void visit(BinaryExpression expression) {
            if (expression.getLeftExpression() instanceof BaseExpression) {
              expression.setLeftExpression(
                  new QuoteBaseExpressionDecorator(
                      (BaseExpression) expression.getLeftExpression(), quote));
            }
            if (expression.getRightExpression() instanceof BaseExpression) {
              expression.setRightExpression(
                  new QuoteBaseExpressionDecorator(
                      (BaseExpression) expression.getRightExpression(), quote));
            }
          }

          @Override
          public void visit(BracketExpression expression) {
            if (expression.getExpression() instanceof BaseExpression) {
              expression.setExpression(
                  new QuoteBaseExpressionDecorator(
                      (BaseExpression) expression.getExpression(), quote));
            }
          }

          @Override
          public void visit(ConstantExpression expression) {}

          @Override
          public void visit(FromValueExpression expression) {}

          @Override
          public void visit(FuncExpression expression) {
            for (int i = 0; i < expression.getExpressions().size(); i++) {
              if (expression.getExpressions().get(i) instanceof BaseExpression) {
                expression
                    .getExpressions()
                    .set(
                        i,
                        new QuoteBaseExpressionDecorator(
                            (BaseExpression) expression.getExpressions().get(i), quote));
              }
            }
          }

          @Override
          public void visit(MultipleExpression expression) {
            for (int i = 0; i < expression.getChildren().size(); i++) {
              if (expression.getChildren().get(i) instanceof BaseExpression) {
                expression
                    .getChildren()
                    .set(
                        i,
                        new QuoteBaseExpressionDecorator(
                            (BaseExpression) expression.getChildren().get(i), quote));
              }
            }
          }

          @Override
          public void visit(UnaryExpression expression) {
            if (expression.getExpression() instanceof BaseExpression) {
              expression.setExpression(
                  new QuoteBaseExpressionDecorator(
                      (BaseExpression) expression.getExpression(), quote));
            }
          }

          @Override
          public void visit(CaseWhenExpression expression) {}

          @Override
          public void visit(KeyExpression expression) {}

          @Override
          public void visit(SequenceExpression expression) {}
        });

    return expr;
  }

  /** 表达式修改成取回到IGinX的形式，TagKV的形式要是{t=v1, t2=v2} */
  private Expression exprToIGinX(Expression expr) {
    expr.accept(
        new ExpressionVisitor() {
          @Override
          public void visit(BaseExpression expression) {
            String fullColumnName = expression.getColumnName();
            Pair<String, Map<String, String>> split = splitFullName(fullColumnName);
            if (split.v == null || split.v.isEmpty()) {
              return;
            }
            StringBuilder sb = new StringBuilder();
            sb.append(split.k);
            sb.append("{");
            Map<String, String> tagKV = split.v;
            for (Map.Entry<String, String> entry : tagKV.entrySet()) {
              sb.append(entry.getKey());
              sb.append("=");
              sb.append(entry.getValue());
              sb.append(",");
            }
            sb.delete(sb.length() - 1, sb.length());
            sb.append("}");
            expression.setPathName(sb.toString());
          }

          @Override
          public void visit(BinaryExpression expression) {}

          @Override
          public void visit(BracketExpression expression) {}

          @Override
          public void visit(ConstantExpression expression) {}

          @Override
          public void visit(FromValueExpression expression) {}

          @Override
          public void visit(FuncExpression expression) {}

          @Override
          public void visit(MultipleExpression expression) {}

          @Override
          public void visit(UnaryExpression expression) {}

          @Override
          public void visit(CaseWhenExpression expression) {}

          @Override
          public void visit(KeyExpression expression) {}

          @Override
          public void visit(SequenceExpression expression) {}
        });
    return expr;
  }

  @Override
  public TaskExecuteResult executeProjectDummyWithAggSelect(
      Project project, Select select, Operator agg, DataArea dataArea) {
    Filter filter = select.getFilter();
    List<FunctionCall> functionCalls = OperatorUtils.getFunctionCallList(agg);
    List<Expression> gbc = new ArrayList<>();
    if (agg.getType() == OperatorType.GroupBy) {
      gbc = ((GroupBy) agg).getGroupByExpressions();
    }
    try (QueryBatch batch = new QueryBatch(dbStrategy, relationalMeta)) {
      String statement;

      // 如果下推的函数有sum,需要判断结果是小数还是整数
      Map<String, DataType> columnTypeMap = getSumDataType(functionCalls);

      Set<String> patterns = project.getPatterns().stream().collect(Collectors.toSet());
      Map<String, Map<String, String>> splitResults = splitAndMergeHistoryQueryPatterns(patterns);
      Map<String, String> fullName2Name = new HashMap<>();
      for (Map.Entry<String, Map<String, String>> splitEntry : splitResults.entrySet()) {
        Map<String, String> tableNameToColumnNames = splitEntry.getValue();
        String databaseName = splitEntry.getKey();
        Connection conn = batch.connect(databaseName);

        // 如果table没有带通配符，那直接简单构建起查询语句即可
        statement = getProjectDummyWithSQL(filter, databaseName, tableNameToColumnNames);
        gbc.forEach(this::cutExprDatabaseNameForDummy);
        functionCalls.forEach(
            fc -> fc.getParams().getExpressions().forEach(this::cutExprDatabaseNameForDummy));

        statement =
            generateAggSql(
                functionCalls,
                gbc,
                statement,
                tableNameToColumnNames,
                fullName2Name,
                databaseName,
                true);

        batch.execute(conn, databaseName, statement);
      }

      return batch.finish(true, filter, project.getTagFilter(), columnTypeMap, fullName2Name, true);
    } catch (SQLException | RelationalTaskExecuteFailureException e) {
      LOGGER.error("unexpected error: ", e);
      return new TaskExecuteResult(
          new RelationalTaskExecuteFailureException(
              String.format("execute project task in %s failure", engineName), e));
    }
  }

  @Override
  public TaskExecuteResult executeProjectWithAgg(Project project, Operator agg, DataArea dataArea) {
    return executeProjectWithAggSelect(
        project,
        new Select(new OperatorSource(project), new BoolFilter(true), null),
        agg,
        dataArea);
  }

  @Override
  public TaskExecuteResult executeProjectDummyWithAgg(
      Project project, Operator agg, DataArea dataArea) {
    return executeProjectDummyWithAggSelect(
        project,
        new Select(new OperatorSource(project), new BoolFilter(true), null),
        agg,
        dataArea);
  }

  private TaskExecuteResult executeProjectDummyWithFilter(Project project, Filter filter) {
    try (QueryBatch batch = new QueryBatch(dbStrategy, relationalMeta)) {
      String statement;

      Set<String> patterns = project.getPatterns().stream().collect(Collectors.toSet());
      Map<String, Map<String, String>> splitResults = splitAndMergeHistoryQueryPatterns(patterns);
      for (Map.Entry<String, Map<String, String>> splitEntry : splitResults.entrySet()) {
        Map<String, String> tableNameToColumnNames = splitEntry.getValue();
        String databaseName = splitEntry.getKey();
        Connection conn = batch.connect(databaseName);

        Set<String> shadowedPaths = getShadowedPaths(tableNameToColumnNames, databaseName, true);
        Filter pushDownFilter =
            shadowedPaths.isEmpty()
                ? filter
                : BinaryShadowUtils.pushDownFilter(filter.copy(), shadowedPaths);
        boolean hasReservedValue =
            tableNameToColumnNames.values().stream()
                .flatMap(names -> Arrays.stream(names.split(", ")))
                .anyMatch(KEY_NAME::equalsIgnoreCase);
        if (hasReservedValue) {
          // Dummy keys are synthetic. Never reference a user's same-named column as a join key.
          pushDownFilter = new BoolFilter(true);
        }

        // A cross-storage wildcard can resolve to just one table in this historical database.
        if (tableNameToColumnNames.size() <= 1
            || hasReservedValue
            || (!filter.toString().contains("*")
                && !filterContainsType(Arrays.asList(FilterType.Value, FilterType.Path), filter))) {
          Filter expandFilter =
              expandFilter(
                  cutFilterDatabaseNameForDummy(pushDownFilter.copy(), databaseName),
                  tableNameToColumnNames,
                  databaseName,
                  true);
          for (Map.Entry<String, String> entry : splitEntry.getValue().entrySet()) {
            String tableName = entry.getKey();
            String fullQuotColumnNames = getQuotColumnNames(entry.getValue());
            if (!relationalMeta.jdbcSupportGetTableNameFromResultSet()) {
              fullQuotColumnNames = getQuotTableAndColumnNames(tableName, entry.getValue());
            }
            List<String> fullPathList = Arrays.asList(entry.getValue().split(", "));
            fullPathList.replaceAll(s -> RelationSchema.getFullName(tableName, s));
            List<String> fullQuotePathList =
                Arrays.stream(entry.getValue().split(", "))
                    .filter(s -> !BinaryShadowUtils.isShadow(s))
                    .map(s -> RelationSchema.getQuoteFullName(tableName, s, quote))
                    .collect(Collectors.toList());

            String filterStr =
                filterTransformer.toString(
                    dummyFilterSetTrueByColumnNames(expandFilter.copy(), fullPathList));
            String concatKey = buildConcat(fullQuotePathList);
            statement =
                String.format(
                    relationalMeta.getConcatQueryStatement(),
                    concatKey,
                    fullQuotColumnNames,
                    getQuotName(tableName),
                    filterStr.isEmpty() ? "" : "WHERE " + filterStr,
                    concatKey);

            batch.execute(conn, databaseName, statement);
          }
        }
        // table中带有了通配符，将所有table都join到一起进行查询，以便输入filter.
        else if (!tableNameToColumnNames.isEmpty()) {
          statement = getProjectDummyWithSQL(pushDownFilter, databaseName, tableNameToColumnNames);

          batch.execute(
              conn,
              databaseName,
              statement,
              getColumnTables(tableNameToColumnNames, Function.identity()));
        }
      }

      return batch.finish(true, filter, project.getTagFilter(), null, null, false);
    } catch (SQLException e) {
      LOGGER.error("unexpected error: ", e);
      return new TaskExecuteResult(
          new RelationalTaskExecuteFailureException(
              String.format("execute project task in %s failure", engineName), e));
    }
  }

  private Filter dummyFilterSetTrueByColumnNames(Filter filter, List<String> columnNameList) {
    switch (filter.getType()) {
      case And:
        List<Filter> andChildren = ((AndFilter) filter).getChildren();
        andChildren.replaceAll(child -> dummyFilterSetTrueByColumnNames(child, columnNameList));
        return new AndFilter(andChildren);
      case Or:
        List<Filter> orChildren = ((OrFilter) filter).getChildren();
        orChildren.replaceAll(child -> dummyFilterSetTrueByColumnNames(child, columnNameList));
        return new OrFilter(orChildren);
      case Not:
        return new NotFilter(
            dummyFilterSetTrueByColumnNames(((NotFilter) filter).getChild(), columnNameList));
      case Value:
        String path = ((ValueFilter) filter).getPath();
        if (!path.contains("*") && !columnNameList.contains(path)) {
          return new BoolFilter(true);
        }
        break;
      case Path:
        String pathA = ((PathFilter) filter).getPathA();
        String pathB = ((PathFilter) filter).getPathB();
        if ((!pathA.contains("*") && !columnNameList.contains(pathA))
            || (!pathB.contains("*") && !columnNameList.contains(pathB))) {
          return new BoolFilter(true);
        }
        break;
      case In:
        InFilter inFilter = (InFilter) filter;
        String inPath = inFilter.getPath();
        if (!inPath.contains("*") && !columnNameList.contains(inPath)) {
          return new BoolFilter(true);
        }
        break;
      case Key:
        return new BoolFilter(true);
      default:
        break;
    }
    return filter;
  }

  @Override
  public TaskExecuteResult executeDelete(Delete delete, DataArea dataArea) {
    try {
      String databaseName = dataArea.getStorageUnit();
      Connection conn = dbStrategy.getConnection(databaseName);
      if (conn == null) {
        return new TaskExecuteResult(
            new RelationalTaskExecuteFailureException(
                String.format("cannot connect to database %s", databaseName)));
      }

      Statement stmt = conn.createStatement();
      String statement;
      List<String> paths = delete.getPatterns();
      List<Pair<String, String>> deletedPaths; // logical table name -> column name
      String logicalTableName;
      String columnName;
      List<String> tables;

      if (delete.isDropColumns()) {
        if (paths.size() == 1 && paths.get(0).equals("*") && delete.getTagFilter() == null) {
          if (relationalMeta.isSupportCreateDatabase()) {
            // 删除整个数据库
            dbStrategy.closeConnection(databaseName);
            Connection defaultConn =
                dbStrategy.getConnection(
                    relationalMeta.getDefaultDatabaseName()); // 正在使用的数据库无法被删除，因此需要切换到默认数据库
            if (defaultConn != null) {
              try {
                stmt = defaultConn.createStatement();
                statement =
                    String.format(
                        relationalMeta.getDropDatabaseStatement(), getQuotName(databaseName));
                LOGGER.info("[Delete] execute delete: {}", statement);
                stmt.execute(statement); // 删除数据库
              } catch (Exception ignoreExcetpion) {
                // add try-catch for dbs which do not support "DROP DATABASE IF EXISTS %s" grammar,
                // e.g.dameng
              } finally {
                stmt.close();
                defaultConn.close();
                conn.close();
              }
              return new TaskExecuteResult(null, null);
            } else {
              conn.close();
              return new TaskExecuteResult(
                  new RelationalTaskExecuteFailureException(
                      String.format(
                          "cannot connect to database %s", relationalMeta.getDefaultDatabaseName()),
                      new SQLException()));
            }
          } else {
            // Dropping a whole unit must also remove its private column dictionary.
            tables = getTables(databaseName, "%", false, true);
            if (!tables.isEmpty()) {
              String statementTemplate = relationalMeta.getDropTableStatement();
              List<String> statements =
                  tables.stream()
                      .map(table -> reshapeTableNameBeforeQuery(table, databaseName))
                      .map(table -> String.format(statementTemplate, getQuotName(table)))
                      .collect(Collectors.toList());
              LOGGER.info("[Delete] execute delete: {}", statements);
              for (String dropTableStatement : statements) {
                stmt.addBatch(dropTableStatement);
              }
              stmt.executeBatch();
            }
          }
        } else {
          deletedPaths = withShadowColumns(determineDeletedPaths(paths, delete.getTagFilter()));
          for (Pair<String, String> pair : deletedPaths) {
            logicalTableName = pair.k;
            columnName = pair.v;

            // 获取逻辑表对应的所有物理表
            List<String> physicalTables = getPhysicalTables(databaseName, logicalTableName);

            // 对每个物理表，找到包含该列的表并删除列
            // 检查该物理表是否包含要删除的列
            ColumnField target = findValueColumn(databaseName, columnName, physicalTables);

            if (target != null) {
              columnName = target.getColumnName();
              String reshapedTableName =
                  reshapeTableNameBeforeQuery(target.getTableName(), databaseName);
              statement =
                  String.format(
                      relationalMeta.getAlterTableDropColumnStatement(),
                      getQuotName(reshapedTableName),
                      getQuotName(columnName));
              LOGGER.info("[Delete] execute delete: {}", statement);
              try {
                stmt.execute(statement); // 删除列
              } catch (SQLException e) {
                // 可能会出现该列不存在的问题，此时不做处理
                LOGGER.debug(
                    "Column {} may not exist in table {}: {}",
                    columnName,
                    reshapedTableName,
                    e.getMessage());
              }
            }
          }
        }
      } else {
        deletedPaths = withShadowColumns(determineDeletedPaths(paths, delete.getTagFilter()));
        for (Pair<String, String> pair : deletedPaths) {
          logicalTableName = pair.k;
          columnName = pair.v;

          // 获取逻辑表对应的所有物理表
          List<String> physicalTables = getPhysicalTables(databaseName, logicalTableName);

          // 对每个物理表，找到包含该列的表并删除数据
          // 检查该物理表是否包含要删除的列
          ColumnField target = findValueColumn(databaseName, columnName, physicalTables);

          if (target != null) {
            columnName = target.getColumnName();
            String reshapedTableName =
                reshapeTableNameBeforeQuery(target.getTableName(), databaseName);
            for (KeyRange keyRange : delete.getKeyRanges()) {
              statement =
                  String.format(
                      relationalMeta.getDeleteTableStatement(),
                      getQuotName(reshapedTableName),
                      getQuotName(columnName),
                      getQuotName(KEY_NAME),
                      keyRange.getBeginKey(),
                      getQuotName(KEY_NAME),
                      keyRange.getEndKey());
              LOGGER.info("[Delete] execute delete: {}", statement);
              try {
                stmt.execute(statement); // 将目标列的目标范围的值置为空
              } catch (SQLException e) {
                LOGGER.debug(
                    "Failed to delete data from column {} in table {}: {}",
                    columnName,
                    reshapedTableName,
                    e.getMessage());
              }
            }
          }
        }
      }
      stmt.close();
      conn.close();
      return new TaskExecuteResult(null, null);
    } catch (SQLException e) {
      LOGGER.error("unexpected error: ", e);
      return new TaskExecuteResult(
          new RelationalTaskExecuteFailureException(
              String.format("execute delete task in %s failure", engineName), e));
    }
  }

  @Override
  public TaskExecuteResult executeInsert(Insert insert, DataArea dataArea) {
    DataView dataView = insert.getData();
    String databaseName = dataArea.getStorageUnit();
    Connection conn = dbStrategy.getConnection(databaseName);
    if (conn == null) {
      return new TaskExecuteResult(
          new RelationalTaskExecuteFailureException(
              String.format("cannot connect to database %s", databaseName)));
    }
    Exception e = null;
    switch (dataView.getRawDataType()) {
      case Row:
      case NonAlignedRow:
        e = insertNonAlignedRowRecords(conn, databaseName, (RowDataView) dataView);
        break;
      case Column:
      case NonAlignedColumn:
        e = insertNonAlignedColumnRecords(conn, databaseName, (ColumnDataView) dataView);
        break;
    }
    try {
      conn.close();
    } catch (SQLException ex) {
      LOGGER.error("encounter error when closing connection: {}", ex.getMessage());
    }
    if (e != null) {
      return new TaskExecuteResult(
          null,
          new RelationalException(
              String.format("execute insert task in %s failure", engineName), e));
    }
    return new TaskExecuteResult(null, null);
  }

  @Override
  public Pair<ColumnsInterval, KeyInterval> getBoundaryOfStorage(String dataPrefix)
      throws PhysicalException {
    if (relationalMeta.isSupportBoundaryQuery() && dataPrefix == null) {
      try {
        return new Pair<>(dbStrategy.getColumnsBoundary(), KeyInterval.getDefaultKeyInterval());
      } catch (SQLException e) {
        throw new RelationalTaskExecuteFailureException(e.toString(), e);
      }
    }
    ColumnsInterval columnsInterval;
    List<String> paths = new ArrayList<>();
    try {
      for (String databaseName : getDatabaseNames(true)) {
        List<String> tables = getTables(databaseName, "%", true);
        for (String tableName : tables) {
          List<ColumnField> columnFieldList = getColumns(databaseName, tableName, "%", true);
          for (ColumnField columnField : columnFieldList) {
            String columnName = columnField.getColumnName(); // 获取列名称
            if (BinaryShadowUtils.isShadow(columnName)) {
              columnName = BinaryShadowUtils.toBase(columnName);
            }
            String path = databaseName + DOT + getLogicalTableName(tableName) + DOT + columnName;
            if (dataPrefix != null && !path.startsWith(dataPrefix)) {
              continue;
            }
            paths.add(path);
          }
        }
      }
    } catch (SQLException e) {
      LOGGER.error("encounter error when getting boundary of storage: ", e);
    }
    paths.sort(String::compareTo);

    if (paths.isEmpty()) {
      throw new RelationalTaskExecuteFailureException("no data!");
    }

    if (dataPrefix != null) {
      columnsInterval = new ColumnsInterval(dataPrefix);
    } else {
      columnsInterval =
          new ColumnsInterval(paths.get(0), StringUtils.nextString(paths.get(paths.size() - 1)));
    }

    return new Pair<>(columnsInterval, KeyInterval.getDefaultKeyInterval());
  }

  private List<Pattern> getRegexPatternByName(
      String tableName, String columnNames, boolean isDummy) {
    // 我们输入例如test%，是希望匹配到test或test.abc这样的表，但是不希望匹配到test1这样的表，但语法不支持，因此在这里做一下过滤
    String tableNameRegex = tableName;
    tableNameRegex = StringUtils.reformatPath(tableNameRegex);
    tableNameRegex = tableNameRegex.replace("%", ".*");
    if (tableNameRegex.endsWith(".*")
        && !tableNameRegex.endsWith(DOT + ".*")
        && !tableNameRegex.equals(".*")) {
      tableNameRegex = tableNameRegex.substring(0, tableNameRegex.length() - 2);
      tableNameRegex += "(\\" + DOT + ".*)?";
    }
    Pattern tableNamePattern;
    if (isDummy) {
      tableNamePattern = Pattern.compile("^" + tableNameRegex + "$");
    } else {
      // 映射物理表
      tableNamePattern = Pattern.compile("^" + tableNameRegex + "_[0-9]+$");
    }

    String columnNameRegex = columnNames;
    if (isDummy) {
      columnNameRegex = StringUtils.reformatPath(columnNameRegex);
      columnNameRegex = columnNameRegex.replace("%", ".*");
    } else {
      if (columnNames.equals("%")) {
        columnNameRegex = ".*";
      } else {
        // columnNames中只会有一个 %
        columnNameRegex = StringUtils.reformatPath(columnNameRegex);
        columnNameRegex = columnNameRegex.replace("%", "(" + TAGKV_SEPARATOR + ".*)?");
      }
    }
    if (!columnNameRegex.equals(".*")) {
      columnNameRegex += "(" + Pattern.quote(BINARY_SHADOW_SUFFIX) + ")?";
    }
    Pattern columnNamePattern = Pattern.compile("^" + columnNameRegex + "$");

    return Arrays.asList(tableNamePattern, columnNamePattern);
  }

  private Map<String, String> splitAndMergeQueryPatterns(String databaseName, Set<String> patterns)
      throws SQLException {
    return splitAndMergeQueryPatterns(databaseName, patterns, new HashMap<>());
  }

  private Map<String, String> splitAndMergeQueryPatterns(
      String databaseName, Set<String> patterns, Map<String, String> mappedColumns)
      throws SQLException {
    Map<String, String> tableNameToColumnNames = new HashMap<>();
    Map<String, List<ColumnField>> allColumnsByTable = new HashMap<>();
    List<ColumnField> allColumns = null;

    for (String pattern : patterns) {
      String logicalTableNamePattern;
      String columnNamePattern;

      if (pattern.equals("*") || pattern.equals("*.*")) {
        logicalTableNamePattern = "%";
        columnNamePattern = "%";
      } else {
        if (pattern.split("\\" + DOT).length == 1) {
          // REST 查询的路径中可能不含 .
          logicalTableNamePattern = pattern;
          columnNamePattern = "%";
        } else {
          RelationSchema schema = new RelationSchema(pattern, quote);
          logicalTableNamePattern = schema.getTableName();
          columnNamePattern = schema.getColumnName();
          boolean columnEqualsStar = columnNamePattern.startsWith("*");
          boolean tableContainsStar = logicalTableNamePattern.contains("*");
          if (columnEqualsStar || tableContainsStar) {
            logicalTableNamePattern = logicalTableNamePattern.replace('*', '%');
            if (columnEqualsStar) {
              columnNamePattern = columnNamePattern.replaceFirst("\\*", "%");
              if (!logicalTableNamePattern.endsWith("%")) {
                logicalTableNamePattern += "%";
              }
            }
          }
        }
      }

      if (!columnNamePattern.endsWith("%")) {
        columnNamePattern += "%"; // 匹配 tagKV
      }

      List<ColumnField> columnFieldList = new ArrayList<>();
      if (relationalMeta.jdbcSupportSpecialChar()) {
        List<String> physicalTables = getPhysicalTables(databaseName, logicalTableNamePattern);
        String base = columnNamePattern.substring(0, columnNamePattern.length() - 1);
        String jdbcColumnPattern =
            foldsColumnCase || KEY_NAME.equalsIgnoreCase(base) || ColumnMappings.isMapped(base)
                ? "%"
                : reformatForJDBC(columnNamePattern);
        for (String physicalTable : physicalTables) {
          List<ColumnField> columns = allColumnsByTable.get(physicalTable);
          if (columns == null) {
            columns =
                getColumns(databaseName, reformatForJDBC(physicalTable), jdbcColumnPattern, false);
            if ("%".equals(jdbcColumnPattern)) {
              allColumnsByTable.put(physicalTable, columns);
            }
          }
          columnFieldList.addAll(columns);
        }
      } else {
        // Drivers without JDBC pattern support return the same full schema for each path.
        // Reuse its validated keys and logical names only within this projection.
        if (allColumns == null) {
          allColumns = getColumns(databaseName, "%", "%", false);
        }
        columnFieldList = allColumns;
      }

      List<Pattern> patternList =
          getRegexPatternByName(logicalTableNamePattern, columnNamePattern, false);
      Pattern tableNamePattern = patternList.get(0), columnPattern = patternList.get(1);

      for (ColumnField columnField : columnFieldList) {
        String curTableName = columnField.getTableName();
        String curColumnName = columnField.getColumnName();
        if (columnField.isRowKey()) {
          continue;
        }
        if (!tableNamePattern.matcher(curTableName).find()
            || !columnPattern.matcher(columnField.getLogicalName()).find()) {
          continue;
        }
        if (!curColumnName.equals(columnField.getLogicalName())) {
          mappedColumns.put(curColumnName, columnField.getLogicalName());
        }
        if (tableNameToColumnNames.containsKey(curTableName)) {
          // 用 Set 去重，同时保持插入顺序
          Set<String> columnNamesSet = new LinkedHashSet<>();
          // 先放已有的列
          columnNamesSet.addAll(
              Arrays.asList(tableNameToColumnNames.get(curTableName).split(", ")));
          // 再放新的列
          columnNamesSet.addAll(Arrays.asList(curColumnName.split(", ")));
          // 拼回字符串
          curColumnName = String.join(", ", columnNamesSet);
        }

        tableNameToColumnNames.put(curTableName, curColumnName);
      }
    }

    return tableNameToColumnNames;
  }

  /** JDBC中的路径中的 . 不需要转义 */
  private String reformatForJDBC(String path) {
    if (relationalMeta.isJdbcStrictPathEscape()) {
      return StringUtils.reformatPath(path).replace("\\\\\\", "\\\\\\\\\\").replace("\\.", ".");
    }
    return StringUtils.reformatPath(path).replace("\\.", ".");
  }

  private Map<String, Map<String, String>> splitAndMergeHistoryQueryPatterns(Set<String> patterns)
      throws SQLException {
    List<String> databases = getDatabaseNames(true);
    Map<String, Map<String, String>> splitResults = new HashMap<>();

    // Process patterns in parallel using ExecutorCompletionService
    List<Future<Map<String, Map<String, String>>>> futures = new ArrayList<>();

    // Submit tasks
    for (String pattern : patterns) {
      futures.add(executor.submit(() -> splitAndMergeHistoryQueryPattern(pattern, databases)));
    }
    // Collect results from all futures
    List<ListenableFuture<Map<String, Map<String, String>>>> listenableFutures =
        futures.stream().map(JdkFutureAdapters::listenInPoolThread).collect(Collectors.toList());
    List<Map<String, Map<String, String>>> results;
    try {
      results = Futures.allAsList(listenableFutures).get();
    } catch (InterruptedException | ExecutionException e) {
      throw new SQLException(e);
    }

    for (Map<String, Map<String, String>> result : results) {
      for (Map.Entry<String, Map<String, String>> entry : result.entrySet()) {
        String databaseName = entry.getKey();
        Map<String, String> tableNameToColumnNames = entry.getValue();

        // Get or create the map for this database
        Map<String, String> existingDbMap =
            splitResults.computeIfAbsent(databaseName, k -> new HashMap<>());

        // Merge the table/column mappings
        for (Map.Entry<String, String> tableEntry : tableNameToColumnNames.entrySet()) {
          String tableName = tableEntry.getKey();
          String newColumns = tableEntry.getValue();

          existingDbMap.merge(
              tableName, newColumns, (oldColumns, columns) -> oldColumns + ", " + columns);
        }
      }
    }

    return splitResults;
  }

  private Map<String, Map<String, String>> splitAndMergeHistoryQueryPattern(
      String pattern, List<String> databases) throws SQLException {
    Map<String, Map<String, String>> splitResults = new HashMap<>();
    String tableName;
    String databaseName;
    String columnNames;
    if (pattern.equals("*") || pattern.equals("*.*")) {
      databaseName = "%";
      tableName = "%";
      columnNames = "%";
    } else {
      String[] parts = pattern.split("\\" + DOT);

      databaseName = parts[0].replace('*', '%');
      if (parts.length == 1) { // 只有一级
        tableName = "%";
        columnNames = "%";
      } else if (parts.length == 2) {
        tableName = "%";
        columnNames = parts[1].equals("*") ? "%" : parts[1];
      } else {
        RelationSchema schema = new RelationSchema(pattern, true, quote);
        tableName = schema.getTableName().replace("*", "%");
        columnNames = schema.getColumnName();
        if (columnNames.startsWith("*")) {
          tableName += "%";
          columnNames = columnNames.replaceFirst("\\*", "%");
        }
      }
    }

    List<Pattern> patternList = getRegexPatternByName(tableName, columnNames, true);
    Pattern tableNamePattern = patternList.get(0), columnNamePattern = patternList.get(1);

    if (databaseName.equals("%")) {
      for (String database : databases) {
        if (database.startsWith(DATABASE_PREFIX)) {
          continue;
        }
        // 需要对tableName中的下划线进行转义，因为下划线会任意匹配
        List<String> tables = getTables(database, tableName.replaceAll("_", escape + "_"), true);
        for (String table : tables) {
          if (!tableNamePattern.matcher(table).find()) {
            continue;
          }
          List<ColumnField> columnFieldList =
              getColumnsWithShadow(database, table, columnNames, true);
          for (ColumnField columnField : columnFieldList) {
            String column = columnField.getColumnName();
            if (!columnNamePattern.matcher(column).find()) {
              continue;
            }
            splitResults
                .computeIfAbsent(database, k -> new HashMap<>())
                .merge(table, column, (columns, next) -> columns + ", " + next);
          }
        }
      }
    } else {
      if (!databases.contains(databaseName)) {
        return splitResults;
      }
      List<ColumnField> columnFieldList =
          getColumnsWithShadow(databaseName, tableName, columnNames, true);
      Map<String, String> tableNameToColumnNames = new HashMap<>();
      for (ColumnField columnField : columnFieldList) {
        tableName = columnField.getTableName();
        columnNames = columnField.getColumnName();
        if (!tableNamePattern.matcher(tableName).find()
            || !columnNamePattern.matcher(columnNames).find()) {
          continue;
        }
        if (tableNameToColumnNames.containsKey(tableName)) {
          columnNames = tableNameToColumnNames.get(tableName) + ", " + columnNames;
        }
        tableNameToColumnNames.put(tableName, columnNames);
      }
      if (splitResults.containsKey(databaseName)) {
        Map<String, String> oldTableNameToColumnNames = splitResults.get(databaseName);
        for (Map.Entry<String, String> entry : tableNameToColumnNames.entrySet()) {
          String oldColumnNames = oldTableNameToColumnNames.get(entry.getKey());
          if (oldColumnNames != null) {
            oldTableNameToColumnNames.put(entry.getKey(), oldColumnNames + ", " + entry.getValue());
          } else {
            oldTableNameToColumnNames.put(entry.getKey(), entry.getValue());
          }
        }
        tableNameToColumnNames = oldTableNameToColumnNames;
      }
      splitResults.put(databaseName, tableNameToColumnNames);
    }
    return splitResults;
  }

  // 逻辑表数据列分片
  private List<Integer> splitColumns(
      int existedColumnNum, int existedRowSize, List<Pair<String, DataType>> columnList) {
    int columnCount = columnList.size();
    // 分片节点（贪心）
    List<Integer> columnIndexList = new ArrayList<>();
    columnIndexList.add(0);
    int singleRowSize = existedRowSize, columnNum = existedColumnNum;
    for (int i = 0; i < columnCount; i++) {
      int colSize = getColumnSize(columnList.get(i).k, columnList.get(i).v);
      // 单列超限
      if (colSize > maxSingleRowSizeLimit) {
        if (columnNum > 0) {
          columnIndexList.add(i); // 先结束当前片
        }
        columnIndexList.add(i + 1); // 单列成片
        singleRowSize = 0;
        columnNum = 0;
        continue;
      }
      // 如果加上这一列会超限 → 切片
      if (singleRowSize + colSize > maxSingleRowSizeLimit || columnNum > maxColumnNumLimit) {
        columnIndexList.add(i);
        singleRowSize = 0;
        columnNum = 0;
      }
      singleRowSize += colSize;
      columnNum++;
    }
    // 收尾
    if (columnIndexList.get(columnIndexList.size() - 1) != columnCount) {
      columnIndexList.add(columnCount);
    }
    return columnIndexList;
  }

  /** 建列时使用的数据库列类型：影子列用配置的字节类型，其余按 IGinX 类型映射。 */
  private String getEngineType(String columnName, DataType dataType) {
    if (BinaryShadowUtils.isShadow(columnName)) {
      return relationalMeta.getBinaryShadowType();
    }
    return relationalMeta.getDataTypeTransformer().toEngineType(dataType);
  }

  /** 估算一列在一行中占用的字节数，用于判断一张表是否放得下（超过单行大小上限时把列放到新的物理表）。 */
  private int getColumnSize(String columnName, DataType dataType) {
    if (BinaryShadowUtils.isShadow(columnName)) {
      return relationalMeta.getBinaryShadowSize();
    }
    return relationalMeta.getDataTypeTransformer().getDataTypeSize(dataType);
  }

  private void executeCreateTable(
      String tableName, List<Pair<String, DataType>> columns, Statement stmt) throws SQLException {
    // 拼接列信息
    StringBuilder columnDefinitions = new StringBuilder();
    for (Pair<String, DataType> column : columns) {
      String columnName = column.k;
      DataType dataType = column.v;
      if (columnDefinitions.length() > 0) {
        columnDefinitions.append(", ");
      }
      columnDefinitions.append(
          String.format("%s %s", getQuotName(columnName), getEngineType(columnName, dataType)));
    }
    // 创建表语句
    String statement =
        String.format(
            relationalMeta.getCreateTableStatement(),
            getQuotName(tableName),
            getQuotName(KEY_NAME),
            relationalMeta.getDataTypeTransformer().toEngineType(DataType.LONG),
            columnDefinitions,
            getQuotName(KEY_NAME));
    LOGGER.info("[Create] execute create: {}", statement);
    stmt.execute(statement);
  }

  private void createTable(
      int tableIndex,
      String databaseName,
      String tableName,
      List<Pair<String, DataType>> columnList,
      List<Integer> columnIndexList,
      Map<String, Map<String, String>> columnToPhysicalTableMap,
      Statement stmt)
      throws SQLException {
    for (int i = 1; i < columnIndexList.size(); i++) {
      List<Pair<String, DataType>> subColumns =
          columnList.subList(columnIndexList.get(i - 1), columnIndexList.get(i));
      // 拼接物理表名，比如 tableName_1, tableName_2 ...
      String physicalTableName = tableName + TABLE_SUFFIX_DELIMITER + tableIndex;
      subColumns.forEach(
          column -> {
            columnToPhysicalTableMap.get(tableName).put(column.k, physicalTableName);
          });
      executeCreateTable(
          reshapeTableNameBeforeQuery(physicalTableName, databaseName), subColumns, stmt);
      tableIndex++;
    }
  }

  private void alterTableAddColumn(
      String databaseName,
      String tableName,
      int lastTableIndex,
      List<Pair<String, DataType>> columnList,
      List<Integer> columnIndexList,
      Map<String, Map<String, String>> columnToPhysicalTableMap,
      Statement stmt)
      throws SQLException {
    for (int i = 0; i < columnIndexList.get(1); i++) {
      Pair<String, DataType> column = columnList.get(i);
      String columnName = column.k;
      DataType dataType = column.v;
      String lastTableName = tableName + TABLE_SUFFIX_DELIMITER + lastTableIndex;
      columnToPhysicalTableMap.get(tableName).put(columnName, lastTableName);
      // 列不存在，添加列
      String statement =
          String.format(
              relationalMeta.getAlterTableAddColumnStatement(),
              getQuotName(reshapeTableNameBeforeQuery(lastTableName, databaseName)),
              getQuotName(columnName),
              getEngineType(columnName, dataType));
      LOGGER.info("[Alter] execute alter: {}", statement);
      stmt.execute(statement);
    }
    // 剩余的列放在新表中
    if (columnIndexList.size() > 2) {
      int tableIndex = lastTableIndex + 1;
      createTable(
          tableIndex,
          databaseName,
          tableName,
          columnList,
          columnIndexList.subList(1, columnIndexList.size()),
          columnToPhysicalTableMap,
          stmt);
    }
  }

  private void loadStoredColumns(
      String database,
      String table,
      Map<String, String> logicalToPhysical,
      Map<String, String> columnToTable) {
    try {
      boolean hasKey = false;
      for (ColumnField column : getColumns(database, table, "%", false)) {
        if (!table.equals(column.getTableName())) {
          continue;
        }
        if (column.isRowKey()) {
          hasKey = true;
          continue;
        }
        String previous =
            logicalToPhysical.putIfAbsent(column.getLogicalName(), column.getColumnName());
        if (previous != null) {
          throw new IllegalStateException("Ambiguous stored column: " + column.getLogicalName());
        }
        columnToTable.put(column.getColumnName(), table);
      }
      if (!hasKey) {
        throw new IllegalStateException("Missing managed row key in " + table);
      }
    } catch (SQLException e) {
      throw new IllegalStateException("Cannot read physical table columns", e);
    }
  }

  /** 返回逻辑表到列名和物理表的映射，缺少的表和列会先建好。 */
  private Map<String, Map<String, String>> createOrAlterTables(
      Connection conn,
      String databaseName,
      List<String> paths,
      List<Map<String, String>> tagsList,
      List<DataType> dataTypeList,
      Set<Integer> binaryRoutedPaths,
      String[] physicalNames)
      throws SQLException {
    SchemaResolver resolver =
        create ->
            resolveColumns(
                conn,
                databaseName,
                paths,
                tagsList,
                dataTypeList,
                binaryRoutedPaths,
                physicalNames,
                create);
    Map<String, Map<String, String>> resolved = resolver.resolve(false);
    if (resolved != null) {
      return resolved;
    }
    // 其他会话可能同时在建同样的表和列。进程内用锁排队；其他进程抢先建好时本次建表会失败，重新读取后再试
    synchronized (schemaLocks.computeIfAbsent(databaseName, name -> new Object())) {
      for (int attempt = 1; ; attempt++) {
        try {
          return resolver.resolve(true);
        } catch (SQLException | IllegalStateException e) {
          if (attempt == MAX_CREATE_ATTEMPTS) {
            throw e;
          }
          LOGGER.warn("create or alter tables in {} failed, retry: ", databaseName, e);
        }
      }
    }
  }

  private interface SchemaResolver {
    Map<String, Map<String, String>> resolve(boolean create) throws SQLException;
  }

  /** 若 create 为 false，缺少表或列时返回 null，不做任何改动。 */
  private Map<String, Map<String, String>> resolveColumns(
      Connection conn,
      String databseName,
      List<String> paths,
      List<Map<String, String>> tagsList,
      List<DataType> dataTypeList,
      Set<Integer> binaryRoutedPaths,
      String[] physicalNames,
      boolean create)
      throws SQLException {
    // 对每个路径，重构为<tableName, LinkedHashSet<Pair<String, DataType> columns>>的形式
    Map<String, List<Pair<String, DataType>>> tableToColumns = new ConcurrentHashMap<>();
    // 建立已有逻辑表到列名和物理表的映射
    Map<String, Map<String, String>> columnToPhysicalTableMap = new ConcurrentHashMap<>();
    Map<String, Map<String, String>> logicalToPhysical = new ConcurrentHashMap<>();
    Map<String, Set<String>> occupiedNames = new HashMap<>();
    Map<String, Integer> lastTableIndices = new ConcurrentHashMap<>();
    paths
        .parallelStream()
        .map(path -> new RelationSchema(path, quote).getTableName())
        .distinct()
        .forEach(
            logicalTableName -> {
              List<String> tables = getPhysicalTables(databseName, logicalTableName);
              if (tables.isEmpty()) {
                return;
              }
              Map<String, String> names = new ConcurrentHashMap<>();
              Map<String, String> locations = new ConcurrentHashMap<>();
              tables
                  .parallelStream()
                  .forEach(table -> loadStoredColumns(databseName, table, names, locations));
              logicalToPhysical.put(logicalTableName, names);
              columnToPhysicalTableMap.put(logicalTableName, locations);
              // A shard can contain only the row key after dropping its last value column.
              lastTableIndices.put(
                  logicalTableName,
                  tables.stream()
                      .mapToInt(
                          table ->
                              Integer.parseInt(
                                  table.substring(table.lastIndexOf(TABLE_SUFFIX_DELIMITER) + 1)))
                      .max()
                      .getAsInt());
            });

    for (int i = 0; i < paths.size(); i++) {
      String path = paths.get(i);
      Map<String, String> tags = new HashMap<>();
      if (tagsList != null && !tagsList.isEmpty()) {
        tags = tagsList.get(i);
      }
      DataType dataType = dataTypeList.get(i);
      RelationSchema schema = new RelationSchema(path, quote);
      String tableName = schema.getTableName();
      String logicalName = toFullName(schema.getColumnName(), tags);
      Map<String, String> existedColumns =
          columnToPhysicalTableMap.getOrDefault(tableName, Collections.emptyMap());
      Map<String, String> names =
          logicalToPhysical.computeIfAbsent(tableName, k -> new HashMap<>());
      String columnName = names.get(logicalName);
      if (columnName == null) {
        if (!create) {
          return null;
        }
        Set<String> occupied =
            occupiedNames.computeIfAbsent(
                tableName,
                k -> {
                  Set<String> result =
                      foldsColumnCase
                          ? new TreeSet<>(String.CASE_INSENSITIVE_ORDER)
                          : new HashSet<>();
                  result.add(KEY_NAME);
                  result.addAll(existedColumns.keySet());
                  return result;
                });
        columnName = logicalName;
        if (occupied.contains(logicalName)
            || ColumnMappings.isMapped(logicalName)
            || (foldsColumnCase && occupied.contains(BinaryShadowUtils.toShadow(logicalName)))) {
          columnName =
              columnMappings(conn, databseName)
                  .reserve(
                      logicalName,
                      dbStrategy.getDatabasePattern(databseName, false),
                      dbStrategy.getSchemaPattern(databseName, false));
        }
        if (!occupied.add(columnName)) {
          throw new SQLException("Physical column already in use: " + columnName);
        }
        names.put(logicalName, columnName);
        tableToColumns
            .computeIfAbsent(tableName, k -> new ArrayList<>())
            .add(new Pair<>(columnName, dataType));
      }
      physicalNames[i] = columnName;
      String shadowColumnName = BinaryShadowUtils.toShadow(columnName);
      if (binaryRoutedPaths.contains(i) && !existedColumns.containsKey(shadowColumnName)) {
        if (!create) {
          return null;
        }
        tableToColumns
            .computeIfAbsent(tableName, k -> new ArrayList<>())
            .add(new Pair<>(shadowColumnName, DataType.BINARY));
      }
    }
    for (Map.Entry<String, List<Pair<String, DataType>>> entry : tableToColumns.entrySet()) {
      String tableName = entry.getKey();
      List<Pair<String, DataType>> columns = entry.getValue();
      if (columns.isEmpty()) {
        continue; // 如果没有新列需要添加，跳过
      }
      try (Statement stmt = conn.createStatement()) {
        Map<String, String> columnToPhysicalTable = columnToPhysicalTableMap.get(tableName);
        List<Integer> columnIndexList = new ArrayList<>();
        if (columnToPhysicalTable == null) {
          // 没有表，创建表
          // 循环建表，每张表至多max_column_limit列
          int startIndex = 1;
          columnIndexList = splitColumns(0, 0, columns);
          columnToPhysicalTableMap.putIfAbsent(tableName, new HashMap<>());
          createTable(
              startIndex,
              databseName,
              tableName,
              columns,
              columnIndexList,
              columnToPhysicalTableMap,
              stmt);
        } else {
          int lastTableIndex = lastTableIndices.get(tableName);
          String lastTableName = tableName + TABLE_SUFFIX_DELIMITER + lastTableIndex;
          // 最后一个table的列
          List<ColumnField> lastTableColumns = getColumns(databseName, lastTableName, "%", false);
          // 最后一个table的列总大小、列数
          int existedRowSize =
              lastTableColumns.stream()
                  .mapToInt(
                      columnField -> {
                        DataType dataType =
                            relationalMeta
                                .getDataTypeTransformer()
                                .fromEngineType(
                                    columnField.getColumnType(),
                                    columnField.getColumnSize(),
                                    columnField.getDecimalDigits());
                        return getColumnSize(columnField.getColumnName(), dataType);
                      })
                  .sum();
          int existedColumnCount = lastTableColumns.size();
          columnIndexList = splitColumns(existedColumnCount, existedRowSize, columns);
          // 循环添加列，每张表至多max_column_limit列，并且累计列的大小不超过max_single_row_size
          alterTableAddColumn(
              databseName,
              tableName,
              lastTableIndex,
              columns,
              columnIndexList,
              columnToPhysicalTableMap,
              stmt);
        }
      }
    }
    return columnToPhysicalTableMap;
  }

  private Exception insertNonAlignedRowRecords(
      Connection conn, String databaseName, RowDataView data) {
    int batchSize = Math.min(data.getKeySize(), BATCH_SIZE);
    try {
      Statement stmt = conn.createStatement();

      Set<Integer> binaryRoutedPaths = findBinaryRoutedPaths(data);
      checkColumnNames(data.getPaths(), data.getTagsList(), binaryRoutedPaths);

      // 创建表，同时建立逻辑表到列名和物理表的映射
      String[] physicalNames = new String[data.getPathNum()];
      Map<String, Map<String, String>> logicalToPhysicalTableMapForColumn =
          createOrAlterTables(
              conn,
              databaseName,
              data.getPaths(),
              data.getTagsList(),
              data.getDataTypeList(),
              binaryRoutedPaths,
              physicalNames);

      // 插入数据
      Map<String, Pair<String, List<String>>> tableToColumnEntries =
          new HashMap<>(); // <表名, <列名，值列表>>
      Map<String, Map<String, List<Long>>> nullUpdates = new HashMap<>();

      int cnt = 0;
      boolean firstRound = true;
      while (cnt < data.getKeySize()) {
        int size = Math.min(data.getKeySize() - cnt, batchSize);
        Map<String, boolean[]> tableHasData = new HashMap<>(); // 记录每一张表的每一行是否有数据点
        for (int i = cnt; i < cnt + size; i++) {
          BitmapView bitmapView = data.getBitmapView(i);
          int index = 0;
          for (int j = 0; j < data.getPathNum(); j++) {
            String path = data.getPath(j);
            DataType dataType = data.getDataType(j);
            RelationSchema schema = new RelationSchema(path, quote);
            String columnName = physicalNames[j];
            Map<String, String> columnToPhysicalTable =
                logicalToPhysicalTableMapForColumn.get(schema.getTableName());

            // 获取该列应该插入的物理表名
            String physicalTableName = columnToPhysicalTable.get(columnName);
            if (physicalTableName == null) {
              throw new SQLException("physical table name is null");
            }
            String shadowColumnName = BinaryShadowUtils.toShadow(columnName);
            String shadowTableName =
                dataType == DataType.BINARY ? columnToPhysicalTable.get(shadowColumnName) : null;

            boolean hasValue = bitmapView.get(j);
            Object rawValue = null;
            if (hasValue) {
              rawValue = data.getValue(i, index);
              index++;
            }
            boolean toShadow = shadowTableName != null && isBinaryRouted(rawValue);

            appendRowValue(
                tableToColumnEntries,
                tableHasData,
                physicalTableName,
                columnName,
                toShadow ? "null" : toSqlLiteral(rawValue, dataType),
                hasValue && !toShadow,
                i - cnt,
                data.getKey(i),
                size,
                firstRound);
            if (shadowTableName != null) {
              appendRowValue(
                  tableToColumnEntries,
                  tableHasData,
                  shadowTableName,
                  shadowColumnName,
                  toShadow ? toBinaryLiteral((byte[]) rawValue) : "null",
                  toShadow,
                  i - cnt,
                  data.getKey(i),
                  size,
                  firstRound);
              if (hasValue && !shadowTableName.equals(physicalTableName)) {
                addNullUpdate(
                    nullUpdates,
                    toShadow ? physicalTableName : shadowTableName,
                    toShadow ? columnName : shadowColumnName,
                    data.getKey(i));
              }
            }
          }

          firstRound = false;
        }

        // 过滤无效行
        for (Map.Entry<String, boolean[]> entry : tableHasData.entrySet()) {
          String physicalTableName = entry.getKey();
          boolean[] hasData = entry.getValue();
          Pair<String, List<String>> pair = tableToColumnEntries.get(physicalTableName);

          List<String> filteredValues = new ArrayList<>();
          boolean needToInsert = false;
          for (int k = 0; k < hasData.length; k++) {
            if (hasData[k]) {
              filteredValues.add(pair.v.get(k));
              needToInsert = true;
            }
          }

          if (needToInsert) {
            tableToColumnEntries.put(physicalTableName, new Pair<>(pair.k, filteredValues));
          }
        }

        dbStrategy.executeBatchInsert(conn, databaseName, stmt, tableToColumnEntries, quote);
        executeNullUpdates(stmt, databaseName, nullUpdates);
        for (Pair<String, List<String>> columnEntries : tableToColumnEntries.values()) {
          columnEntries.v.clear();
        }

        cnt += size;
      }
      stmt.close();
    } catch (SQLException | IllegalStateException e) {
      LOGGER.error("unexpected error: ", e);
      return e;
    }

    return null;
  }

  private Exception insertNonAlignedColumnRecords(
      Connection conn, String databaseName, ColumnDataView data) {
    int batchSize = Math.min(data.getKeySize(), BATCH_SIZE);
    try {
      Statement stmt = conn.createStatement();

      Set<Integer> binaryRoutedPaths = findBinaryRoutedPaths(data);
      checkColumnNames(data.getPaths(), data.getTagsList(), binaryRoutedPaths);

      // 创建表，同时建立逻辑表到列名和物理表的映射
      String[] physicalNames = new String[data.getPathNum()];
      Map<String, Map<String, String>> logicalToPhysicalTableMapForColumn =
          createOrAlterTables(
              conn,
              databaseName,
              data.getPaths(),
              data.getTagsList(),
              data.getDataTypeList(),
              binaryRoutedPaths,
              physicalNames);

      // 插入数据
      Map<String, Pair<String, List<String>>> tableToColumnEntries =
          new HashMap<>(); // <物理表名, <列名，值列表>>
      Map<String, Map<String, List<Long>>> nullUpdates = new HashMap<>();

      Map<Integer, Integer> pathIndexToBitmapIndex = new HashMap<>();
      int cnt = 0;
      boolean firstRound = true;
      while (cnt < data.getKeySize()) {
        int size = Math.min(data.getKeySize() - cnt, batchSize);
        Map<String, boolean[]> tableHasData = new HashMap<>(); // 记录每一张物理表的每一行是否有数据点

        for (int i = 0; i < data.getPathNum(); i++) {
          String path = data.getPath(i);
          DataType dataType = data.getDataType(i);
          RelationSchema schema = new RelationSchema(path, quote);
          String columnName = physicalNames[i];
          BitmapView bitmapView = data.getBitmapView(i);
          Map<String, String> columnToPhysicalTable =
              logicalToPhysicalTableMapForColumn.get(schema.getTableName());

          // 获取该列应该插入的物理表名
          String physicalTableName = columnToPhysicalTable.get(columnName);
          if (physicalTableName == null) {
            throw new SQLException("physical table name is null");
          }
          String shadowColumnName = BinaryShadowUtils.toShadow(columnName);
          String shadowTableName =
              dataType == DataType.BINARY ? columnToPhysicalTable.get(shadowColumnName) : null;

          int index = pathIndexToBitmapIndex.getOrDefault(i, 0);
          String[] textValues = new String[size];
          boolean[] textHasData = new boolean[size];
          String[] shadowValues = new String[size];
          boolean[] shadowHasData = new boolean[size];
          for (int j = cnt; j < cnt + size; j++) {
            textValues[j - cnt] = "null";
            shadowValues[j - cnt] = "null";
            if (!bitmapView.get(j)) {
              continue;
            }
            Object rawValue = data.getValue(i, index);
            index++;
            boolean toShadow = shadowTableName != null && isBinaryRouted(rawValue);
            if (toShadow) {
              shadowValues[j - cnt] = toBinaryLiteral((byte[]) rawValue);
              shadowHasData[j - cnt] = true;
            } else {
              textValues[j - cnt] = toSqlLiteral(rawValue, dataType);
              textHasData[j - cnt] = true;
            }
            if (shadowTableName != null && !shadowTableName.equals(physicalTableName)) {
              addNullUpdate(
                  nullUpdates,
                  toShadow ? physicalTableName : shadowTableName,
                  toShadow ? columnName : shadowColumnName,
                  data.getKey(j));
            }
          }
          pathIndexToBitmapIndex.put(i, index);

          appendColumnValues(
              tableToColumnEntries,
              tableHasData,
              physicalTableName,
              columnName,
              textValues,
              textHasData,
              data,
              cnt,
              firstRound);
          if (shadowTableName != null) {
            appendColumnValues(
                tableToColumnEntries,
                tableHasData,
                shadowTableName,
                shadowColumnName,
                shadowValues,
                shadowHasData,
                data,
                cnt,
                firstRound);
          }
        }

        // 第二轮过滤无效数据
        for (Map.Entry<String, boolean[]> entry : tableHasData.entrySet()) {
          String physicalTableName = entry.getKey();
          boolean[] hasData = entry.getValue();
          Pair<String, List<String>> pair = tableToColumnEntries.get(physicalTableName);

          List<String> filteredValues = new ArrayList<>();
          boolean needToInsert = false;
          for (int i = 0; i < hasData.length; i++) {
            if (hasData[i]) {
              filteredValues.add(pair.v.get(i));
              needToInsert = true;
            }
          }
          if (needToInsert) {
            tableToColumnEntries.put(physicalTableName, new Pair<>(pair.k, filteredValues));
          }
        }
        dbStrategy.executeBatchInsert(conn, databaseName, stmt, tableToColumnEntries, quote);
        executeNullUpdates(stmt, databaseName, nullUpdates);
        for (Map.Entry<String, Pair<String, List<String>>> entry :
            tableToColumnEntries.entrySet()) {
          entry.getValue().v.clear();
        }

        firstRound = false;
        cnt += size;
      }
      stmt.close();
    } catch (SQLException | IllegalStateException e) {
      LOGGER.error("unexpected error: ", e);
      return e;
    }

    return null;
  }

  /** 判断一个写入值是否要写进影子列：是 BINARY 值且不能当作字符串存。 */
  private static boolean isBinaryRouted(Object rawValue) {
    return rawValue instanceof byte[] && !BinaryValueUtils.isText((byte[]) rawValue);
  }

  /** 扫描本批写入数据，返回含有需要写进影子列的值的列下标；这些列在写入前要确保影子列已经建好。按行组织的数据用这个版本。 */
  private static Set<Integer> findBinaryRoutedPaths(RowDataView data) {
    Set<Integer> result = new HashSet<>();
    for (int i = 0; i < data.getKeySize(); i++) {
      BitmapView bitmapView = data.getBitmapView(i);
      int index = 0;
      for (int j = 0; j < data.getPathNum(); j++) {
        if (!bitmapView.get(j)) {
          continue;
        }
        if (data.getDataType(j) == DataType.BINARY && isBinaryRouted(data.getValue(i, index))) {
          result.add(j);
        }
        index++;
      }
    }
    return result;
  }

  /** 同 {@link #findBinaryRoutedPaths(RowDataView)}，按列组织的数据用这个版本。 */
  private static Set<Integer> findBinaryRoutedPaths(ColumnDataView data) {
    Set<Integer> result = new HashSet<>();
    for (int i = 0; i < data.getPathNum(); i++) {
      if (data.getDataType(i) != DataType.BINARY) {
        continue;
      }
      BitmapView bitmapView = data.getBitmapView(i);
      int index = 0;
      for (int j = 0; j < data.getKeySize(); j++) {
        if (!bitmapView.get(j)) {
          continue;
        }
        if (isBinaryRouted(data.getValue(i, index))) {
          result.add(i);
          break;
        }
        index++;
      }
    }
    return result;
  }

  /**
   * 写入前检查列名，不合法时报错，不写入任何数据：
   *
   * <ul>
   *   <li>用户的列名不能以影子列后缀 $bin 结尾，否则会和影子列混淆；
   *   <li>需要建影子列的列，加上后缀后不能超过数据库的列名长度上限。
   * </ul>
   */
  private void checkColumnNames(
      List<String> paths, List<Map<String, String>> tagsList, Set<Integer> binaryRoutedPaths)
      throws SQLException {
    for (int i = 0; i < paths.size(); i++) {
      Map<String, String> tags =
          tagsList == null || tagsList.isEmpty() ? new HashMap<>() : tagsList.get(i);
      String rawColumnName = new RelationSchema(paths.get(i), quote).getColumnName();
      String columnName = toFullName(rawColumnName, tags);
      if (BinaryShadowUtils.isShadow(rawColumnName) || BinaryShadowUtils.isShadow(columnName)) {
        throw new SQLException(
            String.format(
                "column name of path %s ends with reserved suffix %s",
                paths.get(i), BINARY_SHADOW_SUFFIX));
      }
      if (binaryRoutedPaths.contains(i)
          && BinaryShadowUtils.toShadow(columnName).getBytes(StandardCharsets.UTF_8).length
              > relationalMeta.getMaxIdentifierLength()) {
        throw new SQLException(
            String.format(
                "column name of path %s is too long to store binary values, limit is %d bytes",
                paths.get(i), relationalMeta.getMaxIdentifierLength()));
      }
    }
  }

  /** 把一个写入值转成拼进 INSERT 语句的 SQL 字面量；BINARY 值在这里按字符串处理，写影子列的值用 {@link #toBinaryLiteral}。 */
  private String toSqlLiteral(Object rawValue, DataType dataType) {
    if (rawValue == null) {
      return "null";
    }
    if (dataType == DataType.BINARY) {
      return "'"
          + SqlStringUtils.escapeSqlSingleQuotedLiteral(
              new String((byte[]) rawValue, StandardCharsets.UTF_8),
              relationalMeta.isStringLiteralBackslashEscape())
          + "'";
    }
    return rawValue.toString();
  }

  /** 把字节转成写入影子列用的 SQL 字节字面量，格式由各数据库的配置决定（如 MySQL 为 X'...'）。 */
  private String toBinaryLiteral(byte[] bytes) {
    return String.format(relationalMeta.getBinaryLiteralFormat(), BinaryShadowUtils.toHex(bytes));
  }

  /** 按行写入时，把一列的一个值追加到所属物理表待写入的那一行，同时记录列名和该行是否有非空值。 */
  private static void appendRowValue(
      Map<String, Pair<String, List<String>>> tableToColumnEntries,
      Map<String, boolean[]> tableHasData,
      String physicalTableName,
      String columnName,
      String value,
      boolean hasData,
      int row,
      long key,
      int size,
      boolean firstRound) {
    Pair<String, List<String>> entry = tableToColumnEntries.get(physicalTableName);
    String columnKeys = entry != null ? entry.k : "";
    List<String> columnValues = entry != null ? entry.v : new ArrayList<>();
    if (hasData) {
      tableHasData.computeIfAbsent(physicalTableName, k -> new boolean[size])[row] = true;
    }
    if (firstRound) {
      columnKeys += columnName + ", ";
    }
    if (row < columnValues.size()) {
      columnValues.set(row, columnValues.get(row) + value + ", ");
    } else {
      columnValues.add(key + ", " + value + ", "); // 添加 key 列
    }
    tableToColumnEntries.put(physicalTableName, new Pair<>(columnKeys, columnValues));
  }

  /** 按列写入时，把一列的一批值追加到所属物理表的待写入行，同时记录列名和各行是否有非空值。 */
  private static void appendColumnValues(
      Map<String, Pair<String, List<String>>> tableToColumnEntries,
      Map<String, boolean[]> tableHasData,
      String physicalTableName,
      String columnName,
      String[] values,
      boolean[] hasData,
      ColumnDataView data,
      int cnt,
      boolean firstRound) {
    int size = values.length;
    Pair<String, List<String>> entry = tableToColumnEntries.get(physicalTableName);
    String columnKeys = entry != null ? entry.k : "";
    List<StringBuilder> columnValues =
        entry != null
            ? entry.v.stream().map(StringBuilder::new).collect(Collectors.toList())
            : new ArrayList<>();
    for (int j = 0; j < size; j++) {
      if (hasData[j]) {
        tableHasData.computeIfAbsent(physicalTableName, k -> new boolean[size])[j] = true;
      }
      if (j < columnValues.size()) {
        columnValues.get(j).append(values[j]).append(", ");
      } else {
        columnValues.add(
            new StringBuilder()
                .append(data.getKey(cnt + j))
                .append(", ")
                .append(values[j])
                .append(", "));
      }
    }
    if (firstRound) {
      columnKeys += columnName + ", ";
    }
    tableToColumnEntries.put(
        physicalTableName,
        new Pair<>(
            columnKeys,
            columnValues.stream().map(StringBuilder::toString).collect(Collectors.toList())));
  }

  /** 记录某个物理表某一列在这些 key 上需要被置为 NULL，之后由 {@link #executeNullUpdates} 统一执行。 */
  private static void addNullUpdate(
      Map<String, Map<String, List<Long>>> nullUpdates,
      String physicalTableName,
      String columnName,
      long key) {
    nullUpdates
        .computeIfAbsent(physicalTableName, k -> new HashMap<>())
        .computeIfAbsent(columnName, k -> new ArrayList<>())
        .add(key);
  }

  /**
   * 执行 {@link #addNullUpdate} 记录的置空操作。
   *
   * <p>一个 BINARY 值写进原列时要把影子列清空，反之亦然，否则覆盖写后会留下旧值。两列在同一张物理表时，写入行里直接带上 NULL 即可；不在同一张表时
   * （列太多被拆到了不同的物理表），另一张表不会收到这一行，只能用 UPDATE 单独置空。
   */
  private void executeNullUpdates(
      Statement stmt, String databaseName, Map<String, Map<String, List<Long>>> nullUpdates)
      throws SQLException {
    for (Map.Entry<String, Map<String, List<Long>>> tableEntry : nullUpdates.entrySet()) {
      String tableName =
          getQuotName(reshapeTableNameBeforeQuery(tableEntry.getKey(), databaseName));
      for (Map.Entry<String, List<Long>> columnEntry : tableEntry.getValue().entrySet()) {
        List<Long> keys = columnEntry.getValue();
        for (int start = 0; start < keys.size(); start += 1000) {
          String keyList =
              keys.subList(start, Math.min(start + 1000, keys.size())).stream()
                  .map(String::valueOf)
                  .collect(Collectors.joining(", "));
          String statement =
              String.format(
                  "UPDATE %s SET %s = NULL WHERE %s IN (%s)",
                  tableName, getQuotName(columnEntry.getKey()), getQuotName(KEY_NAME), keyList);
          LOGGER.info("[Insert] execute update: {}", statement);
          stmt.execute(statement);
        }
      }
    }
    nullUpdates.clear();
  }

  private ColumnField findValueColumn(
      String databaseName, String fullColumnName, List<String> physicalTables) throws SQLException {
    ColumnField result = null;
    for (String table : physicalTables) {
      for (ColumnField column : getColumns(databaseName, table, "%", false)) {
        if (column.isRowKey()
            || !table.equals(column.getTableName())
            || !column.getLogicalName().equals(fullColumnName)) {
          continue;
        }
        if (result != null) {
          throw new SQLException("Ambiguous stored column: " + fullColumnName);
        }
        result = column;
      }
    }
    return result;
  }

  /** 获取指定逻辑表的所有物理表 */
  private List<String> getPhysicalTables(String databseName, String logicalTableName) {
    String physicalTable = logicalTableName + TABLE_SUFFIX_DELIMITER + "%";
    List<String> foundTables;
    try {
      foundTables =
          getTables(
              databseName,
              physicalTable.replaceAll(TABLE_SUFFIX_DELIMITER, escape + TABLE_SUFFIX_DELIMITER),
              false);
    } catch (SQLException e) {
      throw new IllegalStateException("Cannot read physical tables", e);
    }
    // 构造 regex
    String regexBase = toRegex(logicalTableName + TABLE_SUFFIX_DELIMITER);
    String tableNameRegex = "^" + regexBase + "([0-9]+)$";
    Pattern pattern = Pattern.compile(tableNameRegex, Pattern.CASE_INSENSITIVE);
    return foundTables.stream()
        .filter(t -> pattern.matcher(t).matches())
        .collect(Collectors.toList());
  }

  private static String toRegex(String input) {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < input.length(); i++) {
      char c = input.charAt(i);
      if (c == '%') {
        sb.append(".*"); // % → 任意字符序列
      } else {
        sb.append(Pattern.quote(String.valueOf(c))); // 其他 → 原样转义
      }
    }
    return sb.toString();
  }

  /** 删除列时把对应的影子列一起加入待删除列表。影子列不存在也没关系，后续查不到它所在的物理表就会跳过。 */
  private static List<Pair<String, String>> withShadowColumns(
      List<Pair<String, String>> deletedPaths) {
    List<Pair<String, String>> result = new ArrayList<>();
    for (Pair<String, String> pair : deletedPaths) {
      result.add(pair);
      result.add(new Pair<>(pair.k, BinaryShadowUtils.toShadow(pair.v)));
    }
    return result;
  }

  private List<Pair<String, String>> determineDeletedPaths(List<String> paths, TagFilter tagFilter)
      throws SQLException {
    try {
      List<Column> columns = getColumns(null, null).toList().blockingGet();
      List<Pair<String, String>> deletedPaths = new ArrayList<>();

      for (Column column : columns) {
        if (column.isDummy()) {
          continue;
        }
        for (String path : paths) {
          if (Pattern.matches(StringUtils.reformatPath(path), column.getPath())) {
            if (tagFilter != null && !TagKVUtils.match(column.getTags(), tagFilter)) {
              continue;
            }
            String fullPath = column.getPath();
            RelationSchema schema = new RelationSchema(fullPath, quote);
            String tableName = schema.getTableName();
            String columnName = toFullName(schema.getColumnName(), column.getTags());
            deletedPaths.add(new Pair<>(tableName, columnName));
            break;
          }
        }
      }
      return deletedPaths;
    } catch (RelationalTaskExecuteFailureException e) {
      throw new SQLException("Cannot resolve value columns for deletion", e);
    }
  }

  private String getQuotName(String name) {
    return SqlStringUtils.wrapWithQuotedContent(name, quote);
  }

  private String getQuotColumnNames(String columnNames) {
    String[] parts = columnNames.split(", ");
    StringBuilder fullColumnNames = new StringBuilder();
    for (String part : parts) {
      fullColumnNames.append(getQuotName(part));
      fullColumnNames.append(", ");
    }
    return fullColumnNames.substring(0, fullColumnNames.length() - 2);
  }

  private String getQuotTableAndColumnNames(String tableName, String columnNames) {
    String[] parts = columnNames.split(", ");
    StringBuilder fullColumnNames = new StringBuilder();
    for (String part : parts) {
      fullColumnNames.append(RelationSchema.getQuoteFullName(tableName, part, quote));
      fullColumnNames.append(" AS ");
      fullColumnNames.append(getQuotName(RelationSchema.getFullName(tableName, part)));
      fullColumnNames.append(", ");
    }
    return fullColumnNames.substring(0, fullColumnNames.length() - 2);
  }

  @Override
  public void release() throws PhysicalException {
    dbStrategy.release();
  }

  private boolean isSumResultDouble(Expression expr, List<Column> columns) {
    Map<String, DataType> columnTypeMap = new HashMap<>();
    for (Column column : columns) {
      columnTypeMap.put(splitFullName(column.getPath()).k, column.getDataType());
    }
    boolean[] isDouble = {false};
    expr.accept(
        new ExpressionVisitor() {
          @Override
          public void visit(BaseExpression expression) {
            String path = expression.getColumnName();
            if (!relationalMeta.isSupportCreateDatabase() && path.startsWith(DATABASE_PREFIX)) {
              int firstSeparatorIndex = path.indexOf(DOT);
              path = path.substring(firstSeparatorIndex + 1);
            }
            if (columnTypeMap.containsKey(path)) {
              isDouble[0] |= columnTypeMap.get(path) == DataType.DOUBLE;
            }
          }

          @Override
          public void visit(BinaryExpression expression) {
            isDouble[0] |=
                expression.getOp() == cn.edu.tsinghua.iginx.engine.shared.expr.Operator.DIV;
          }

          @Override
          public void visit(BracketExpression expression) {}

          @Override
          public void visit(ConstantExpression expression) {
            isDouble[0] |=
                expression.getValue() instanceof Double || expression.getValue() instanceof Float;
          }

          @Override
          public void visit(FromValueExpression expression) {}

          @Override
          public void visit(FuncExpression expression) {}

          @Override
          public void visit(MultipleExpression expression) {
            isDouble[0] |=
                expression.getOps().stream()
                    .anyMatch(op -> op == cn.edu.tsinghua.iginx.engine.shared.expr.Operator.DIV);
          }

          @Override
          public void visit(UnaryExpression expression) {}

          @Override
          public void visit(CaseWhenExpression expression) {}

          @Override
          public void visit(KeyExpression expression) {}

          @Override
          public void visit(SequenceExpression expression) {}
        });

    return isDouble[0];
  }

  private void cutExprDatabaseNameForDummy(Expression expr) {
    expr.accept(
        new ExpressionVisitor() {
          @Override
          public void visit(BaseExpression expression) {
            expression.setPathName(expression.getColumnName().split("\\.")[1]);
          }

          @Override
          public void visit(BinaryExpression expression) {}

          @Override
          public void visit(BracketExpression expression) {}

          @Override
          public void visit(ConstantExpression expression) {}

          @Override
          public void visit(FromValueExpression expression) {}

          @Override
          public void visit(FuncExpression expression) {}

          @Override
          public void visit(MultipleExpression expression) {}

          @Override
          public void visit(UnaryExpression expression) {}

          @Override
          public void visit(CaseWhenExpression expression) {}

          @Override
          public void visit(KeyExpression expression) {}

          @Override
          public void visit(SequenceExpression expression) {}
        });
  }

  /**
   * 获取替换了*和tag kv的expression
   *
   * @return
   */
  private List<Expression> expandExpression(Expression expression, List<String> fullColumnNames) {
    Queue<Expression> queue = new LinkedList<>();
    List<Expression> result = new ArrayList<>();
    queue.add(expression);
    while (!queue.isEmpty()) {
      Expression expr = queue.poll();
      BaseExpression[] be = {null};
      List<String> matchesColumns = new ArrayList<>();
      expr.accept(
          new ExpressionVisitor() {
            @Override
            public void visit(BaseExpression expression) {
              if (be[0] != null) return;
              if (expression.getColumnName().contains("*")) {
                be[0] = expression;
              }
              String pattern = StringUtils.reformatPath(expression.getColumnName());
              for (String fullColumnName : fullColumnNames) {
                String columnNameWithoutTag = splitFullName(fullColumnName).k;
                if (Pattern.matches(pattern, columnNameWithoutTag)) {
                  matchesColumns.add(fullColumnName);
                }
              }
              if (matchesColumns.size() > 1) {
                be[0] = expression;
              } else {
                matchesColumns.clear();
              }
            }

            @Override
            public void visit(BinaryExpression expression) {}

            @Override
            public void visit(BracketExpression expression) {}

            @Override
            public void visit(ConstantExpression expression) {}

            @Override
            public void visit(FromValueExpression expression) {}

            @Override
            public void visit(FuncExpression expression) {}

            @Override
            public void visit(MultipleExpression expression) {}

            @Override
            public void visit(UnaryExpression expression) {}

            @Override
            public void visit(CaseWhenExpression expression) {}

            @Override
            public void visit(KeyExpression expression) {}

            @Override
            public void visit(SequenceExpression expression) {}
          });

      if (be[0] == null) {
        result.add(expr);
        continue;
      }
      for (String columnName : matchesColumns) {
        be[0].setPathName(columnName);
        queue.add(ExprUtils.copy(expr));
      }
    }

    return result;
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
}
