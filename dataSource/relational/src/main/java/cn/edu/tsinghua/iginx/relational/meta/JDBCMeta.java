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
package cn.edu.tsinghua.iginx.relational.meta;

import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.relational.datatype.transformer.IDataTypeTransformer;
import cn.edu.tsinghua.iginx.relational.datatype.transformer.JDBCDataTypeTransformer;
import cn.edu.tsinghua.iginx.relational.datatype.transformer.OracleDataTypeTransformer;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;

public class JDBCMeta extends AbstractRelationalMeta {
  private final char quote;
  private final String defaultDatabaseName;

  private final String driverClass;

  private final IDataTypeTransformer dataTypeTransformer;

  private final String avgCastExpressionBase;

  private final String avgCastExpressionDefault;

  private final boolean boundaryQueryUseDbConnection;

  private final String boundaryQueryCatalogColumn;

  private final String boundaryQuerySchemaColumn;

  private final List<String> systemDatabaseName;

  private final List<String> databaseCreatePrivileges;

  private final String queryUserPrivilegesStatement;

  private final String databaseQuerySql;

  private final String dummyDatabaseQuerySql;

  private boolean supportCreateDatabase;

  private final String databaseDropStatement;

  private final String databaseCreateStatement;

  private final String createTableStatement;

  private final String dropTableStatement;

  private final String alterTableAddColumnStatement;

  private final String alterTableDropColumnStatement;

  private final String queryTableStatement;

  private final String queryTableWithoutKeyStatement;

  private final String insertTableStatement;

  private final String updateTableStatement;

  private final String deleteTableStatement;

  private final boolean needQuote;

  private final String schemaPattern;

  private final String upsertStatement;

  private final String upsertConflictStatement;

  private final boolean isSupportFullJoin;

  private final String regexp;

  private final String notRegex;

  private final boolean supportBooleanType;

  private final boolean jdbcSupportBackslash;

  private final boolean jdbcSupportGetTableNameFromResultSet;

  private final boolean supportBoundaryQuery;

  private final int maxColumnNumLimit;

  private final int maxSingleRowSizeLimit;

  private final boolean jdbcStrictPathEscape;

  private final boolean stringLiteralBackslashEscape;

  private final String binaryShadowType;

  private final int binaryShadowSize;

  private final String binaryLiteralFormat;

  private final int maxIdentifierLength;

  public JDBCMeta(StorageEngineMeta meta, Properties properties) {
    super(meta);
    quote = properties.getProperty("quote").charAt(0);
    driverClass = properties.getProperty("driver_class");
    defaultDatabaseName = properties.getProperty("default_database");
    if (meta.getExtraParams().get("engine").equalsIgnoreCase("oracle")) {
      OracleDataTypeTransformer.init(properties);
      dataTypeTransformer = OracleDataTypeTransformer.getInstance();
    } else {
      dataTypeTransformer = new JDBCDataTypeTransformer(properties);
    }

    // 所有默认值现在由 default-meta.properties 提供，不再在代码中设置默认值
    avgCastExpressionBase = properties.getProperty("avg_cast_expression_base").trim();
    avgCastExpressionDefault = properties.getProperty("avg_cast_expression_default").trim();
    boundaryQueryUseDbConnection =
        Boolean.parseBoolean(properties.getProperty("boundary_query_use_db_connection"));

    boundaryQueryCatalogColumn = properties.getProperty("boundary_query_catalog_column").trim();
    boundaryQuerySchemaColumn = properties.getProperty("boundary_query_schema_column").trim();
    systemDatabaseName = Arrays.asList(properties.getProperty("system_databases").split(","));
    databaseCreatePrivileges =
        Arrays.asList(properties.getProperty("database_create_privileges").split(","));
    queryUserPrivilegesStatement = properties.getProperty("query_user_privilege_statement");
    databaseQuerySql = properties.getProperty("database_query_sql");
    // dummy_database_query_sql 如果为空，回退到 database_query_sql（向后兼容）
    String dummyQuery = properties.getProperty("dummy_database_query_sql");
    dummyDatabaseQuerySql =
        (dummyQuery != null && !dummyQuery.trim().isEmpty()) ? dummyQuery : databaseQuerySql;
    supportCreateDatabase = Boolean.parseBoolean(properties.getProperty("support_create_database"));
    databaseDropStatement = properties.getProperty("drop_database_statement");
    databaseCreateStatement = properties.getProperty("create_database_statement");
    createTableStatement = properties.getProperty("create_table_statement");
    dropTableStatement = properties.getProperty("drop_table_statement");
    alterTableAddColumnStatement = properties.getProperty("alter_table_add_column_statement");
    alterTableDropColumnStatement = properties.getProperty("alter_table_drop_column_statement");
    queryTableStatement = properties.getProperty("query_table_statement");
    queryTableWithoutKeyStatement = properties.getProperty("query_table_without_key_statement");
    insertTableStatement = properties.getProperty("insert_table_statement");
    updateTableStatement = properties.getProperty("update_table_statement");
    deleteTableStatement = properties.getProperty("delete_table_statement");
    needQuote = Boolean.parseBoolean(properties.getProperty("jdbc_need_quote"));
    schemaPattern = properties.getProperty("schema_pattern");
    upsertStatement = properties.getProperty("upsert_statement");
    upsertConflictStatement = properties.getProperty("upsert_conflict_statement");
    isSupportFullJoin = Boolean.parseBoolean(properties.getProperty("is_support_full_join"));
    regexp = properties.getProperty("regex_like_expression");
    notRegex = properties.getProperty("not_regex_like_expression");
    supportBooleanType = Boolean.parseBoolean(properties.getProperty("support_boolean_type"));
    jdbcSupportBackslash =
        Boolean.parseBoolean(properties.getProperty("jdbc_support_special_char"));
    this.jdbcSupportGetTableNameFromResultSet =
        Boolean.parseBoolean(properties.getProperty("jdbc_support_get_table_name_from_result_set"));
    supportBoundaryQuery = Boolean.parseBoolean(properties.getProperty("support_boundary_query"));
    maxColumnNumLimit = Integer.parseInt(properties.getProperty("max_column_num_limit"));
    maxSingleRowSizeLimit = Integer.parseInt(properties.getProperty("max_single_row_size_limit"));
    jdbcStrictPathEscape = Boolean.parseBoolean(properties.getProperty("jdbc_strict_path_escape"));
    stringLiteralBackslashEscape =
        Boolean.parseBoolean(properties.getProperty("string_literal_backslash_escape"));
    binaryShadowType = properties.getProperty("IGinX-BINARY_SHADOW").trim();
    binaryShadowSize = Integer.parseInt(properties.getProperty("IGinX-BINARY_SHADOW.size").trim());
    binaryLiteralFormat = properties.getProperty("binary_literal_format").trim();
    maxIdentifierLength = Integer.parseInt(properties.getProperty("max_identifier_length").trim());
  }

  @Override
  public char getQuote() {
    return quote;
  }

  @Override
  public String getDefaultDatabaseName() {
    return defaultDatabaseName;
  }

  @Override
  public String getDriverClass() {
    return driverClass;
  }

  @Override
  public IDataTypeTransformer getDataTypeTransformer() {
    return dataTypeTransformer;
  }

  @Override
  public String getAvgCastExpressionBase() {
    return avgCastExpressionBase;
  }

  @Override
  public String getAvgCastExpressionDefault() {
    return avgCastExpressionDefault;
  }

  @Override
  public boolean isBoundaryQueryUseDbConnection() {
    return boundaryQueryUseDbConnection;
  }

  @Override
  public String getBoundaryQueryCatalogColumn() {
    return boundaryQueryCatalogColumn;
  }

  @Override
  public String getBoundaryQuerySchemaColumn() {
    return boundaryQuerySchemaColumn;
  }

  @Override
  public List<String> getSystemDatabaseName() {
    return systemDatabaseName;
  }

  @Override
  public List<String> getDatabaseCreatePrivileges() {
    return databaseCreatePrivileges;
  }

  @Override
  public String getQueryUserPrivilegesStatement() {
    return queryUserPrivilegesStatement;
  }

  @Override
  public String getDatabaseQuerySql() {
    return databaseQuerySql;
  }

  @Override
  public String getDummyDatabaseQuerySql() {
    return dummyDatabaseQuerySql;
  }

  @Override
  public boolean isSupportCreateDatabase() {
    return supportCreateDatabase;
  }

  @Override
  public String getDropDatabaseStatement() {
    return databaseDropStatement;
  }

  @Override
  public String getCreateDatabaseStatement() {
    return databaseCreateStatement;
  }

  @Override
  public String getCreateTableStatement() {
    return createTableStatement;
  }

  @Override
  public String getDropTableStatement() {
    return dropTableStatement;
  }

  @Override
  public String getAlterTableDropColumnStatement() {
    return alterTableDropColumnStatement;
  }

  @Override
  public String getAlterTableAddColumnStatement() {
    return alterTableAddColumnStatement;
  }

  @Override
  public String getQueryTableStatement() {
    return queryTableStatement;
  }

  @Override
  public String getQueryTableWithoutKeyStatement() {
    return queryTableWithoutKeyStatement;
  }

  @Override
  public String getInsertTableStatement() {
    return insertTableStatement;
  }

  @Override
  public String getUpdateTableStatement() {
    return updateTableStatement;
  }

  @Override
  public String getDeleteTableStatement() {
    return deleteTableStatement;
  }

  @Override
  public boolean jdbcNeedQuote() {
    return needQuote;
  }

  @Override
  public String getSchemaPattern() {
    return schemaPattern;
  }

  @Override
  public String getUpsertStatement() {
    return upsertStatement;
  }

  @Override
  public String getUpsertConflictStatement() {
    return upsertConflictStatement;
  }

  @Override
  public boolean isSupportFullJoin() {
    return isSupportFullJoin;
  }

  @Override
  public String getRegexp() {
    return regexp;
  }

  @Override
  public String getNotRegexp() {
    return notRegex;
  }

  @Override
  public boolean isSupportBooleanType() {
    return supportBooleanType;
  }

  @Override
  public boolean jdbcSupportSpecialChar() {
    return jdbcSupportBackslash;
  }

  @Override
  public boolean jdbcSupportGetTableNameFromResultSet() {
    return jdbcSupportGetTableNameFromResultSet;
  }

  public StorageEngineMeta getStorageEngineMeta() {
    return meta;
  }

  @Override
  public boolean isSupportBoundaryQuery() {
    return supportBoundaryQuery;
  }

  @Override
  public void setSupportCreateDatabase(boolean supportCreateDatabase) {
    this.supportCreateDatabase = supportCreateDatabase;
  }

  @Override
  public int getMaxColumnNumLimit() {
    return maxColumnNumLimit;
  }

  @Override
  public int getMaxSingleRowSizeLimit() {
    return maxSingleRowSizeLimit;
  }

  @Override
  public boolean isJdbcStrictPathEscape() {
    return jdbcStrictPathEscape;
  }

  @Override
  public boolean isStringLiteralBackslashEscape() {
    return stringLiteralBackslashEscape;
  }

  @Override
  public String getBinaryShadowType() {
    return binaryShadowType;
  }

  @Override
  public int getBinaryShadowSize() {
    return binaryShadowSize;
  }

  @Override
  public String getBinaryLiteralFormat() {
    return binaryLiteralFormat;
  }

  @Override
  public int getMaxIdentifierLength() {
    return maxIdentifierLength;
  }
}
