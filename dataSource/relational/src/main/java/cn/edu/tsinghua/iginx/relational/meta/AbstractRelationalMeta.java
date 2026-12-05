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

import static cn.edu.tsinghua.iginx.relational.tools.Constants.KEY_NAME;

import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.relational.datatype.transformer.IDataTypeTransformer;
import java.util.List;

public abstract class AbstractRelationalMeta {

  protected StorageEngineMeta meta;

  public AbstractRelationalMeta(StorageEngineMeta meta) {
    this.meta = meta;
  }

  /**
   * 获取ENGINE的默认数据库名称
   *
   * @return ENGINE的默认数据库名称
   */
  public abstract String getDefaultDatabaseName();

  /**
   * 获取ENGINE的驱动类
   *
   * @return ENGINE的驱动类
   */
  public abstract String getDriverClass();

  /**
   * 获取ENGINE的数据类型转换器
   *
   * @return ENGINE的数据类型转换器
   */
  public abstract IDataTypeTransformer getDataTypeTransformer();

  public abstract String getAvgCastExpressionBase();

  public abstract String getAvgCastExpressionDefault();

  public abstract boolean isBoundaryQueryUseDbConnection();

  public abstract String getBoundaryQueryCatalogColumn();

  public abstract String getBoundaryQuerySchemaColumn();

  /**
   * 获取系统数据库名称，用于忽略，如pg的template0,template1
   *
   * @return 系统数据库名称
   */
  public abstract List<String> getSystemDatabaseName();

  /**
   * 获取数据库创建权限
   *
   * @return 数据库创建权限
   */
  public abstract List<String> getDatabaseCreatePrivileges();

  /**
   * 获取数据库创建权限查询SQL
   *
   * @return 数据库创建权限查询SQL
   */
  public abstract String getQueryUserPrivilegesStatement();

  /**
   * 获取数据库列表查询SQL
   *
   * @return 数据库列表查询SQL
   */
  public abstract String getDatabaseQuerySql();

  public abstract String getDummyDatabaseQuerySql();

  /**
   * 获取引号，在SQL中，不同的数据库引号不同，PG是双引号，MYSQL是反引号
   *
   * @return 引号
   */
  public abstract char getQuote();

  /**
   * 获取通过concat生成key的query的SQL语句
   *
   * @return 通过concat生成key的query的SQL语句
   */
  public String getConcatQueryStatement() {
    return "SELECT %s AS " + getQuote() + KEY_NAME + getQuote() + ", %s FROM %s %s ORDER BY %s";
  }

  public abstract String getCreateTableStatement();

  public abstract String getDropTableStatement();

  public abstract boolean isSupportCreateDatabase();

  public abstract String getDropDatabaseStatement();

  public abstract String getCreateDatabaseStatement();

  public abstract String getAlterTableAddColumnStatement();

  public abstract String getAlterTableDropColumnStatement();

  public abstract String getQueryTableStatement();

  public abstract String getQueryTableWithoutKeyStatement();

  public abstract String getInsertTableStatement();

  public abstract String getUpdateTableStatement();

  public abstract String getDeleteTableStatement();

  /**
   * 在使用JDBC时元数据查询时，是否需要引号
   *
   * @return 是否需要引号
   */
  public abstract boolean jdbcNeedQuote();

  /**
   * 获取数据源在使用JDBC获取元数据时的schemaPattern
   *
   * @return schemaPattern
   */
  public abstract String getSchemaPattern();

  /**
   * 获取upsert中间那段SQL语句
   *
   * @return 获取upsert中间那段SQL语句
   */
  public abstract String getUpsertStatement();

  /**
   * 获取upsert冲突后段SQL语句格式
   *
   * @return 获取upsert冲突后段SQL语句格式
   */
  public abstract String getUpsertConflictStatement();

  /** 是否支持Full Join */
  public abstract boolean isSupportFullJoin();

  /**
   * 获取正则表达式的操作符
   *
   * @return 正则表达式的操作符
   */
  public abstract String getRegexp();

  /**
   * 获取不匹配正则表达式的操作符
   *
   * @return 不匹配正则表达式的操作符
   */
  public abstract String getNotRegexp();

  public abstract boolean isSupportBooleanType();

  /** jdbc获取元数据是否支持反斜杠的识别 */
  public abstract boolean jdbcSupportSpecialChar();

  public abstract boolean jdbcSupportGetTableNameFromResultSet();

  public abstract boolean isSupportBoundaryQuery();

  /** 设置是否支持创建数据库 */
  public void setSupportCreateDatabase(boolean supportCreateDatabase) {}

  /** 获取单表的最大列数 */
  public abstract int getMaxColumnNumLimit();

  /** 获取单行的最大字节数 */
  public abstract int getMaxSingleRowSizeLimit();

  public abstract boolean isJdbcStrictPathEscape();

  /**
   * 字符串字面量中是否将反斜杠视为转义字符。为 true 时（如 MySQL）生成字面量需先转义 \ 再转义引号； 为 false 时（如 PostgreSQL 标准）仅通过引号加倍转义。
   */
  public abstract boolean isStringLiteralBackslashEscape();

  /** 影子列（存 BINARY 列中二进制值的列）在该数据库中使用的列类型，如 PostgreSQL 的 BYTEA、MySQL 的 LONGBLOB。 */
  public abstract String getBinaryShadowType();

  /** 影子列在一行中按多少字节计算，用于判断一张表是否放得下（超过单行大小上限时把列放到新的物理表）。 */
  public abstract int getBinaryShadowSize();

  /** 在 SQL 中写字节常量的格式，%s 处填十六进制串，如 MySQL 为 {@code X'%s'}。 */
  public abstract String getBinaryLiteralFormat();

  /** 该数据库列名的最大长度（按 UTF-8 字节数计），用于检查加上 $bin 后缀的影子列名是否超长。 */
  public abstract int getMaxIdentifierLength();
}
