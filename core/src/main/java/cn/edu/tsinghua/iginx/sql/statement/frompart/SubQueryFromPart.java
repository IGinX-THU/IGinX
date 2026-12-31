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
package cn.edu.tsinghua.iginx.sql.statement.frompart;

import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.sql.statement.frompart.join.JoinCondition;
import cn.edu.tsinghua.iginx.sql.statement.select.BinarySelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.SelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.SubQueryAlias;
import cn.edu.tsinghua.iginx.sql.statement.select.UnarySelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.UnnamedColumns;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class SubQueryFromPart implements FromPart {

  private final SelectStatement subQuery;
  private final List<String> patterns;
  private JoinCondition joinCondition;
  private final String alias;
  private final SubQueryAlias columnNames;
  private final UnnamedColumns unnamedColumns;

  public SubQueryFromPart(SelectStatement subQuery) {
    this(subQuery, "");
  }

  public SubQueryFromPart(SelectStatement subQuery, String alias) {
    this(subQuery, null, alias, Collections.emptySet());
  }

  /**
   * A subquery without a name.
   *
   * @param sharedAliases the aliases of its columns that need the name of their source
   */
  public SubQueryFromPart(SelectStatement subQuery, Set<String> sharedAliases) {
    this(subQuery, null, "", sharedAliases);
  }

  public SubQueryFromPart(SelectStatement subQuery, JoinCondition joinCondition) {
    this(subQuery, joinCondition, "", Collections.emptySet());
  }

  private SubQueryFromPart(
      SelectStatement subQuery,
      JoinCondition joinCondition,
      String alias,
      Set<String> sharedAliases) {
    this.subQuery = subQuery;
    this.joinCondition = joinCondition;
    this.alias = alias;
    if (hasAlias()) {
      this.columnNames = new SubQueryAlias(alias, subQuery);
      this.unnamedColumns = null;
      this.patterns = new ArrayList<>();
      this.patterns.add(alias + Constants.ALL_PATH_SUFFIX);
      if (subQuery.getFirstUnarySelectStatement().hasDownsample()) {
        // The bounds of a window never get the alias.
        this.patterns.add(Constants.WINDOW_START_COL);
        this.patterns.add(Constants.WINDOW_END_COL);
      }
    } else {
      this.columnNames = null;
      this.unnamedColumns = new UnnamedColumns(subQuery, sharedAliases);
      this.patterns = unnamedColumns.getNames(subQuery.calculatePrefixSet());
    }
  }

  @Override
  public FromPartType getType() {
    return FromPartType.SubQuery;
  }

  @Override
  public List<Pair<String, String>> getAliasList() {
    return hasAlias() ? columnNames.getAliasList() : unnamedColumns.getAliasList();
  }

  @Override
  public boolean hasAlias() {
    return alias != null && !alias.isEmpty();
  }

  @Override
  public boolean isRenamed() {
    return !getAliasList().isEmpty();
  }

  /** The names of the columns if the subquery has no name, or else null. */
  public UnnamedColumns getUnnamedColumns() {
    return unnamedColumns;
  }

  @Override
  public boolean hasRowKey() {
    return subQuery.hasRowKey();
  }

  @Override
  public boolean hasSinglePrefix() {
    if (!subQuery.isSimpleQuery()) {
      return false;
    }

    if (hasAlias()) {
      return true;
    }

    SelectStatement s = subQuery;
    while (s.getSelectType().equals(SelectStatement.SelectStatementType.BINARY)) {
      s = ((BinarySelectStatement) s).getLeftQuery();
    }

    if (((UnarySelectStatement) s).getFromParts().size() > 1) {
      return false;
    }
    return ((UnarySelectStatement) s).getFromPart(0).hasSinglePrefix();
  }

  @Override
  public List<String> getPatterns() {
    return patterns;
  }

  @Override
  public String getOriginPrefix() {
    return "";
  }

  @Override
  public String getPrefix() {
    if (hasAlias()) {
      return alias;
    }
    if (unnamedColumns.getSharedSource() != null) {
      return unnamedColumns.getSharedSource();
    }
    // 如果子查询没有一个公共的前缀，返回null
    if (hasSinglePrefix()) {
      for (String pattern : patterns) {
        if (pattern.endsWith(Constants.ALL_PATH_SUFFIX)) {
          return pattern.substring(0, pattern.length() - 2);
        }
      }
    }
    return null;
  }

  @Override
  public JoinCondition getJoinCondition() {
    return joinCondition;
  }

  @Override
  public void setJoinCondition(JoinCondition joinCondition) {
    this.joinCondition = joinCondition;
  }

  public SelectStatement getSubQuery() {
    return subQuery;
  }

  @Override
  public List<String> getFreeVariables() {
    return subQuery.getFreeVariables();
  }

  @Override
  public void checkColumn(String path) {
    if (hasAlias()) {
      columnNames.check(alias, path);
    }
  }

  @Override
  public Map<String, String> getReferences() {
    return hasAlias() ? columnNames.getReferences() : Collections.emptyMap();
  }
}
