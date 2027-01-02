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
package cn.edu.tsinghua.iginx.sql.statement.select;

import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.sql.statement.DataStatement;
import cn.edu.tsinghua.iginx.sql.statement.StatementType;
import cn.edu.tsinghua.iginx.sql.statement.select.subclause.KeyClause;
import cn.edu.tsinghua.iginx.sql.statement.select.subclause.LimitClause;
import cn.edu.tsinghua.iginx.sql.statement.select.subclause.OrderByClause;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

public abstract class SelectStatement extends DataStatement {

  public static int markJoinCount = 0;
  public static int caseWhenCount = 0;
  public static int sequenceCount = 0;
  protected SelectStatementType selectStatementType;
  protected boolean needLogicalExplain = false;
  protected boolean needPhysicalExplain = false;
  protected final boolean isSubQuery;
  private List<CommonTableExpression> cteList;
  private boolean retainAllNullColumns;

  protected List<String> freeVariables;

  protected LimitClause limitClause;

  protected OrderByClause orderByClause;

  /** ORDER BY and LIMIT after the brackets around a query that has its own ones. */
  private final List<OuterClauses> outerClauses = new ArrayList<>();

  public SelectStatement(boolean isSubQuery) {
    this.statementType = StatementType.SELECT;
    this.orderByClause = new OrderByClause();
    this.limitClause = new LimitClause();
    this.isSubQuery = isSubQuery;
    this.cteList = Collections.emptyList();
  }

  public SelectStatementType getSelectType() {
    return selectStatementType;
  }

  public boolean isNeedLogicalExplain() {
    return needLogicalExplain;
  }

  public void setNeedLogicalExplain(boolean needLogicalExplain) {
    this.needLogicalExplain = needLogicalExplain;
  }

  public boolean isNeedPhysicalExplain() {
    return needPhysicalExplain;
  }

  public void setNeedPhysicalExplain(boolean needPhysicalExplain) {
    this.needPhysicalExplain = needPhysicalExplain;
  }

  /** Whether the result keeps the selected columns that have no value in any row. */
  public boolean isRetainAllNullColumns() {
    return retainAllNullColumns;
  }

  public void setRetainAllNullColumns(boolean retainAllNullColumns) {
    this.retainAllNullColumns = retainAllNullColumns;
  }

  public boolean isSubQuery() {
    return isSubQuery;
  }

  public abstract List<Expression> getExpressions();

  public abstract Set<String> getPathSet();

  public abstract UnarySelectStatement getFirstUnarySelectStatement();

  public String getOriginPath(String path) {
    return null;
  }

  public List<Expression> getOrderByExpressions() {
    return orderByClause.getOrderByExpressions();
  }

  public void setOrderByExpr(Expression orderByExpr) {
    getLastOrderByClause().setOrderByExpr(orderByExpr);
  }

  public List<Boolean> getAscendingList() {
    return orderByClause.getAscendingList();
  }

  public void setAscending(boolean ascending) {
    getLastOrderByClause().setAscendingList(ascending);
  }

  public long getLimit() {
    return limitClause.getLimit();
  }

  public void setLimit(int limit) {
    getLastLimitClause().setLimit(limit);
  }

  public long getOffset() {
    return limitClause.getOffset();
  }

  public void setOffset(int offset) {
    getLastLimitClause().setOffset(offset);
  }

  public boolean hasLimit() {
    return getLimit() != Integer.MAX_VALUE || getOffset() != 0;
  }

  /** Add the clauses after the brackets instead of changing those inside of them. */
  public void closeBrackets() {
    if (!getOrderByExpressions().isEmpty() || hasLimit()) {
      outerClauses.add(new OuterClauses());
    }
  }

  public List<OuterClauses> getOuterClauses() {
    return outerClauses;
  }

  /** Whether ORDER BY works on the columns of the result instead of those of the sources. */
  public boolean isResultSorted() {
    return !outerClauses.isEmpty();
  }

  private OrderByClause getLastOrderByClause() {
    return outerClauses.isEmpty()
        ? orderByClause
        : outerClauses.get(outerClauses.size() - 1).orderByClause;
  }

  private LimitClause getLastLimitClause() {
    return outerClauses.isEmpty()
        ? limitClause
        : outerClauses.get(outerClauses.size() - 1).limitClause;
  }

  public List<CommonTableExpression> getCteList() {
    return cteList;
  }

  public void setCteList(List<CommonTableExpression> cteList) {
    this.cteList = cteList;
  }

  public List<String> getFreeVariables() {
    return freeVariables;
  }

  public abstract List<String> calculatePrefixSet();

  public abstract void initFreeVariables();

  /** The names that the columns of this query start with, one for every source that has a name. */
  public abstract Set<String> getSourceNames();

  public abstract boolean isSimpleQuery();

  /** Whether every row of the result has a row key. */
  public abstract boolean hasRowKey();

  /** Whether the row key is a part of the result where the query names it. */
  public abstract boolean showsKey();

  /**
   * Let the result contain the row key that the query names as an ordinary column.
   *
   * @param names provides the names of these columns
   */
  public abstract void convertKeys(Supplier<String> names);

  /** Say what the query around this subquery reads of its result. */
  public abstract void setResultUse(KeyClause.ResultUse resultUse);

  /** Let rows without any selected value be a part of the result, because it is compared. */
  public abstract void retainNullRows();

  public static class OuterClauses {

    private final OrderByClause orderByClause = new OrderByClause();

    private final LimitClause limitClause = new LimitClause();

    public OrderByClause getOrderByClause() {
      return orderByClause;
    }

    public LimitClause getLimitClause() {
      return limitClause;
    }
  }

  public enum SelectStatementType {
    UNARY,
    BINARY
  }
}
