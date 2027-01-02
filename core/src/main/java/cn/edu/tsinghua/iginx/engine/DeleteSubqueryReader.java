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
package cn.edu.tsinghua.iginx.engine;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.ExprUtils;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.Result;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.exception.StatementExecutionException;
import cn.edu.tsinghua.iginx.engine.shared.exception.UncheckedExecutionException;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.sql.IginXSqlVisitor;
import cn.edu.tsinghua.iginx.sql.SqlParser.PredicateWithSubqueryContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SubqueryContext;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.statement.ShowColumnsStatement;
import cn.edu.tsinghua.iginx.sql.statement.Statement;
import cn.edu.tsinghua.iginx.sql.statement.select.BinarySelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.SelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.UnarySelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.subclause.KeyClause;
import cn.edu.tsinghua.iginx.utils.DataTypeUtils;
import cn.edu.tsinghua.iginx.utils.RpcUtils;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Reads the subqueries in the condition of a DELETE statement. */
final class DeleteSubqueryReader {

  interface Executor {
    void process(RequestContext ctx) throws StatementExecutionException, PhysicalException;
  }

  private interface RowReader<T> {
    T read(RowStream rows) throws PhysicalException;
  }

  private static final String NOT_ONE_COLUMN =
      "DELETE subquery requires exactly one explicit column.";

  private final RequestContext ctx;

  private final Executor executor;

  DeleteSubqueryReader(RequestContext ctx, Executor executor) {
    this.ctx = ctx;
    this.executor = executor;
  }

  /**
   * Read the only column of a subquery of DELETE, or some value if EXISTS finds a row. What merely
   * makes the result of a query smaller is an error here: it could delete the wrong rows.
   */
  List<Object> read(SubqueryContext subquery) {
    Map<UnarySelectStatement, Set<String>> storedColumns = new LinkedHashMap<>();
    SelectStatement select = IginXSqlVisitor.parseIndependentSubQuery(subquery, storedColumns);
    select.setRetainAllNullColumns(true);
    select.retainNullRows();
    boolean exists =
        subquery.getParent() instanceof PredicateWithSubqueryContext
            && ((PredicateWithSubqueryContext) subquery.getParent()).EXISTS() != null;
    if (exists) {
      select.setResultUse(KeyClause.ResultUse.Rows);
    } else {
      checkOnlyColumn(select);
    }
    try {
      for (Map.Entry<UnarySelectStatement, Set<String>> entry : storedColumns.entrySet()) {
        checkStoredColumns(entry.getKey().getTagFilter(), entry.getValue());
      }
      return readCompletely(select, rows -> exists ? readAny(rows) : readColumn(rows));
    } catch (StatementExecutionException | PhysicalException e) {
      throw new UncheckedExecutionException(e.getMessage(), e);
    }
  }

  private static List<Object> readAny(RowStream rows) throws PhysicalException {
    return rows.hasNext() ? Collections.singletonList(1L) : Collections.emptyList();
  }

  /** The result does not tell: an empty one may lack columns, and a wildcard may match just one. */
  private static void checkOnlyColumn(SelectStatement select) {
    if (select instanceof BinarySelectStatement) {
      checkOnlyColumn(((BinarySelectStatement) select).getLeftQuery());
      checkOnlyColumn(((BinarySelectStatement) select).getRightQuery());
      return;
    }
    List<Expression> expressions = select.getExpressions();
    if (expressions.size() != 1
        || ExprUtils.getPathFromExpr(expressions.get(0)).stream()
            .anyMatch(StringUtils::isPattern)) {
      throw new SQLParserException(NOT_ONE_COLUMN);
    }
  }

  private static List<Object> readColumn(RowStream rows) throws PhysicalException {
    List<Object> values = new ArrayList<>();
    int column = getOnlyColumn(rows.getHeader());
    while (rows.hasNext()) {
      Row row = rows.next();
      values.add(column < 0 ? (Object) row.getKey() : row.getValue(column));
    }
    return values;
  }

  /** The index of the only column of the result, -1 if it is the row key. */
  private static int getOnlyColumn(Header header) {
    // A function may still return several columns.
    if (header.getFieldSize() > 1) {
      throw new SQLParserException(NOT_ONE_COLUMN);
    }
    if (header.getFields().isEmpty()) {
      return -1;
    }
    if (!DataTypeUtils.isNumber(header.getField(0).getType())) {
      throw new SQLParserException("DELETE key comparisons require a numeric column.");
    }
    return 0;
  }

  /** A query with a misspelled column has fewer rows on its own, or none at all. */
  private void checkStoredColumns(TagFilter tagFilter, Set<String> patterns)
      throws StatementExecutionException, PhysicalException {
    for (String pattern : patterns) {
      ShowColumnsStatement columns = new ShowColumnsStatement();
      columns.setPathRegex(pattern);
      columns.setTagFilter(tagFilter);
      if (!readCompletely(columns, RowStream::hasNext)) {
        throw new SQLParserException(String.format("Column '%s' does not exist.", pattern));
      }
    }
  }

  private <T> T readCompletely(Statement statement, RowReader<T> reader)
      throws StatementExecutionException, PhysicalException {
    RequestContext child = ctx.child(statement, true);
    child.inheritControl(ctx);
    executor.process(child);
    Result result = child.getResult();
    T value;
    try (RowStream rows = result.getResultStream()) {
      if (result.getStatus().code != RpcUtils.SUCCESS.code || rows == null) {
        throw new StatementExecutionException(
            "Incomplete DELETE source: " + result.getStatus().message);
      }
      value = reader.read(rows);
    }
    // A lazy scan can discover missing data until it is closed.
    if (child.getWarningMsg() != null) {
      throw new StatementExecutionException("Incomplete DELETE source: " + child.getWarningMsg());
    }
    return value;
  }
}
