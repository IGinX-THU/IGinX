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
package cn.edu.tsinghua.iginx.sql.statement.select.subclause;

import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.expr.FuncExpression;
import cn.edu.tsinghua.iginx.engine.shared.function.MappingType;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.sql.statement.frompart.SubQueryFromPart;
import cn.edu.tsinghua.iginx.sql.utils.ExpressionUtils;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class HavingClause {
  private Filter havingFilter;
  private final List<SubQueryFromPart> havingSubQueryParts;
  // HAVING条件中的表达式，havingFilter中有的只保留了列名
  private final List<Expression> expressions;

  private final Set<String> pathSet;

  public HavingClause() {
    this.havingSubQueryParts = new ArrayList<>();
    this.expressions = new ArrayList<>();
    this.pathSet = new HashSet<>();
  }

  public Filter getHavingFilter() {
    return havingFilter;
  }

  public void setHavingFilter(Filter havingFilter) {
    this.havingFilter = havingFilter;
  }

  public List<SubQueryFromPart> getHavingSubQueryParts() {
    return havingSubQueryParts;
  }

  public void addHavingSubQueryPart(SubQueryFromPart subQueryFromPart) {
    havingSubQueryParts.add(subQueryFromPart);
  }

  public boolean hasSubQuery() {
    return !havingSubQueryParts.isEmpty();
  }

  public void addExpression(Expression expression) {
    expressions.add(expression);
  }

  public List<FuncExpression> getTargetTypeFuncExprList(MappingType mappingType) {
    List<FuncExpression> ret = new ArrayList<>();
    for (Expression expression : expressions) {
      ret.addAll(ExpressionUtils.getFuncExpressionList(expression, mappingType));
    }
    return ret;
  }

  public Set<String> getPathSet() {
    return pathSet;
  }

  public void addPath(String path) {
    pathSet.add(path);
  }
}
