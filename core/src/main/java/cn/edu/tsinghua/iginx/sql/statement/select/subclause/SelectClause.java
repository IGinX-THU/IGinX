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
import cn.edu.tsinghua.iginx.engine.shared.expr.SequenceExpression;
import cn.edu.tsinghua.iginx.engine.shared.function.MappingType;
import cn.edu.tsinghua.iginx.sql.statement.frompart.SubQueryFromPart;
import cn.edu.tsinghua.iginx.sql.utils.ExpressionUtils;
import java.util.*;

public class SelectClause {
  private final List<SubQueryFromPart> selectSubQueryParts;
  private boolean isDistinct = false;
  private boolean hasValueToSelectedPath = false;
  private boolean isAllConstArith = false;
  private final List<Expression> expressions;
  private final Set<String> pathSet;

  public SelectClause() {
    this.selectSubQueryParts = new ArrayList<>();
    this.expressions = new ArrayList<>();
    this.pathSet = new HashSet<>();
  }

  public void addSelectSubQueryPart(SubQueryFromPart selectSubQueryPart) {
    this.selectSubQueryParts.add(selectSubQueryPart);
  }

  public List<SubQueryFromPart> getSelectSubQueryParts() {
    return selectSubQueryParts;
  }

  public boolean isDistinct() {
    return isDistinct;
  }

  public void setDistinct(boolean distinct) {
    isDistinct = distinct;
  }

  public boolean hasValueToSelectedPath() {
    return hasValueToSelectedPath;
  }

  public void setHasValueToSelectedPath(boolean hasValueToSelectedPath) {
    this.hasValueToSelectedPath = hasValueToSelectedPath;
  }

  public boolean isAllConstArith() {
    return isAllConstArith;
  }

  public void setAllConstArith(boolean allConstArith) {
    this.isAllConstArith = allConstArith;
  }

  public boolean isLastFirst() {
    List<FuncExpression> funcList = getTargetTypeFuncExprList(MappingType.Mapping);
    boolean isLastFirst = true;
    for (FuncExpression func : funcList) {
      if (!func.getFuncName().equalsIgnoreCase("first")
          && !func.getFuncName().equalsIgnoreCase("last")) {
        isLastFirst = false;
        break;
      }
    }
    return isLastFirst;
  }

  public List<FuncExpression> getTargetTypeFuncExprList(MappingType mappingType) {
    List<FuncExpression> ret = new ArrayList<>();
    for (Expression expression : expressions) {
      ret.addAll(ExpressionUtils.getFuncExpressionList(expression, mappingType));
    }
    return ret;
  }

  public List<SequenceExpression> getSequenceExpressionList() {
    List<SequenceExpression> ret = new ArrayList<>();
    for (Expression expression : expressions) {
      if (expression instanceof SequenceExpression) {
        ret.add((SequenceExpression) expression);
      }
    }
    return ret;
  }

  public void addExpression(Expression expression) {
    expressions.add(expression);
  }

  public List<Expression> getExpressions() {
    return expressions;
  }

  public Set<String> getPathSet() {
    return pathSet;
  }

  public void addPath(String path) {
    pathSet.add(path);
  }
}
