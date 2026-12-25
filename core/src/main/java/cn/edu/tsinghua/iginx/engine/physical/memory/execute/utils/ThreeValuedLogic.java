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
package cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ExprFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.NotFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.OrFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;

/**
 * 按SQL的三值逻辑计算过滤条件。
 *
 * <p>{@link FilterUtils#validate}在比较的任意一侧为NULL时返回false。NOT IN、ALL这类条件需要区分“不成立”和“未知”，例如NULL NOT IN
 * (1, 2)的结果是未知，而不是成立
 */
public class ThreeValuedLogic {

  private ThreeValuedLogic() {}

  /** @return 条件是否成立，null表示未知，即结果取决于某个为NULL的值 */
  public static Boolean validate(Filter filter, Row row) throws PhysicalException {
    boolean unknown = false;
    switch (filter.getType()) {
      case And:
        for (Filter child : ((AndFilter) filter).getChildren()) {
          Boolean result = validate(child, row);
          if (result == null) {
            unknown = true;
          } else if (!result) {
            return false;
          }
        }
        return unknown ? null : Boolean.TRUE;
      case Or:
        for (Filter child : ((OrFilter) filter).getChildren()) {
          Boolean result = validate(child, row);
          if (result == null) {
            unknown = true;
          } else if (result) {
            return true;
          }
        }
        return unknown ? null : Boolean.FALSE;
      case Not:
        Boolean result = validate(((NotFilter) filter).getChild(), row);
        return result == null ? null : !result;
      case Path:
        PathFilter pathFilter = (PathFilter) filter;
        unknown =
            row.getAsValue(pathFilter.getPathA()).isNull()
                || row.getAsValue(pathFilter.getPathB()).isNull();
        break;
      case Value:
        ValueFilter valueFilter = (ValueFilter) filter;
        unknown =
            valueFilter.getValue().isNull()
                || !valueFilter.getPath().contains("*")
                    && row.getAsValue(valueFilter.getPath()).isNull();
        break;
      case Expr:
        ExprFilter exprFilter = (ExprFilter) filter;
        Value valueA = ExprUtils.calculateExpr(row, exprFilter.getExpressionA());
        Value valueB = ExprUtils.calculateExpr(row, exprFilter.getExpressionB());
        unknown = valueA == null || valueA.isNull() || valueB == null || valueB.isNull();
        break;
      default:
        break;
    }
    return unknown ? null : Boolean.valueOf(FilterUtils.validate(filter, row));
  }
}
