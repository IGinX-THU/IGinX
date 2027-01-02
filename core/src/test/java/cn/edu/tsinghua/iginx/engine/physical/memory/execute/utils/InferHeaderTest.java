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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalTaskExecuteFailureException;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.BinaryExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.BracketExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.CaseWhenExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.ConstantExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.expr.FuncExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.MultipleExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Operator;
import cn.edu.tsinghua.iginx.engine.shared.expr.UnaryExpression;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionCall;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionParams;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Sum;
import cn.edu.tsinghua.iginx.engine.shared.operator.GroupBy;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.engine.shared.source.EmptySource;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

public class InferHeaderTest {

  private static final Header HEADER =
      new Header(
          Field.KEY,
          Arrays.asList(
              new Field("i", DataType.INTEGER),
              new Field("l", DataType.LONG),
              new Field("f", DataType.FLOAT),
              new Field("d", DataType.DOUBLE),
              new Field("s", DataType.BINARY),
              new Field("sum(l)", DataType.LONG)));

  private static final Row ROW =
      new Row(HEADER, 1L, new Object[] {3, 4L, 1.5F, 2.5D, "x".getBytes(), 9L});

  /** 推断的类型必须与实际计算结果的类型一致 */
  @Test
  public void testInferTypeSameAsCalculation() throws PhysicalException {
    List<Expression> expressions = new ArrayList<>();
    for (String left : Arrays.asList("i", "l", "f", "d")) {
      expressions.add(new BaseExpression(left));
      expressions.add(new UnaryExpression(Operator.MINUS, new BaseExpression(left)));
      for (String right : Arrays.asList("i", "l", "f", "d")) {
        for (Operator op : Operator.values()) {
          expressions.add(binary(left, op, right));
          expressions.add(
              new MultipleExpression(
                  new ArrayList<>(
                      Arrays.asList(
                          new BaseExpression(left),
                          new BaseExpression(right),
                          new ConstantExpression(2L))),
                  new ArrayList<>(Arrays.asList(Operator.PLUS, op, op))));
        }
      }
    }
    expressions.add(new BaseExpression("s"));
    expressions.add(new ConstantExpression("x".getBytes()));
    expressions.add(new BracketExpression(binary("i", Operator.DIV, "i")));
    expressions.add(function("sum", "l"));
    expressions.add(
        new CaseWhenExpression(
            Collections.singletonList(new ValueFilter("l", Op.G, new Value(1L))),
            Collections.singletonList(new BaseExpression("l")),
            new ConstantExpression(0L),
            "case"));

    for (Expression expression : expressions) {
      assertEquals(
          ExprUtils.calculateExpr(ROW, expression).getDataType(),
          ExprUtils.inferType(HEADER, expression),
          expression.getColumnName());
    }
  }

  @Test
  public void testInferTypeOfUnknownColumn() {
    assertNull(ExprUtils.inferType(HEADER, new BaseExpression("unknown")));
    assertNull(ExprUtils.inferType(HEADER, binary("l", Operator.PLUS, "unknown")));
    assertNull(ExprUtils.inferType(HEADER, binary("l", Operator.PLUS, "s")));
    assertNull(ExprUtils.inferType(HEADER, function("sum", "d")));
  }

  @Test
  public void testInferGroupByHeaderWithExpression() throws PhysicalException {
    GroupBy groupBy =
        groupBy(
            binary("l", Operator.PLUS, "i"),
            binary("l", Operator.DIV, "l"),
            function("extract", "l"));

    assertEquals(
        Arrays.asList(
            new Field("l + i", DataType.DOUBLE),
            new Field("l ÷ l", DataType.DOUBLE),
            new Field("extract(l)", DataType.INTEGER),
            new Field("sum(i)", DataType.LONG)),
        HeaderUtils.inferGroupByHeader(HEADER, groupBy).getFields());
  }

  @Test
  public void testInferGroupByHeaderWithWildcard() throws PhysicalException {
    Header header = new Header(Collections.singletonList(new Field("l", DataType.LONG)));
    GroupBy groupBy =
        new GroupBy(
            EmptySource.EMPTY_SOURCE,
            Collections.singletonList(binary("l", Operator.DIV, "l")),
            Collections.singletonList(
                new FunctionCall(Sum.getInstance(), new FunctionParams(new BaseExpression("*")))));

    assertEquals(
        Arrays.asList(
            new Field("l ÷ l", DataType.DOUBLE),
            new Field("sum(l)", DataType.LONG),
            new Field("sum(l ÷ l)", DataType.DOUBLE)),
        HeaderUtils.inferGroupByHeader(header, groupBy).getFields());
  }

  @Test
  public void testInferGroupByHeaderWithUnknownColumn() {
    assertThrows(
        PhysicalTaskExecuteFailureException.class,
        () -> HeaderUtils.inferGroupByHeader(HEADER, groupBy(new BaseExpression("unknown"))));
  }

  private static GroupBy groupBy(Expression... groupByExpressions) {
    return new GroupBy(
        EmptySource.EMPTY_SOURCE,
        Arrays.asList(groupByExpressions),
        Collections.singletonList(
            new FunctionCall(Sum.getInstance(), new FunctionParams(new BaseExpression("i")))));
  }

  private static Expression binary(String left, Operator op, String right) {
    return new BinaryExpression(new BaseExpression(left), new BaseExpression(right), op);
  }

  private static Expression function(String name, String path) {
    return new FuncExpression(name, Collections.singletonList(new BaseExpression(path)));
  }
}
