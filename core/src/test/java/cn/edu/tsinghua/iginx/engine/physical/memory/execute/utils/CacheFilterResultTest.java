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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import cn.edu.tsinghua.iginx.conf.Config;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.engine.physical.exception.InvalidOperatorParameterException;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalTaskExecuteFailureException;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.ConstantExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.expr.FuncExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Operator;
import cn.edu.tsinghua.iginx.engine.shared.expr.UnaryExpression;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ExprFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.OrFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/** 顺序和并行过滤的行为应当一致：条件无法计算时报错，结果为NULL时不满足条件 */
@RunWith(Parameterized.class)
public class CacheFilterResultTest {

  private static final Header HEADER =
      new Header(
          Field.KEY,
          Arrays.asList(
              new Field("t.a", DataType.LONG),
              new Field("t.b", DataType.LONG),
              new Field("t.s", DataType.BINARY),
              new Field("max(t.a)", DataType.LONG)));

  /** 行的key就是在列表中的序号 */
  private static final List<Row> ROWS =
      Arrays.asList(
          row(0, 10L, 2L, "abc", 10L),
          row(1, 10L, 0L, "xyz", null),
          row(2, null, 3L, "abd", 9L),
          row(3, 7L, null, null, 7L));

  @Parameterized.Parameters(name = "parallel={0}")
  public static Collection<Object> parameters() {
    return Arrays.asList(false, true);
  }

  private final Config config = ConfigDescriptor.getInstance().getConfig();

  private final int originalThreshold = config.getParallelFilterThreshold();

  private final boolean isParallel;

  public CacheFilterResultTest(boolean isParallel) {
    this.isParallel = isParallel;
  }

  @Before
  public void setUp() {
    config.setParallelFilterThreshold(isParallel ? 0 : Integer.MAX_VALUE);
  }

  @After
  public void tearDown() {
    config.setParallelFilterThreshold(originalThreshold);
  }

  @Test
  public void missingAggregateColumnIsReported() {
    // 下方没有算出avg(t.a)，它也不能按行计算
    Filter filter = compare(func("avg", "t.a"), Op.G, 6L);
    assertThrows(InvalidOperatorParameterException.class, () -> filter(filter));
  }

  @Test
  public void functionErrorIsReported() {
    // substring的参数只能是字符串
    Filter filter = compare(substring("t.a"), Op.E, "ab".getBytes(StandardCharsets.UTF_8));
    assertThrows(PhysicalTaskExecuteFailureException.class, () -> filter(filter));
  }

  @Test
  public void missingFunctionParameterIsReported() {
    // 列不存在与列的值为NULL不同，不能当作不满足条件
    Filter filter = compare(func("ratio", "t.a", "t.c"), Op.G, 2L);
    assertThrows(InvalidOperatorParameterException.class, () -> filter(filter));
  }

  @Test
  public void errorIsReportedOnlyWhenRowIsEvaluated() throws PhysicalException {
    Filter filter = compare(func("avg", "t.a"), Op.G, 6L);
    assertEquals(Collections.emptyList(), RowUtils.cacheFilterResult(new ArrayList<>(), filter));
  }

  @Test
  public void nullFunctionResultIsNotMatched() throws PhysicalException {
    // 除数为0，或者参数为NULL
    assertMatched(compare(func("ratio", "t.a", "t.b"), Op.G, 2L), 0);
    assertMatched(compare(func("ratio", "t.a", "t.b"), Op.LE, 2L));
    assertMatched(compare(substring("t.s"), Op.E, "ab".getBytes(StandardCharsets.UTF_8)), 0, 2);
    assertMatched(compare(extract("t.a", "year"), Op.E, 1970), 0, 1, 3);
  }

  @Test
  public void otherConditionsStillApplyToNullFunctionResult() throws PhysicalException {
    Filter ratio = compare(func("ratio", "t.a", "t.b"), Op.G, 2L);
    Filter value = new ValueFilter("t.a", Op.E, new Value(7L));
    assertMatched(new OrFilter(Arrays.asList(ratio, value)), 0, 3);
  }

  @Test
  public void nullAggregateColumnIsNotMatched() throws PhysicalException {
    assertMatched(compare(func("max", "t.a"), Op.G, 8L), 0, 2);
    assertMatched(compare(func("max", "t.a"), Op.LE, 8L), 3);
  }

  @Test
  public void negatedNullIsNotMatched() throws PhysicalException {
    Expression negated = new UnaryExpression(Operator.MINUS, new BaseExpression("t.a"));
    assertMatched(compare(negated, Op.L, -8L), 0, 1);
    assertMatched(compare(func("ratio", negated, new BaseExpression("t.b")), Op.L, 0L), 0);
  }

  private void assertMatched(Filter filter, long... expectedKeys) throws PhysicalException {
    List<Long> expected = Arrays.stream(expectedKeys).boxed().collect(Collectors.toList());
    assertEquals(expected, filter(filter).stream().map(Row::getKey).collect(Collectors.toList()));
  }

  private static List<Row> filter(Filter filter) throws PhysicalException {
    return RowUtils.cacheFilterResult(ROWS, filter);
  }

  private static Row row(long key, Long a, Long b, String s, Long max) {
    byte[] bytes = s == null ? null : s.getBytes(StandardCharsets.UTF_8);
    return new Row(HEADER, key, new Object[] {a, b, bytes, max});
  }

  private static Filter compare(Expression expression, Op op, Object value) {
    return new ExprFilter(expression, op, new ConstantExpression(value));
  }

  private static FuncExpression substring(String path) {
    List<Expression> params = Collections.singletonList(new BaseExpression(path));
    return new FuncExpression(
        "substring", params, Arrays.asList(1L, 2L), Collections.emptyMap(), false);
  }

  private static FuncExpression extract(String path, String field) {
    List<Expression> params = Collections.singletonList(new BaseExpression(path));
    List<Object> args = Collections.singletonList(field.getBytes(StandardCharsets.UTF_8));
    return new FuncExpression("extract", params, args, Collections.emptyMap(), false);
  }

  private static FuncExpression func(String name, String... paths) {
    return func(name, Arrays.stream(paths).map(BaseExpression::new).toArray(Expression[]::new));
  }

  private static FuncExpression func(String name, Expression... params) {
    return new FuncExpression(name, Arrays.asList(params));
  }
}
