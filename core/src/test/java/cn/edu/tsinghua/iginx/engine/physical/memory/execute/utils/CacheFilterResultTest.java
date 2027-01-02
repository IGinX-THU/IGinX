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
import static org.junit.jupiter.api.Assertions.assertThrows;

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
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** 顺序和并行过滤的行为应当一致：条件无法计算时报错，结果为NULL时不满足条件 */
public class CacheFilterResultTest {

  private static final Header HEADER =
      new Header(
          Field.KEY,
          Arrays.asList(
              new Field("t.a", DataType.LONG),
              new Field("t.b", DataType.LONG),
              new Field("t.s", DataType.BINARY),
              new Field("t.i", DataType.INTEGER),
              new Field("max(t.a)", DataType.LONG)));

  /** 行的key就是在列表中的序号 */
  private static final List<Row> ROWS =
      Arrays.asList(
          row(0, 10L, 2L, "abc", 10L),
          row(1, 10L, 0L, "xyz", null),
          row(2, null, 3L, "abd", 9L),
          row(3, 7L, null, null, 7L));

  private static final Config config = ConfigDescriptor.getInstance().getConfig();

  private final int originalThreshold = config.getParallelFilterThreshold();

  /** 计算函数时要读取函数列表，单元测试中不能依赖ZooKeeper */
  @BeforeAll
  public static void useMetaManagerMock() {
    config.setUTTestEnv(true);
  }

  @AfterEach
  public void tearDown() {
    config.setParallelFilterThreshold(originalThreshold);
  }

  @Test
  public void missingAggregateColumnIsReported() {
    // 下方没有算出avg(t.a)，它也不能按行计算
    Filter filter = compare(func("avg", "t.a"), Op.G, 6L);
    assertError(InvalidOperatorParameterException.class, filter);
  }

  @Test
  public void functionErrorIsReported() {
    // substring的参数只能是字符串
    Filter filter = compare(substring("t.a", 1, 2), Op.E, bytes("ab"));
    assertError(PhysicalTaskExecuteFailureException.class, filter);
  }

  @Test
  public void functionOfMissingColumnIsNull() throws PhysicalException {
    // 与直接比较不存在的列相同，不满足条件，但不报错
    assertMatched(compare(func("ratio", "t.a", "t.c"), Op.G, 2L));
    assertMatched(new ValueFilter("t.c", Op.G, new Value(2L)));
  }

  @Test
  public void substringOfShortString() throws PhysicalException {
    // 字符串比范围短时只取已有的部分，不能报错
    assertMatched(compare(substring("t.s", 3, 4), Op.E, bytes("c")), 0);
    assertMatched(compare(substring("t.s", 5, 6), Op.E, bytes("")), 0, 1, 2);
    assertError(
        PhysicalTaskExecuteFailureException.class,
        compare(substring("t.s", 3, 1), Op.E, bytes("")));
  }

  @Test
  public void extractOfInteger() throws PhysicalException {
    assertMatched(compare(extract("t.i", "year"), Op.E, 1970), 0, 1, 3);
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
    assertMatched(compare(substring("t.s", 1, 2), Op.E, bytes("ab")), 0, 2);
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
    for (boolean isParallel : Arrays.asList(false, true)) {
      List<Long> actual =
          filter(filter, isParallel).stream().map(Row::getKey).collect(Collectors.toList());
      assertEquals(expected, actual, filter + " parallel=" + isParallel);
    }
  }

  private void assertError(Class<? extends Exception> type, Filter filter) {
    for (boolean isParallel : Arrays.asList(false, true)) {
      assertThrows(type, () -> filter(filter, isParallel), filter + " parallel=" + isParallel);
    }
  }

  private List<Row> filter(Filter filter, boolean isParallel) throws PhysicalException {
    config.setParallelFilterThreshold(isParallel ? 0 : Integer.MAX_VALUE);
    return RowUtils.cacheFilterResult(ROWS, filter);
  }

  private static byte[] bytes(String s) {
    return s == null ? null : s.getBytes(StandardCharsets.UTF_8);
  }

  private static Row row(long key, Long a, Long b, String s, Long max) {
    Integer i = a == null ? null : a.intValue();
    return new Row(HEADER, key, new Object[] {a, b, bytes(s), i, max});
  }

  private static Filter compare(Expression expression, Op op, Object value) {
    return new ExprFilter(expression, op, new ConstantExpression(value));
  }

  private static FuncExpression substring(String path, long start, long end) {
    List<Expression> params = Collections.singletonList(new BaseExpression(path));
    return new FuncExpression(
        "substring", params, Arrays.asList(start, end), Collections.emptyMap(), false);
  }

  private static FuncExpression extract(String path, String field) {
    List<Expression> params = Collections.singletonList(new BaseExpression(path));
    List<Object> args = Collections.singletonList(bytes(field));
    return new FuncExpression("extract", params, args, Collections.emptyMap(), false);
  }

  private static FuncExpression func(String name, String... paths) {
    return func(name, Arrays.stream(paths).map(BaseExpression::new).toArray(Expression[]::new));
  }

  private static FuncExpression func(String name, Expression... params) {
    return new FuncExpression(name, Arrays.asList(params));
  }
}
