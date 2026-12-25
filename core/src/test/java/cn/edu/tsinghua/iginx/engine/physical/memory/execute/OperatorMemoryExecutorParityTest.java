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
package cn.edu.tsinghua.iginx.engine.physical.memory.execute;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.naive.NaiveOperatorMemoryExecutor;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream.StreamOperatorMemoryExecutor;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStreamWrapper;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.BinaryExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.ConstantExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.expr.KeyExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Operator;
import cn.edu.tsinghua.iginx.engine.shared.function.Function;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionCall;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionParams;
import cn.edu.tsinghua.iginx.engine.shared.function.system.ArithmeticExpr;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Count;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Extract;
import cn.edu.tsinghua.iginx.engine.shared.function.system.First;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Last;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Max;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Ratio;
import cn.edu.tsinghua.iginx.engine.shared.function.system.SubString;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Sum;
import cn.edu.tsinghua.iginx.engine.shared.operator.BinaryOperator;
import cn.edu.tsinghua.iginx.engine.shared.operator.Distinct;
import cn.edu.tsinghua.iginx.engine.shared.operator.Downsample;
import cn.edu.tsinghua.iginx.engine.shared.operator.InnerJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Join;
import cn.edu.tsinghua.iginx.engine.shared.operator.MappingTransform;
import cn.edu.tsinghua.iginx.engine.shared.operator.MarkJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.RemoveNullColumn;
import cn.edu.tsinghua.iginx.engine.shared.operator.Reorder;
import cn.edu.tsinghua.iginx.engine.shared.operator.RowTransform;
import cn.edu.tsinghua.iginx.engine.shared.operator.SetTransform;
import cn.edu.tsinghua.iginx.engine.shared.operator.SingleJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.UnaryOperator;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.BoolFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.JoinAlgType;
import cn.edu.tsinghua.iginx.engine.shared.source.EmptySource;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

/** 普通执行器和流式执行器对同一输入必须返回相同的表头和数据 */
@RunWith(Parameterized.class)
public class OperatorMemoryExecutorParityTest {

  private static final EmptySource SOURCE = EmptySource.EMPTY_SOURCE;

  private static final Header HEADER =
      new Header(
          Field.KEY,
          Arrays.asList(
              new Field("a.k", DataType.LONG),
              new Field("a.v", DataType.LONG),
              new Field("a.s", DataType.BINARY)));

  private static final Object[][] ROWS = {
    {1L, 10L, "abc".getBytes()},
    {1L, 20L, "bcd".getBytes()},
    {1L, 30L, "cde".getBytes()},
    {2L, 5L, "def".getBytes()},
    {3L, 8L, "efg".getBytes()}
  };

  private final OperatorMemoryExecutor executor;

  @Parameters(name = "{0}")
  public static Collection<Object[]> executors() {
    return Arrays.asList(
        new Object[] {"naive", NaiveOperatorMemoryExecutor.getInstance()},
        new Object[] {"stream", StreamOperatorMemoryExecutor.getInstance()});
  }

  public OperatorMemoryExecutorParityTest(String name, OperatorMemoryExecutor executor) {
    this.executor = executor;
  }

  @Test
  public void testRowTransformWithEmptyInput() throws PhysicalException {
    List<FunctionCall> functionCalls =
        new ArrayList<>(
            Arrays.asList(
                arithmetic(column("a.k")),
                arithmetic(plus("a.k", 1L)),
                arithmetic(plus("a.v", 0.5D)),
                call(Ratio.getInstance(), column("a.k"), column("a.v")),
                callWithArgs(SubString.getInstance(), "a.s", 1L, 2L),
                callWithArgs(Extract.getInstance(), "a.k", "year".getBytes())));

    // 没有输入行时的表头必须与有输入行时相同
    RowTransform rowTransform = new RowTransform(SOURCE, functionCalls);
    Header header = execute(rowTransform, input()).getHeader();
    assertEquals(6, header.getFieldSize());
    assertTrue(header.hasKey());
    assertResult(execute(rowTransform, emptyInput()), header);

    // 引用的列不在输入中
    assertResult(
        execute(
            new RowTransform(SOURCE, Collections.singletonList(arithmetic(plus("a.a.k", 1L)))),
            emptyInput()),
        new Header(Field.KEY, Collections.singletonList(new Field("a.a.k + 1", DataType.DOUBLE))));

    // 表达式中有key时，结果没有key列
    functionCalls.add(arithmetic(new KeyExpression("key")));
    rowTransform = new RowTransform(SOURCE, functionCalls);
    header = execute(rowTransform, input()).getHeader();
    assertEquals(7, header.getFieldSize());
    assertFalse(header.hasKey());
    assertResult(execute(rowTransform, emptyInput()), header);
  }

  @Test
  public void testHashJoinWithEmptyRowTransform() throws PhysicalException {
    RowStream left =
        execute(
            new RowTransform(SOURCE, Collections.singletonList(arithmetic(plus("a.k", 1L)))),
            emptyInput());
    InnerJoin join =
        new InnerJoin(
            SOURCE,
            SOURCE,
            null,
            null,
            new PathFilter("a.k + 1", Op.E, "b.k"),
            Collections.emptyList(),
            false,
            JoinAlgType.HashJoin);

    assertResult(
        execute(join, left, table(header(false, "b.k"), new Object[] {1L})),
        header(false, "a.k + 1", "b.k"));
  }

  @Test
  public void testDownsampleWithEmptyInput() throws PhysicalException {
    List<FunctionCall> functionCalls =
        Arrays.asList(
            call(Sum.getInstance(), column("a.v")),
            call(Max.getInstance(), column("a.s")),
            call(Sum.getInstance(), plus("a.v", 0.5D)));
    KeyRange unset = new KeyRange(Long.MIN_VALUE + 1, Long.MAX_VALUE);
    for (KeyRange range : Arrays.asList(new KeyRange(0, 6), unset)) {
      for (List<FunctionCall> calls : Arrays.asList(functionCalls, functionCalls.subList(0, 2))) {
        Downsample downsample = new Downsample(SOURCE, 2, 2, calls, range);
        Header header = execute(downsample, input()).getHeader();
        assertEquals(calls.size() + 2, header.getFieldSize());
        assertResult(execute(downsample, emptyInput()), header);
      }
    }
  }

  @Test
  public void testDownsample() throws PhysicalException {
    Downsample tumbling =
        new Downsample(
            SOURCE,
            2,
            2,
            Arrays.asList(
                call(Sum.getInstance(), column("a.v")), call(Sum.getInstance(), plus("a.v", 1L))),
            new KeyRange(0, 6));
    Header sumHeader = header(true, "window_start", "window_end", "sum(a.v)", "sum(a.v + 1)");
    assertResult(
        execute(tumbling, input()),
        sumHeader,
        new Object[] {0L, 1L, 30L, 32L},
        new Object[] {2L, 3L, 35L, 37L},
        new Object[] {4L, 5L, 8L, 9L});

    Downsample sliding =
        new Downsample(
            SOURCE,
            3,
            2,
            Collections.singletonList(call(Sum.getInstance(), column("a.v"))),
            new KeyRange(0, 5));
    assertResult(
        execute(sliding, input()),
        header(true, "window_start", "window_end", "sum(a.v)"),
        new Object[] {0L, 2L, 60L},
        new Object[] {2L, 4L, 43L});

    Downsample distinct =
        new Downsample(
            SOURCE, 3, 3, Collections.singletonList(countDistinct("a.k")), new KeyRange(0, 6));
    assertResult(
        execute(distinct, input()),
        header(true, "window_start", "window_end", "count(distinct a.k)"),
        new Object[] {0L, 2L, 1L},
        new Object[] {3L, 5L, 2L});
  }

  @Test
  public void testRemoveNullColumn() throws PhysicalException {
    RemoveNullColumn operator = new RemoveNullColumn(SOURCE);
    Header header = header(true, "a", "b", "c");

    assertResult(
        execute(
            operator,
            table(
                header,
                new Object[] {null, null, 1L},
                new Object[] {2L, null, null},
                new Object[] {null, null, null})),
        header(true, "a", "c"),
        new Object[] {null, 1L},
        new Object[] {2L, null},
        new Object[] {null, null});
    // 没有空列
    Object[][] rows = {{null, 1L, 2L}, {3L, 4L, null}, {5L, null, null}};
    assertResult(execute(operator, table(header, rows)), header, rows);
    // 全是空列
    assertResult(execute(operator, table(header, new Object[3], new Object[3])), header(true));
    // 没有数据
    assertResult(execute(operator, table(header)), header);
  }

  @Test
  public void testSetTransform() throws PhysicalException {
    assertResult(
        execute(
            new SetTransform(
                SOURCE,
                Arrays.asList(
                    call(Sum.getInstance(), column("a.v")),
                    call(Sum.getInstance(), plus("a.v", 1L)),
                    call(Sum.getInstance(), plus("a.v", 2L)))),
            input()),
        header(false, "sum(a.v)", "sum(a.v + 1)", "sum(a.v + 2)"),
        new Object[] {73L, 78L, 83L});
    assertResult(
        execute(
            new SetTransform(SOURCE, Arrays.asList(countDistinct("a.k"), countDistinct("a.v"))),
            input()),
        header(false, "count(distinct a.k)", "count(distinct a.v)"),
        new Object[] {3L, 5L});
    // 没有输入行时count仍返回0
    assertResult(
        execute(
            new SetTransform(
                SOURCE,
                Arrays.asList(
                    call(Count.getInstance(), plus("a.v", 1L)),
                    call(Sum.getInstance(), plus("a.v", 1L)))),
            emptyInput()),
        header(false, "count(a.v + 1)", "sum(a.v + 1)"),
        new Object[] {0L, null});
  }

  @Test
  public void testMappingTransform() throws PhysicalException {
    MappingTransform operator =
        new MappingTransform(
            SOURCE,
            Arrays.asList(
                call(First.getInstance(), column("a.v")), call(Last.getInstance(), column("a.v"))));
    Header header =
        new Header(
            Field.KEY,
            Arrays.asList(new Field("path", DataType.BINARY), new Field("value", DataType.BINARY)));

    assertResult(
        execute(operator, input()),
        header,
        new Object[] {"a.v".getBytes(), "10".getBytes()},
        new Object[] {"a.v".getBytes(), "8".getBytes()});
    assertResult(execute(operator, emptyInput()), header);
  }

  /** 查询常量时，Project会去掉所有列，但必须保留行；最终要输出的列都不存在时，结果没有行 */
  @Test
  public void testNoColumns() throws PhysicalException {
    assertResult(
        execute(new Reorder(SOURCE, Collections.singletonList("a.unknown")), input()),
        header(true));

    Project project = new Project(SOURCE, Collections.emptyList(), null);
    assertResult(
        execute(project, table(header(false, "1"), new Object[] {1L})),
        header(false),
        new Object[0]);
  }

  @Test
  public void testDistinct() throws PhysicalException {
    assertResult(
        execute(new Distinct(SOURCE, Collections.singletonList("a.k")), input()),
        header(false, "a.k"),
        new Object[] {1L},
        new Object[] {2L},
        new Object[] {3L});
    assertFalse(
        execute(new Distinct(SOURCE, Collections.singletonList("a.unknown")), emptyInput())
            .hasNext());
  }

  /** 左右两侧没有相同的列，并且最后一行只来自其中一侧 */
  @Test
  public void testJoinByKey() throws PhysicalException {
    assertResult(
        execute(
            new Join(SOURCE, SOURCE),
            table(header(true, "a"), new Object[] {1L}),
            table(header(true, "b"), new Object[] {10L}, new Object[] {20L})),
        header(true, "a", "b"),
        new Object[] {1L, 10L},
        new Object[] {null, 20L});
  }

  @Test
  public void testCorrelatedJoin() throws PhysicalException {
    List<String> correlated = Collections.singletonList("a.k");
    Header right = header(false, "a.k", "b.w");
    for (JoinAlgType algType : Arrays.asList(JoinAlgType.HashJoin, JoinAlgType.NestedLoopJoin)) {
      MarkJoin markJoin =
          new MarkJoin(SOURCE, SOURCE, new BoolFilter(true), "&mark0", false, algType, correlated);
      assertResult(
          execute(
              markJoin,
              table(header(false, "a.k"), new Object[] {1L}, new Object[] {3L}),
              table(right, new Object[] {1L, 100L}, new Object[] {2L, 7L})),
          new Header(
              Arrays.asList(
                  new Field("a.k", DataType.LONG), new Field("&mark0", DataType.BOOLEAN))),
          new Object[] {1L, true},
          new Object[] {3L, false});
    }

    SingleJoin singleJoin =
        new SingleJoin(SOURCE, SOURCE, new BoolFilter(true), JoinAlgType.HashJoin, correlated);
    assertResult(
        execute(
            singleJoin,
            table(header(false, "a.k"), new Object[] {1L}, new Object[] {2L}),
            table(right, new Object[] {1L, 100L}, new Object[] {2L, 7L})),
        header(false, "a.k", "b.w"),
        new Object[] {1L, 100L},
        new Object[] {2L, 7L});
  }

  /** 右表没有数据，以及左表只有一行、右表有多行 */
  @Test
  public void testNestedLoopJoin() throws PhysicalException {
    PathFilter filter = new PathFilter("a.k", Op.E, "b.k");
    Header left = header(false, "a.k");
    Header right = header(false, "b.k");
    Object[][] rightRows = {{1L}, {2L}, {3L}};

    MarkJoin markJoin =
        new MarkJoin(SOURCE, SOURCE, filter, "&mark0", false, JoinAlgType.NestedLoopJoin);
    Header markHeader =
        new Header(
            Arrays.asList(new Field("a.k", DataType.LONG), new Field("&mark0", DataType.BOOLEAN)));
    assertResult(
        execute(markJoin, table(left, new Object[] {1L}, new Object[] {2L}), table(right)),
        markHeader,
        new Object[] {1L, false},
        new Object[] {2L, false});
    assertResult(
        execute(markJoin, table(left, new Object[] {3L}), table(right, rightRows)),
        markHeader,
        new Object[] {3L, true});

    SingleJoin singleJoin = new SingleJoin(SOURCE, SOURCE, filter, JoinAlgType.NestedLoopJoin);
    assertResult(
        execute(singleJoin, table(left, new Object[] {1L}, new Object[] {2L}), table(right)),
        header(false, "a.k", "b.k"),
        new Object[] {1L, null},
        new Object[] {2L, null});
    assertResult(
        execute(singleJoin, table(left, new Object[] {3L}), table(right, rightRows)),
        header(false, "a.k", "b.k"),
        new Object[] {3L, 3L});
  }

  private static Expression column(String name) {
    return new BaseExpression(name);
  }

  private static Expression plus(String name, Object value) {
    return new BinaryExpression(column(name), new ConstantExpression(value), Operator.PLUS);
  }

  private static FunctionCall arithmetic(Expression expression) {
    return call(ArithmeticExpr.getInstance(), expression);
  }

  private static FunctionCall call(Function function, Expression... expressions) {
    return new FunctionCall(
        function,
        new FunctionParams(Arrays.asList(expressions), new ArrayList<>(), Collections.emptyMap()));
  }

  private static FunctionCall callWithArgs(Function function, String name, Object... args) {
    return new FunctionCall(
        function,
        new FunctionParams(
            Collections.singletonList(column(name)), Arrays.asList(args), Collections.emptyMap()));
  }

  private static FunctionCall countDistinct(String name) {
    return new FunctionCall(
        Count.getInstance(),
        new FunctionParams(Collections.singletonList(column(name)), null, null, true));
  }

  private static Header header(boolean hasKey, String... names) {
    List<Field> fields = new ArrayList<>();
    for (String name : names) {
      fields.add(new Field(name, DataType.LONG));
    }
    return hasKey ? new Header(Field.KEY, fields) : new Header(fields);
  }

  private static RowStream input() {
    return table(HEADER, ROWS);
  }

  private static RowStream emptyInput() {
    return table(HEADER);
  }

  /** 存储层和其他算子返回的流不一定是Table，因此包装一层 */
  private static RowStream table(Header header, Object[]... values) {
    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < values.length; i++) {
      rows.add(header.hasKey() ? new Row(header, i, values[i]) : new Row(header, values[i]));
    }
    return new RowStreamWrapper(new Table(header, rows));
  }

  private RowStream execute(UnaryOperator operator, RowStream stream) throws PhysicalException {
    return executor.executeUnaryOperator(operator, stream, null);
  }

  private RowStream execute(BinaryOperator operator, RowStream streamA, RowStream streamB)
      throws PhysicalException {
    return executor.executeBinaryOperator(operator, streamA, streamB, null);
  }

  private static void assertResult(RowStream result, Header header, Object[]... rows)
      throws PhysicalException {
    assertEquals(header.hasKey(), result.getHeader().hasKey());
    assertEquals(header.getFields(), result.getHeader().getFields());
    List<Object[]> values = new ArrayList<>();
    while (result.hasNext()) {
      // 单值连接的行可能比表头多出空值，只比较表头中的列
      values.add(Arrays.copyOf(result.next().getValues(), header.getFieldSize()));
    }
    assertArrayEquals(rows, values.toArray());
  }
}
