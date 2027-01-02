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

import static cn.edu.tsinghua.iginx.engine.shared.Constants.WINDOW_END_COL;
import static cn.edu.tsinghua.iginx.engine.shared.Constants.WINDOW_START_COL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import cn.edu.tsinghua.iginx.engine.physical.exception.InvalidOperatorParameterException;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.BinaryExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.ConstantExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.expr.KeyExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Operator;
import cn.edu.tsinghua.iginx.engine.shared.function.Function;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionCall;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionParams;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionType;
import cn.edu.tsinghua.iginx.engine.shared.function.MappingType;
import cn.edu.tsinghua.iginx.engine.shared.function.RowMappingFunction;
import cn.edu.tsinghua.iginx.engine.shared.function.system.ArithmeticExpr;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Avg;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Count;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Extract;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Last;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Max;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Ratio;
import cn.edu.tsinghua.iginx.engine.shared.function.system.SubString;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Sum;
import cn.edu.tsinghua.iginx.engine.shared.operator.BinaryOperator;
import cn.edu.tsinghua.iginx.engine.shared.operator.CrossJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Distinct;
import cn.edu.tsinghua.iginx.engine.shared.operator.Downsample;
import cn.edu.tsinghua.iginx.engine.shared.operator.Except;
import cn.edu.tsinghua.iginx.engine.shared.operator.GroupBy;
import cn.edu.tsinghua.iginx.engine.shared.operator.InnerJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Intersect;
import cn.edu.tsinghua.iginx.engine.shared.operator.Limit;
import cn.edu.tsinghua.iginx.engine.shared.operator.MappingTransform;
import cn.edu.tsinghua.iginx.engine.shared.operator.MarkJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.OuterJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Reorder;
import cn.edu.tsinghua.iginx.engine.shared.operator.RowTransform;
import cn.edu.tsinghua.iginx.engine.shared.operator.Select;
import cn.edu.tsinghua.iginx.engine.shared.operator.SetTransform;
import cn.edu.tsinghua.iginx.engine.shared.operator.SingleJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Sort;
import cn.edu.tsinghua.iginx.engine.shared.operator.Union;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.BoolFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.OrFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.JoinAlgType;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OuterJoinType;
import cn.edu.tsinghua.iginx.engine.shared.source.EmptySource;
import cn.edu.tsinghua.iginx.sql.SQLConstant;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

public abstract class AbstractOperatorMemoryExecutorTest {

  protected abstract OperatorMemoryExecutor getExecutor();

  private Table generateTableForUnaryOperator(boolean hasTimestamp) {
    Header header;
    List<Field> fields =
        Arrays.asList(
            new Field("a.a.b", DataType.INTEGER),
            new Field("a.b.c", DataType.INTEGER),
            new Field("a.a.c", DataType.INTEGER));
    if (hasTimestamp) {
      header = new Header(Field.KEY, fields);
    } else {
      header = new Header(fields);
    }
    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      if (hasTimestamp) {
        rows.add(new Row(header, i, new Object[] {i, i + 1, i + 2}));
      } else {
        rows.add(new Row(header, new Object[] {i, i + 1, i + 2}));
      }
    }
    return new Table(header, rows);
  }

  private Table generateTableFromValues(
      boolean hasKey, List<Field> fields, List<List<Object>> values) {
    Header header;
    if (hasKey) {
      header = new Header(Field.KEY, fields);
    } else {
      header = new Header(fields);
    }
    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < values.size(); i++) {
      if (hasKey) {
        rows.add(new Row(header, i + 1, values.get(i).toArray()));
      } else {
        rows.add(new Row(header, values.get(i).toArray()));
      }
    }
    return new Table(header, rows);
  }

  private void assertStreamEqual(RowStream a, RowStream b) throws PhysicalException {
    Header headerA = a.getHeader();
    Header headerB = b.getHeader();
    assertEquals(headerA.getFieldSize(), headerB.getFieldSize());
    for (int i = 0; i < headerA.getFieldSize(); i++) {
      assertEquals(headerA.getField(i).getName(), headerB.getField(i).getName());
      assertEquals(headerA.getField(i).getType(), headerB.getField(i).getType());
    }

    while (a.hasNext() && b.hasNext()) {
      Row rowA = a.next();
      Row rowB = b.next();
      for (int i = 0; i < headerA.getFieldSize(); i++) {
        assertEquals(rowA.getValue(i), rowB.getValue(i));
      }
    }

    if (a.hasNext() || b.hasNext()) {
      // one of the streams has not been consumed.
      fail();
    }
  }

  @Test
  public void testCrossJoin() throws PhysicalException {
    Table tableA =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("a.a", DataType.INTEGER),
                new Field("a.b", DataType.DOUBLE),
                new Field("a.c", DataType.BOOLEAN)),
            Arrays.asList(Arrays.asList(2, 2.1, true), Arrays.asList(3, 3.1, false)));

    Table tableB =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("b.a", DataType.INTEGER),
                new Field("b.b", DataType.DOUBLE),
                new Field("b.c", DataType.BOOLEAN)),
            Arrays.asList(Arrays.asList(1, 1.1, true), Arrays.asList(3, 3.1, false)));

    {
      tableA.reset();
      tableB.reset();

      CrossJoin crossJoin =
          new CrossJoin(EmptySource.EMPTY_SOURCE, EmptySource.EMPTY_SOURCE, "a", "b");

      Table target =
          generateTableFromValues(
              false,
              Arrays.asList(
                  new Field("a.key", DataType.LONG),
                  new Field("a.a", DataType.INTEGER),
                  new Field("a.b", DataType.DOUBLE),
                  new Field("a.c", DataType.BOOLEAN),
                  new Field("b.key", DataType.LONG),
                  new Field("b.a", DataType.INTEGER),
                  new Field("b.b", DataType.DOUBLE),
                  new Field("b.c", DataType.BOOLEAN)),
              Arrays.asList(
                  Arrays.asList(1L, 2, 2.1, true, 1L, 1, 1.1, true),
                  Arrays.asList(1L, 2, 2.1, true, 2L, 3, 3.1, false),
                  Arrays.asList(2L, 3, 3.1, false, 1L, 1, 1.1, true),
                  Arrays.asList(2L, 3, 3.1, false, 2L, 3, 3.1, false)));

      RowStream stream = getExecutor().executeBinaryOperator(crossJoin, tableA, tableB, null);
      assertStreamEqual(stream, target);
    }
  }

  @Test
  public void testInnerJoin() throws PhysicalException {
    Table tableA =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("a.a", DataType.INTEGER),
                new Field("a.b", DataType.DOUBLE),
                new Field("a.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(2, 2.1, true),
                Arrays.asList(3, 3.1, false),
                Arrays.asList(3, 3.2, false),
                Arrays.asList(4, 4.1, true),
                Arrays.asList(5, 5.1, false),
                Arrays.asList(6, 6.1, true)));

    Table tableB =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("b.k", DataType.INTEGER),
                new Field("b.b", DataType.DOUBLE),
                new Field("b.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(1, 1.1, true),
                Arrays.asList(3, 3.1, false),
                Arrays.asList(3, 3.2, false),
                Arrays.asList(5, 5.1, true),
                Arrays.asList(7, 7.1, false),
                Arrays.asList(9, 9.1, true)));

    Table target =
        generateTableFromValues(
            false,
            Arrays.asList(
                new Field("a.key", DataType.LONG),
                new Field("a.a", DataType.INTEGER),
                new Field("a.b", DataType.DOUBLE),
                new Field("a.c", DataType.BOOLEAN),
                new Field("b.key", DataType.LONG),
                new Field("b.k", DataType.INTEGER),
                new Field("b.b", DataType.DOUBLE),
                new Field("b.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(2L, 3, 3.1, false, 2L, 3, 3.1, false),
                Arrays.asList(2L, 3, 3.1, false, 3L, 3, 3.2, false),
                Arrays.asList(3L, 3, 3.2, false, 2L, 3, 3.1, false),
                Arrays.asList(3L, 3, 3.2, false, 3L, 3, 3.2, false),
                Arrays.asList(5L, 5, 5.1, false, 4L, 5, 5.1, true)));

    Table usingTarget =
        generateTableFromValues(
            false,
            Arrays.asList(
                new Field("a.key", DataType.LONG),
                new Field("a.a", DataType.INTEGER),
                new Field("a.b", DataType.DOUBLE),
                new Field("a.c", DataType.BOOLEAN),
                new Field("b.key", DataType.LONG),
                new Field("b.k", DataType.INTEGER),
                new Field("b.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(2L, 3, 3.1, false, 2L, 3, false),
                Arrays.asList(3L, 3, 3.2, false, 3L, 3, false),
                Arrays.asList(5L, 5, 5.1, false, 4L, 5, true)));

    {
      // NestedLoopJoin
      tableA.reset();
      tableB.reset();
      target.reset();

      InnerJoin innerJoin =
          new InnerJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              new PathFilter("a.a", Op.E, "b.k"),
              Collections.emptyList(),
              false,
              JoinAlgType.NestedLoopJoin);

      RowStream stream = getExecutor().executeBinaryOperator(innerJoin, tableA, tableB, null);
      assertStreamEqual(stream, target);
    }

    {
      // HashJoin
      tableA.reset();
      tableB.reset();
      target.reset();

      InnerJoin innerJoin =
          new InnerJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              new PathFilter("a.a", Op.E, "b.k"),
              Collections.emptyList(),
              false,
              JoinAlgType.HashJoin);

      RowStream stream = getExecutor().executeBinaryOperator(innerJoin, tableA, tableB, null);
      assertStreamEqual(stream, target);
    }

    {
      // SortedMergeJoin
      tableA.reset();
      tableB.reset();
      target.reset();

      InnerJoin innerJoin =
          new InnerJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              new PathFilter("a.a", Op.E, "b.k"),
              Collections.emptyList(),
              false,
              JoinAlgType.SortedMergeJoin);

      RowStream stream = getExecutor().executeBinaryOperator(innerJoin, tableA, tableB, null);
      assertStreamEqual(stream, target);
    }

    {
      // using & NestedLoopJoin
      tableA.reset();
      tableB.reset();
      usingTarget.reset();

      InnerJoin innerJoin =
          new InnerJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              null,
              Collections.singletonList("b"),
              false,
              JoinAlgType.NestedLoopJoin);

      RowStream stream = getExecutor().executeBinaryOperator(innerJoin, tableA, tableB, null);
      assertStreamEqual(stream, usingTarget);
    }

    {
      // using & HashJoin
      tableA.reset();
      tableB.reset();
      usingTarget.reset();

      InnerJoin innerJoin =
          new InnerJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              null,
              Collections.singletonList("b"),
              false,
              JoinAlgType.HashJoin);

      RowStream stream = getExecutor().executeBinaryOperator(innerJoin, tableA, tableB, null);
      assertStreamEqual(stream, usingTarget);
    }

    {
      // using & SortedMergeJoin
      tableA.reset();
      tableB.reset();
      usingTarget.reset();

      InnerJoin innerJoin =
          new InnerJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              null,
              Collections.singletonList("b"),
              false,
              JoinAlgType.SortedMergeJoin);

      RowStream stream = getExecutor().executeBinaryOperator(innerJoin, tableA, tableB, null);
      assertStreamEqual(stream, usingTarget);
    }
  }

  @Test
  public void testOuterJoin() throws PhysicalException {
    Table tableA =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("a.a", DataType.INTEGER),
                new Field("a.b", DataType.DOUBLE),
                new Field("a.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(2, 2.1, true),
                Arrays.asList(3, 3.1, false),
                Arrays.asList(4, 4.1, true),
                Arrays.asList(5, 5.1, false),
                Arrays.asList(6, 6.1, true),
                Arrays.asList(11, 11.1, false),
                Arrays.asList(12, 12.1, true),
                Arrays.asList(13, 13.1, false)));

    Table tableB =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("b.a", DataType.INTEGER),
                new Field("b.b", DataType.DOUBLE),
                new Field("b.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(1, 1.1, true),
                Arrays.asList(3, 3.1, false),
                Arrays.asList(5, 5.1, true),
                Arrays.asList(7, 7.1, false),
                Arrays.asList(9, 9.1, true),
                Arrays.asList(16, 16.1, false),
                Arrays.asList(17, 17.1, true),
                Arrays.asList(18, 18.1, false)));

    Table leftTarget =
        generateTableFromValues(
            false,
            Arrays.asList(
                new Field("a.key", DataType.LONG),
                new Field("a.a", DataType.INTEGER),
                new Field("a.b", DataType.DOUBLE),
                new Field("a.c", DataType.BOOLEAN),
                new Field("b.key", DataType.LONG),
                new Field("b.a", DataType.INTEGER),
                new Field("b.b", DataType.DOUBLE),
                new Field("b.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(2L, 3, 3.1, false, 2L, 3, 3.1, false),
                Arrays.asList(4L, 5, 5.1, false, 3L, 5, 5.1, true),
                Arrays.asList(1L, 2, 2.1, true, null, null, null, null),
                Arrays.asList(3L, 4, 4.1, true, null, null, null, null),
                Arrays.asList(5L, 6, 6.1, true, null, null, null, null),
                Arrays.asList(6L, 11, 11.1, false, null, null, null, null),
                Arrays.asList(7L, 12, 12.1, true, null, null, null, null),
                Arrays.asList(8L, 13, 13.1, false, null, null, null, null)));

    Table rightTarget =
        generateTableFromValues(
            false,
            Arrays.asList(
                new Field("a.key", DataType.LONG),
                new Field("a.a", DataType.INTEGER),
                new Field("a.b", DataType.DOUBLE),
                new Field("a.c", DataType.BOOLEAN),
                new Field("b.key", DataType.LONG),
                new Field("b.a", DataType.INTEGER),
                new Field("b.b", DataType.DOUBLE),
                new Field("b.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(2L, 3, 3.1, false, 2L, 3, 3.1, false),
                Arrays.asList(4L, 5, 5.1, false, 3L, 5, 5.1, true),
                Arrays.asList(null, null, null, null, 1L, 1, 1.1, true),
                Arrays.asList(null, null, null, null, 4L, 7, 7.1, false),
                Arrays.asList(null, null, null, null, 5L, 9, 9.1, true),
                Arrays.asList(null, null, null, null, 6L, 16, 16.1, false),
                Arrays.asList(null, null, null, null, 7L, 17, 17.1, true),
                Arrays.asList(null, null, null, null, 8L, 18, 18.1, false)));

    Table fullTarget =
        generateTableFromValues(
            false,
            Arrays.asList(
                new Field("a.key", DataType.LONG),
                new Field("a.a", DataType.INTEGER),
                new Field("a.b", DataType.DOUBLE),
                new Field("a.c", DataType.BOOLEAN),
                new Field("b.key", DataType.LONG),
                new Field("b.a", DataType.INTEGER),
                new Field("b.b", DataType.DOUBLE),
                new Field("b.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(2L, 3, 3.1, false, 2L, 3, 3.1, false),
                Arrays.asList(4L, 5, 5.1, false, 3L, 5, 5.1, true),
                Arrays.asList(1L, 2, 2.1, true, null, null, null, null),
                Arrays.asList(3L, 4, 4.1, true, null, null, null, null),
                Arrays.asList(5L, 6, 6.1, true, null, null, null, null),
                Arrays.asList(6L, 11, 11.1, false, null, null, null, null),
                Arrays.asList(7L, 12, 12.1, true, null, null, null, null),
                Arrays.asList(8L, 13, 13.1, false, null, null, null, null),
                Arrays.asList(null, null, null, null, 1L, 1, 1.1, true),
                Arrays.asList(null, null, null, null, 4L, 7, 7.1, false),
                Arrays.asList(null, null, null, null, 5L, 9, 9.1, true),
                Arrays.asList(null, null, null, null, 6L, 16, 16.1, false),
                Arrays.asList(null, null, null, null, 7L, 17, 17.1, true),
                Arrays.asList(null, null, null, null, 8L, 18, 18.1, false)));

    {
      // left & NestedLoopJoin
      tableA.reset();
      tableB.reset();
      leftTarget.reset();

      OuterJoin outerJoin =
          new OuterJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              OuterJoinType.LEFT,
              new PathFilter("a.a", Op.E, "b.a"),
              Collections.emptyList(),
              false,
              JoinAlgType.NestedLoopJoin);

      RowStream stream = getExecutor().executeBinaryOperator(outerJoin, tableA, tableB, null);
      assertStreamEqual(stream, leftTarget);
    }

    {
      // left & HashJoin
      tableA.reset();
      tableB.reset();
      leftTarget.reset();

      OuterJoin outerJoin =
          new OuterJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              OuterJoinType.LEFT,
              new PathFilter("a.a", Op.E, "b.a"),
              Collections.emptyList(),
              false,
              JoinAlgType.HashJoin);

      RowStream stream = getExecutor().executeBinaryOperator(outerJoin, tableA, tableB, null);
      assertStreamEqual(stream, leftTarget);
    }

    {
      // left & SortedMergeJoin
      tableA.reset();
      tableB.reset();
      leftTarget.reset();

      OuterJoin outerJoin =
          new OuterJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              OuterJoinType.LEFT,
              new PathFilter("a.a", Op.E, "b.a"),
              Collections.emptyList(),
              false,
              JoinAlgType.SortedMergeJoin);

      RowStream stream = getExecutor().executeBinaryOperator(outerJoin, tableA, tableB, null);
      assertStreamEqual(stream, leftTarget);
    }

    {
      // right & NestedLoopJoin
      tableA.reset();
      tableB.reset();
      rightTarget.reset();

      OuterJoin outerJoin =
          new OuterJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              OuterJoinType.RIGHT,
              new PathFilter("a.a", Op.E, "b.a"),
              Collections.emptyList(),
              false,
              JoinAlgType.NestedLoopJoin);

      RowStream stream = getExecutor().executeBinaryOperator(outerJoin, tableA, tableB, null);
      assertStreamEqual(stream, rightTarget);
    }

    {
      // right & HashJoin
      tableA.reset();
      tableB.reset();
      rightTarget.reset();

      OuterJoin outerJoin =
          new OuterJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              OuterJoinType.RIGHT,
              new PathFilter("a.a", Op.E, "b.a"),
              Collections.emptyList(),
              false,
              JoinAlgType.HashJoin);

      RowStream stream = getExecutor().executeBinaryOperator(outerJoin, tableA, tableB, null);
      assertStreamEqual(stream, rightTarget);
    }

    {
      // right & SortedMergeJoin
      tableA.reset();
      tableB.reset();
      rightTarget.reset();

      OuterJoin outerJoin =
          new OuterJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              OuterJoinType.RIGHT,
              new PathFilter("a.a", Op.E, "b.a"),
              Collections.emptyList(),
              false,
              JoinAlgType.SortedMergeJoin);

      RowStream stream = getExecutor().executeBinaryOperator(outerJoin, tableA, tableB, null);
      assertStreamEqual(stream, rightTarget);
    }

    {
      // full & NestedLoopJoin
      tableA.reset();
      tableB.reset();
      fullTarget.reset();

      OuterJoin outerJoin =
          new OuterJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              OuterJoinType.FULL,
              new PathFilter("a.a", Op.E, "b.a"),
              Collections.emptyList(),
              false,
              JoinAlgType.NestedLoopJoin);

      RowStream stream = getExecutor().executeBinaryOperator(outerJoin, tableA, tableB, null);
      assertStreamEqual(stream, fullTarget);
    }

    {
      // full & HashJoin
      tableA.reset();
      tableB.reset();
      fullTarget.reset();

      OuterJoin outerJoin =
          new OuterJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              OuterJoinType.FULL,
              new PathFilter("a.a", Op.E, "b.a"),
              Collections.emptyList(),
              false,
              JoinAlgType.HashJoin);

      RowStream stream = getExecutor().executeBinaryOperator(outerJoin, tableA, tableB, null);
      assertStreamEqual(stream, fullTarget);
    }

    {
      // full & SortedMergeJoin
      tableA.reset();
      tableB.reset();
      fullTarget.reset();

      OuterJoin outerJoin =
          new OuterJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              OuterJoinType.FULL,
              new PathFilter("a.a", Op.E, "b.a"),
              Collections.emptyList(),
              false,
              JoinAlgType.SortedMergeJoin);

      RowStream stream = getExecutor().executeBinaryOperator(outerJoin, tableA, tableB, null);
      assertStreamEqual(stream, fullTarget);
    }
  }

  @Test
  public void testNaturalJoin() throws PhysicalException {
    Table tableA =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("a.a", DataType.INTEGER),
                new Field("a.b", DataType.DOUBLE),
                new Field("a.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(2, 2.1, true),
                Arrays.asList(3, 3.1, false),
                Arrays.asList(4, 4.1, true),
                Arrays.asList(5, 5.1, false),
                Arrays.asList(6, 6.1, true)));

    Table tableB =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("b.a", DataType.INTEGER),
                new Field("b.d", DataType.DOUBLE),
                new Field("b.e", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(1, 1.1, true),
                Arrays.asList(3, 3.1, false),
                Arrays.asList(5, 5.1, true),
                Arrays.asList(7, 7.1, false),
                Arrays.asList(9, 9.1, true)));

    Table target =
        generateTableFromValues(
            false,
            Arrays.asList(
                new Field("a.key", DataType.LONG),
                new Field("a.a", DataType.INTEGER),
                new Field("a.b", DataType.DOUBLE),
                new Field("a.c", DataType.BOOLEAN),
                new Field("b.key", DataType.LONG),
                new Field("b.d", DataType.DOUBLE),
                new Field("b.e", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(2L, 3, 3.1, false, 2L, 3.1, false),
                Arrays.asList(4L, 5, 5.1, false, 3L, 5.1, true)));

    Table leftTarget =
        generateTableFromValues(
            false,
            Arrays.asList(
                new Field("a.key", DataType.LONG),
                new Field("a.a", DataType.INTEGER),
                new Field("a.b", DataType.DOUBLE),
                new Field("a.c", DataType.BOOLEAN),
                new Field("b.key", DataType.LONG),
                new Field("b.d", DataType.DOUBLE),
                new Field("b.e", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(2L, 3, 3.1, false, 2L, 3.1, false),
                Arrays.asList(4L, 5, 5.1, false, 3L, 5.1, true),
                Arrays.asList(1L, 2, 2.1, true, null, null, null),
                Arrays.asList(3L, 4, 4.1, true, null, null, null),
                Arrays.asList(5L, 6, 6.1, true, null, null, null)));

    Table rightTarget =
        generateTableFromValues(
            false,
            Arrays.asList(
                new Field("a.key", DataType.LONG),
                new Field("a.b", DataType.DOUBLE),
                new Field("a.c", DataType.BOOLEAN),
                new Field("b.key", DataType.LONG),
                new Field("b.a", DataType.INTEGER),
                new Field("b.d", DataType.DOUBLE),
                new Field("b.e", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(2L, 3.1, false, 2L, 3, 3.1, false),
                Arrays.asList(4L, 5.1, false, 3L, 5, 5.1, true),
                Arrays.asList(null, null, null, 1L, 1, 1.1, true),
                Arrays.asList(null, null, null, 4L, 7, 7.1, false),
                Arrays.asList(null, null, null, 5L, 9, 9.1, true)));

    {
      // inner & NestedLoopJoin
      tableA.reset();
      tableB.reset();
      target.reset();

      InnerJoin innerJoin =
          new InnerJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              null,
              Collections.emptyList(),
              true,
              JoinAlgType.NestedLoopJoin);

      RowStream stream = getExecutor().executeBinaryOperator(innerJoin, tableA, tableB, null);
      assertStreamEqual(stream, target);
    }

    {
      // inner & HashJoin
      tableA.reset();
      tableB.reset();
      target.reset();

      InnerJoin innerJoin =
          new InnerJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              null,
              Collections.emptyList(),
              true,
              JoinAlgType.HashJoin);

      RowStream stream = getExecutor().executeBinaryOperator(innerJoin, tableA, tableB, null);
      assertStreamEqual(stream, target);
    }

    {
      // inner & SortedMergeJoin
      tableA.reset();
      tableB.reset();
      target.reset();

      InnerJoin innerJoin =
          new InnerJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              null,
              Collections.emptyList(),
              true,
              JoinAlgType.SortedMergeJoin);

      RowStream stream = getExecutor().executeBinaryOperator(innerJoin, tableA, tableB, null);
      assertStreamEqual(stream, target);
    }

    {
      // left & NestedLoopJoin
      tableA.reset();
      tableB.reset();
      leftTarget.reset();

      OuterJoin outerJoin =
          new OuterJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              OuterJoinType.LEFT,
              null,
              Collections.emptyList(),
              true,
              JoinAlgType.NestedLoopJoin);

      RowStream stream = getExecutor().executeBinaryOperator(outerJoin, tableA, tableB, null);
      assertStreamEqual(stream, leftTarget);
    }

    {
      // left & HashJoin
      tableA.reset();
      tableB.reset();
      leftTarget.reset();

      OuterJoin outerJoin =
          new OuterJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              OuterJoinType.LEFT,
              null,
              Collections.emptyList(),
              true,
              JoinAlgType.HashJoin);

      RowStream stream = getExecutor().executeBinaryOperator(outerJoin, tableA, tableB, null);
      assertStreamEqual(stream, leftTarget);
    }

    {
      // left & SortedMergeJoin
      tableA.reset();
      tableB.reset();
      leftTarget.reset();

      OuterJoin outerJoin =
          new OuterJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              OuterJoinType.LEFT,
              null,
              Collections.emptyList(),
              true,
              JoinAlgType.SortedMergeJoin);

      RowStream stream = getExecutor().executeBinaryOperator(outerJoin, tableA, tableB, null);
      assertStreamEqual(stream, leftTarget);
    }

    {
      // right & NestedLoopJoin
      tableA.reset();
      tableB.reset();
      rightTarget.reset();

      OuterJoin outerJoin =
          new OuterJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              OuterJoinType.RIGHT,
              null,
              Collections.emptyList(),
              true,
              JoinAlgType.NestedLoopJoin);

      RowStream stream = getExecutor().executeBinaryOperator(outerJoin, tableA, tableB, null);
      assertStreamEqual(stream, rightTarget);
    }

    {
      // right & HashJoin
      tableA.reset();
      tableB.reset();
      rightTarget.reset();

      OuterJoin outerJoin =
          new OuterJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              OuterJoinType.RIGHT,
              null,
              Collections.emptyList(),
              true,
              JoinAlgType.HashJoin);

      RowStream stream = getExecutor().executeBinaryOperator(outerJoin, tableA, tableB, null);
      assertStreamEqual(stream, rightTarget);
    }

    {
      // right & SortedMergeJoin
      tableA.reset();
      tableB.reset();
      rightTarget.reset();

      OuterJoin outerJoin =
          new OuterJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              OuterJoinType.RIGHT,
              null,
              Collections.emptyList(),
              true,
              JoinAlgType.SortedMergeJoin);

      RowStream stream = getExecutor().executeBinaryOperator(outerJoin, tableA, tableB, null);
      assertStreamEqual(stream, rightTarget);
    }
  }

  @Test
  public void testJoinWithTypeCast() throws PhysicalException {
    Table tableA =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("a.a", DataType.INTEGER),
                new Field("a.b", DataType.DOUBLE),
                new Field("a.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(2, 2.0, true),
                Arrays.asList(3, 3.0, false),
                Arrays.asList(4, 4.0, true),
                Arrays.asList(5, 5.0, false),
                Arrays.asList(6, 6.0, true)));

    Table tableB =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("b.b", DataType.INTEGER),
                new Field("b.d", DataType.DOUBLE),
                new Field("b.e", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(1, 1.0, true),
                Arrays.asList(3, 3.0, false),
                Arrays.asList(5, 5.0, true),
                Arrays.asList(7, 7.0, false),
                Arrays.asList(9, 9.0, true)));

    Table targetInner =
        generateTableFromValues(
            false,
            Arrays.asList(
                new Field("a.key", DataType.LONG),
                new Field("a.a", DataType.INTEGER),
                new Field("a.b", DataType.DOUBLE),
                new Field("a.c", DataType.BOOLEAN),
                new Field("b.key", DataType.LONG),
                new Field("b.b", DataType.INTEGER),
                new Field("b.d", DataType.DOUBLE),
                new Field("b.e", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(2L, 3, 3.0, false, 2L, 3, 3.0, false),
                Arrays.asList(4L, 5, 5.0, false, 3L, 5, 5.0, true)));

    Table usingTargetInner =
        generateTableFromValues(
            false,
            Arrays.asList(
                new Field("a.key", DataType.LONG),
                new Field("a.a", DataType.INTEGER),
                new Field("a.b", DataType.DOUBLE),
                new Field("a.c", DataType.BOOLEAN),
                new Field("b.key", DataType.LONG),
                new Field("b.d", DataType.DOUBLE),
                new Field("b.e", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(2L, 3, 3.0, false, 2L, 3.0, false),
                Arrays.asList(4L, 5, 5.0, false, 3L, 5.0, true)));

    {
      // NestedLoopJoin
      tableA.reset();
      tableB.reset();
      targetInner.reset();

      InnerJoin innerJoin =
          new InnerJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              new PathFilter("a.b", Op.E, "b.b"),
              Collections.emptyList(),
              false,
              JoinAlgType.NestedLoopJoin);

      RowStream stream = getExecutor().executeBinaryOperator(innerJoin, tableA, tableB, null);
      assertStreamEqual(stream, targetInner);
    }

    {
      // HashJoin
      tableA.reset();
      tableB.reset();
      targetInner.reset();

      InnerJoin innerJoin =
          new InnerJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              new PathFilter("a.b", Op.E, "b.b"),
              Collections.emptyList(),
              false,
              JoinAlgType.HashJoin);

      RowStream stream = getExecutor().executeBinaryOperator(innerJoin, tableA, tableB, null);
      assertStreamEqual(stream, targetInner);
    }

    {
      // SortedMergeJoin
      tableA.reset();
      tableB.reset();
      targetInner.reset();

      InnerJoin innerJoin =
          new InnerJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              new PathFilter("a.b", Op.E, "b.b"),
              Collections.emptyList(),
              false,
              JoinAlgType.SortedMergeJoin);

      RowStream stream = getExecutor().executeBinaryOperator(innerJoin, tableA, tableB, null);
      assertStreamEqual(stream, targetInner);
    }

    {
      // NestedLoopJoin
      tableA.reset();
      tableB.reset();
      usingTargetInner.reset();

      InnerJoin innerJoin =
          new InnerJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              null,
              Collections.singletonList("b"),
              false,
              JoinAlgType.NestedLoopJoin);

      RowStream stream = getExecutor().executeBinaryOperator(innerJoin, tableA, tableB, null);
      assertStreamEqual(stream, usingTargetInner);
    }

    {
      // HashJoin
      tableA.reset();
      tableB.reset();
      usingTargetInner.reset();

      InnerJoin innerJoin =
          new InnerJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              null,
              Collections.singletonList("b"),
              false,
              JoinAlgType.HashJoin);

      RowStream stream = getExecutor().executeBinaryOperator(innerJoin, tableA, tableB, null);
      assertStreamEqual(stream, usingTargetInner);
    }

    {
      // SortedMergeJoin
      tableA.reset();
      tableB.reset();
      usingTargetInner.reset();

      InnerJoin innerJoin =
          new InnerJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              null,
              Collections.singletonList("b"),
              false,
              JoinAlgType.SortedMergeJoin);

      RowStream stream = getExecutor().executeBinaryOperator(innerJoin, tableA, tableB, null);
      assertStreamEqual(stream, usingTargetInner);
    }
  }

  @Test
  public void testSingleJoin() throws PhysicalException {
    Table tableA =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("a.a", DataType.INTEGER),
                new Field("a.b", DataType.DOUBLE),
                new Field("a.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(2, 2.0, true),
                Arrays.asList(3, 3.0, false),
                Arrays.asList(4, 4.0, true),
                Arrays.asList(5, 5.0, false),
                Arrays.asList(6, 6.0, true)));

    Table tableB =
        generateTableFromValues(
            true,
            Arrays.asList(new Field("b.b", DataType.INTEGER), new Field("b.e", DataType.BOOLEAN)),
            Collections.singletonList(Arrays.asList(1, true)));

    Table tableC =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("c.a", DataType.INTEGER),
                new Field("c.b", DataType.DOUBLE),
                new Field("c.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(2, 2.0, false),
                Arrays.asList(3, 3.0, true),
                Arrays.asList(4, 4.0, false),
                Arrays.asList(5, 5.0, true),
                Arrays.asList(6, 6.0, false)));

    {
      tableA.reset();
      tableB.reset();

      SingleJoin singleJoin =
          new SingleJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              new BoolFilter(true),
              JoinAlgType.NestedLoopJoin);

      Table target =
          generateTableFromValues(
              true,
              Arrays.asList(
                  new Field("a.a", DataType.INTEGER),
                  new Field("a.b", DataType.DOUBLE),
                  new Field("a.c", DataType.BOOLEAN),
                  new Field("b.b", DataType.INTEGER),
                  new Field("b.e", DataType.BOOLEAN)),
              Arrays.asList(
                  Arrays.asList(2, 2.0, true, 1, true),
                  Arrays.asList(3, 3.0, false, 1, true),
                  Arrays.asList(4, 4.0, true, 1, true),
                  Arrays.asList(5, 5.0, false, 1, true),
                  Arrays.asList(6, 6.0, true, 1, true)));

      RowStream stream = getExecutor().executeBinaryOperator(singleJoin, tableA, tableB, null);
      assertStreamEqual(stream, target);
    }

    {
      tableA.reset();
      tableC.reset();

      SingleJoin singleJoin =
          new SingleJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              new PathFilter("a.b", Op.E, "c.b"),
              JoinAlgType.HashJoin);

      Table target =
          generateTableFromValues(
              true,
              Arrays.asList(
                  new Field("a.a", DataType.INTEGER),
                  new Field("a.b", DataType.DOUBLE),
                  new Field("a.c", DataType.BOOLEAN),
                  new Field("c.a", DataType.INTEGER),
                  new Field("c.b", DataType.DOUBLE),
                  new Field("c.c", DataType.BOOLEAN)),
              Arrays.asList(
                  Arrays.asList(2, 2.0, true, 2, 2.0, false),
                  Arrays.asList(3, 3.0, false, 3, 3.0, true),
                  Arrays.asList(4, 4.0, true, 4, 4.0, false),
                  Arrays.asList(5, 5.0, false, 5, 5.0, true),
                  Arrays.asList(6, 6.0, true, 6, 6.0, false)));

      RowStream stream = getExecutor().executeBinaryOperator(singleJoin, tableA, tableC, null);
      assertStreamEqual(stream, target);
    }
  }

  @Test
  public void testMarkJoin() throws PhysicalException {
    Table tableA =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("a.a", DataType.INTEGER),
                new Field("a.b", DataType.DOUBLE),
                new Field("a.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(3, 3.0, true),
                Arrays.asList(4, 4.0, false),
                Arrays.asList(5, 5.0, true),
                Arrays.asList(6, 6.0, false),
                Arrays.asList(7, 7.0, true)));

    Table tableB =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("b.a", DataType.INTEGER),
                new Field("b.b", DataType.DOUBLE),
                new Field("b.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(1, 1.0, false),
                Arrays.asList(2, 2.0, true),
                Arrays.asList(3, 3.0, false),
                Arrays.asList(4, 4.0, true),
                Arrays.asList(5, 5.0, false)));

    {
      tableA.reset();
      tableB.reset();

      MarkJoin markJoin =
          new MarkJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              new PathFilter("a.b", Op.L, "b.b"),
              "&mark0",
              false,
              JoinAlgType.NestedLoopJoin);

      Table target =
          generateTableFromValues(
              true,
              Arrays.asList(
                  new Field("a.a", DataType.INTEGER),
                  new Field("a.b", DataType.DOUBLE),
                  new Field("a.c", DataType.BOOLEAN),
                  new Field("&mark0", DataType.BOOLEAN)),
              Arrays.asList(
                  Arrays.asList(3, 3.0, true, true),
                  Arrays.asList(4, 4.0, false, true),
                  Arrays.asList(5, 5.0, true, false),
                  Arrays.asList(6, 6.0, false, false),
                  Arrays.asList(7, 7.0, true, false)));

      RowStream stream = getExecutor().executeBinaryOperator(markJoin, tableA, tableB, null);
      assertStreamEqual(stream, target);
    }

    {
      tableA.reset();
      tableB.reset();

      MarkJoin markJoin =
          new MarkJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              new PathFilter("a.b", Op.E, "b.b"),
              "&mark0",
              false,
              JoinAlgType.HashJoin);

      Table target =
          generateTableFromValues(
              true,
              Arrays.asList(
                  new Field("a.a", DataType.INTEGER),
                  new Field("a.b", DataType.DOUBLE),
                  new Field("a.c", DataType.BOOLEAN),
                  new Field("&mark0", DataType.BOOLEAN)),
              Arrays.asList(
                  Arrays.asList(3, 3.0, true, true),
                  Arrays.asList(4, 4.0, false, true),
                  Arrays.asList(5, 5.0, true, true),
                  Arrays.asList(6, 6.0, false, false),
                  Arrays.asList(7, 7.0, true, false)));

      RowStream stream = getExecutor().executeBinaryOperator(markJoin, tableA, tableB, null);
      assertStreamEqual(stream, target);
    }

    {
      tableA.reset();
      tableB.reset();

      MarkJoin markJoin =
          new MarkJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              new PathFilter("a.b", Op.E, "b.b"),
              "&mark0",
              true,
              JoinAlgType.HashJoin);

      Table target =
          generateTableFromValues(
              true,
              Arrays.asList(
                  new Field("a.a", DataType.INTEGER),
                  new Field("a.b", DataType.DOUBLE),
                  new Field("a.c", DataType.BOOLEAN),
                  new Field("&mark0", DataType.BOOLEAN)),
              Arrays.asList(
                  Arrays.asList(3, 3.0, true, false),
                  Arrays.asList(4, 4.0, false, false),
                  Arrays.asList(5, 5.0, true, false),
                  Arrays.asList(6, 6.0, false, true),
                  Arrays.asList(7, 7.0, true, true)));

      RowStream stream = getExecutor().executeBinaryOperator(markJoin, tableA, tableB, null);
      assertStreamEqual(stream, target);
    }
  }

  @Test
  public void testUnion() throws PhysicalException {
    Table tableAHasKey =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("a.a", DataType.DOUBLE),
                new Field("a.b", DataType.INTEGER),
                new Field("a.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(3.0, 3, true),
                Arrays.asList(4.0, 4, false),
                Arrays.asList(5.0, 5, true),
                Arrays.asList(6.0, 6, false),
                Arrays.asList(7.0, 7, true)));

    Table tableBHasKey =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("b.a", DataType.INTEGER),
                new Field("b.b", DataType.BOOLEAN),
                new Field("b.c", DataType.DOUBLE)),
            Arrays.asList(
                Arrays.asList(3, true, 3.0),
                Arrays.asList(4, true, 4.0),
                Arrays.asList(1, false, 1.0),
                Arrays.asList(2, true, 2.0),
                Arrays.asList(5, true, 5.0)));

    Table tableAHasNoKey =
        generateTableFromValues(
            false,
            Arrays.asList(
                new Field("a.a", DataType.DOUBLE),
                new Field("a.b", DataType.INTEGER),
                new Field("a.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(3.0, 3, true),
                Arrays.asList(4.0, 4, false),
                Arrays.asList(5.0, 5, true),
                Arrays.asList(6.0, 6, false),
                Arrays.asList(7.0, 7, true)));

    Table tableBHasNoKey =
        generateTableFromValues(
            false,
            Arrays.asList(
                new Field("b.a", DataType.INTEGER),
                new Field("b.b", DataType.BOOLEAN),
                new Field("b.c", DataType.DOUBLE)),
            Arrays.asList(
                Arrays.asList(3, true, 3.0),
                Arrays.asList(4, true, 4.0),
                Arrays.asList(1, false, 1.0),
                Arrays.asList(2, true, 2.0),
                Arrays.asList(5, true, 5.0)));

    {
      tableAHasKey.reset();
      tableBHasKey.reset();

      Union union =
          new Union(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              Arrays.asList("a.a", "a.b", "a.c"),
              Arrays.asList("b.a", "b.c", "b.b"),
              false);

      Table target =
          generateTableFromValues(
              true,
              Arrays.asList(
                  new Field("a.a", DataType.DOUBLE),
                  new Field("a.b", DataType.INTEGER),
                  new Field("a.c", DataType.BOOLEAN)),
              Arrays.asList(
                  Arrays.asList(3.0, 3, true),
                  Arrays.asList(4.0, 4, false),
                  Arrays.asList(5.0, 5, true),
                  Arrays.asList(6.0, 6, false),
                  Arrays.asList(7.0, 7, true),
                  Arrays.asList(3, 3.0, true),
                  Arrays.asList(4, 4.0, true),
                  Arrays.asList(1, 1.0, false),
                  Arrays.asList(2, 2.0, true),
                  Arrays.asList(5, 5.0, true)));

      RowStream stream =
          getExecutor().executeBinaryOperator(union, tableAHasKey, tableBHasKey, null);
      assertStreamEqual(stream, target);
    }

    {
      tableAHasKey.reset();
      tableBHasKey.reset();

      Union union =
          new Union(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              Arrays.asList("a.a", "a.b", "a.c"),
              Arrays.asList("b.a", "b.c", "b.b"),
              true);

      Table target =
          generateTableFromValues(
              true,
              Arrays.asList(
                  new Field("a.a", DataType.DOUBLE),
                  new Field("a.b", DataType.INTEGER),
                  new Field("a.c", DataType.BOOLEAN)),
              Arrays.asList(
                  Arrays.asList(3.0, 3, true),
                  Arrays.asList(4.0, 4, false),
                  Arrays.asList(5.0, 5, true),
                  Arrays.asList(6.0, 6, false),
                  Arrays.asList(7.0, 7, true),
                  Arrays.asList(4, 4.0, true),
                  Arrays.asList(1, 1.0, false),
                  Arrays.asList(2, 2.0, true),
                  Arrays.asList(5, 5.0, true)));

      RowStream stream =
          getExecutor().executeBinaryOperator(union, tableAHasKey, tableBHasKey, null);
      assertStreamEqual(stream, target);
    }

    {
      tableAHasNoKey.reset();
      tableBHasNoKey.reset();

      Union union =
          new Union(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              Arrays.asList("a.a", "a.b", "a.c"),
              Arrays.asList("b.a", "b.c", "b.b"),
              false);

      Table target =
          generateTableFromValues(
              false,
              Arrays.asList(
                  new Field("a.a", DataType.DOUBLE),
                  new Field("a.b", DataType.INTEGER),
                  new Field("a.c", DataType.BOOLEAN)),
              Arrays.asList(
                  Arrays.asList(3.0, 3, true),
                  Arrays.asList(4.0, 4, false),
                  Arrays.asList(5.0, 5, true),
                  Arrays.asList(6.0, 6, false),
                  Arrays.asList(7.0, 7, true),
                  Arrays.asList(3, 3.0, true),
                  Arrays.asList(4, 4.0, true),
                  Arrays.asList(1, 1.0, false),
                  Arrays.asList(2, 2.0, true),
                  Arrays.asList(5, 5.0, true)));

      RowStream stream =
          getExecutor().executeBinaryOperator(union, tableAHasNoKey, tableBHasNoKey, null);
      assertStreamEqual(stream, target);
    }

    {
      tableAHasNoKey.reset();
      tableBHasNoKey.reset();

      Union union =
          new Union(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              Arrays.asList("a.a", "a.b", "a.c"),
              Arrays.asList("b.a", "b.c", "b.b"),
              true);

      Table target =
          generateTableFromValues(
              false,
              Arrays.asList(
                  new Field("a.a", DataType.DOUBLE),
                  new Field("a.b", DataType.INTEGER),
                  new Field("a.c", DataType.BOOLEAN)),
              Arrays.asList(
                  Arrays.asList(3.0, 3, true),
                  Arrays.asList(4.0, 4, false),
                  Arrays.asList(5.0, 5, true),
                  Arrays.asList(6.0, 6, false),
                  Arrays.asList(7.0, 7, true),
                  Arrays.asList(4, 4.0, true),
                  Arrays.asList(1, 1.0, false),
                  Arrays.asList(2, 2.0, true)));

      RowStream stream =
          getExecutor().executeBinaryOperator(union, tableAHasNoKey, tableBHasNoKey, null);
      assertStreamEqual(stream, target);
    }
  }

  @Test
  public void testExcept() throws PhysicalException {
    Table tableAHasKey =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("a.a", DataType.DOUBLE),
                new Field("a.b", DataType.INTEGER),
                new Field("a.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(4.0, 4, false),
                Arrays.asList(5.0, 5, true),
                Arrays.asList(6.0, 6, false),
                Arrays.asList(6.0, 6, false),
                Arrays.asList(3.0, 3, true)));

    Table tableBHasKey =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("b.a", DataType.INTEGER),
                new Field("b.b", DataType.BOOLEAN),
                new Field("b.c", DataType.DOUBLE)),
            Arrays.asList(
                Arrays.asList(4, true, 4.0),
                Arrays.asList(1, false, 1.0),
                Arrays.asList(2, true, 2.0),
                Arrays.asList(5, true, 5.0),
                Arrays.asList(3, true, 3.0)));

    Table tableAHasNoKey =
        generateTableFromValues(
            false,
            Arrays.asList(
                new Field("a.a", DataType.DOUBLE),
                new Field("a.b", DataType.INTEGER),
                new Field("a.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(3.0, 3, true),
                Arrays.asList(4.0, 4, false),
                Arrays.asList(5.0, 5, true),
                Arrays.asList(6.0, 6, false),
                Arrays.asList(6.0, 6, false)));

    Table tableBHasNoKey =
        generateTableFromValues(
            false,
            Arrays.asList(
                new Field("b.a", DataType.INTEGER),
                new Field("b.b", DataType.BOOLEAN),
                new Field("b.c", DataType.DOUBLE)),
            Arrays.asList(
                Arrays.asList(3, true, 3.0),
                Arrays.asList(4, true, 4.0),
                Arrays.asList(1, false, 1.0),
                Arrays.asList(2, true, 2.0),
                Arrays.asList(5, true, 5.0)));

    {
      tableAHasKey.reset();
      tableBHasKey.reset();

      Except except =
          new Except(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              Arrays.asList("a.a", "a.b", "a.c"),
              Arrays.asList("b.a", "b.c", "b.b"),
              false);

      Table target =
          generateTableFromValues(
              true,
              Arrays.asList(
                  new Field("a.a", DataType.DOUBLE),
                  new Field("a.b", DataType.INTEGER),
                  new Field("a.c", DataType.BOOLEAN)),
              Arrays.asList(
                  Arrays.asList(4.0, 4, false),
                  Arrays.asList(5.0, 5, true),
                  Arrays.asList(6.0, 6, false),
                  Arrays.asList(6.0, 6, false)));

      RowStream stream =
          getExecutor().executeBinaryOperator(except, tableAHasKey, tableBHasKey, null);
      assertStreamEqual(stream, target);
    }

    {
      tableAHasKey.reset();
      tableBHasKey.reset();

      Except except =
          new Except(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              Arrays.asList("a.a", "a.b", "a.c"),
              Arrays.asList("b.a", "b.c", "b.b"),
              true);

      Table target =
          generateTableFromValues(
              true,
              Arrays.asList(
                  new Field("a.a", DataType.DOUBLE),
                  new Field("a.b", DataType.INTEGER),
                  new Field("a.c", DataType.BOOLEAN)),
              Arrays.asList(
                  Arrays.asList(4.0, 4, false),
                  Arrays.asList(5.0, 5, true),
                  Arrays.asList(6.0, 6, false),
                  Arrays.asList(6.0, 6, false)));

      RowStream stream =
          getExecutor().executeBinaryOperator(except, tableAHasKey, tableBHasKey, null);
      assertStreamEqual(stream, target);
    }

    {
      tableAHasNoKey.reset();
      tableBHasNoKey.reset();

      Except except =
          new Except(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              Arrays.asList("a.a", "a.b", "a.c"),
              Arrays.asList("b.a", "b.c", "b.b"),
              false);

      Table target =
          generateTableFromValues(
              false,
              Arrays.asList(
                  new Field("a.a", DataType.DOUBLE),
                  new Field("a.b", DataType.INTEGER),
                  new Field("a.c", DataType.BOOLEAN)),
              Arrays.asList(
                  Arrays.asList(4.0, 4, false),
                  Arrays.asList(6.0, 6, false),
                  Arrays.asList(6.0, 6, false)));

      RowStream stream =
          getExecutor().executeBinaryOperator(except, tableAHasNoKey, tableBHasNoKey, null);
      assertStreamEqual(stream, target);
    }

    {
      tableAHasNoKey.reset();
      tableBHasNoKey.reset();

      Except except =
          new Except(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              Arrays.asList("a.a", "a.b", "a.c"),
              Arrays.asList("b.a", "b.c", "b.b"),
              true);

      Table target =
          generateTableFromValues(
              false,
              Arrays.asList(
                  new Field("a.a", DataType.DOUBLE),
                  new Field("a.b", DataType.INTEGER),
                  new Field("a.c", DataType.BOOLEAN)),
              Arrays.asList(Arrays.asList(4.0, 4, false), Arrays.asList(6.0, 6, false)));

      RowStream stream =
          getExecutor().executeBinaryOperator(except, tableAHasNoKey, tableBHasNoKey, null);
      assertStreamEqual(stream, target);
    }
  }

  @Test
  public void testIntersect() throws PhysicalException {
    Table tableAHasKey =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("a.a", DataType.DOUBLE),
                new Field("a.b", DataType.INTEGER),
                new Field("a.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(3.0, 3, true),
                Arrays.asList(4.0, 4, false),
                Arrays.asList(5.0, 5, true),
                Arrays.asList(6.0, 6, false),
                Arrays.asList(3.0, 3, true)));

    Table tableBHasKey =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("b.a", DataType.INTEGER),
                new Field("b.b", DataType.BOOLEAN),
                new Field("b.c", DataType.DOUBLE)),
            Arrays.asList(
                Arrays.asList(3, true, 3.0),
                Arrays.asList(4, true, 4.0),
                Arrays.asList(5, true, 5.0),
                Arrays.asList(1, false, 1.0),
                Arrays.asList(3, true, 3.0)));

    Table tableAHasNoKey =
        generateTableFromValues(
            false,
            Arrays.asList(
                new Field("a.a", DataType.DOUBLE),
                new Field("a.b", DataType.INTEGER),
                new Field("a.c", DataType.BOOLEAN)),
            Arrays.asList(
                Arrays.asList(3.0, 3, true),
                Arrays.asList(4.0, 4, false),
                Arrays.asList(5.0, 5, true),
                Arrays.asList(6.0, 6, false),
                Arrays.asList(3.0, 3, true)));

    Table tableBHasNoKey =
        generateTableFromValues(
            false,
            Arrays.asList(
                new Field("b.a", DataType.INTEGER),
                new Field("b.b", DataType.BOOLEAN),
                new Field("b.c", DataType.DOUBLE)),
            Arrays.asList(
                Arrays.asList(3, true, 3.0),
                Arrays.asList(4, true, 4.0),
                Arrays.asList(1, false, 1.0),
                Arrays.asList(2, true, 2.0),
                Arrays.asList(5, true, 5.0)));

    {
      tableAHasKey.reset();
      tableBHasKey.reset();

      Intersect intersect =
          new Intersect(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              Arrays.asList("a.a", "a.b", "a.c"),
              Arrays.asList("b.a", "b.c", "b.b"),
              false);

      Table target =
          generateTableFromValues(
              true,
              Arrays.asList(
                  new Field("a.a", DataType.DOUBLE),
                  new Field("a.b", DataType.INTEGER),
                  new Field("a.c", DataType.BOOLEAN)),
              Arrays.asList(
                  Arrays.asList(3.0, 3, true),
                  Arrays.asList(5.0, 5, true),
                  Arrays.asList(3.0, 3, true)));

      RowStream stream =
          getExecutor().executeBinaryOperator(intersect, tableAHasKey, tableBHasKey, null);
      assertStreamEqual(stream, target);
    }

    {
      tableAHasKey.reset();
      tableBHasKey.reset();

      Intersect intersect =
          new Intersect(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              Arrays.asList("a.a", "a.b", "a.c"),
              Arrays.asList("b.a", "b.c", "b.b"),
              true);

      Table target =
          generateTableFromValues(
              true,
              Arrays.asList(
                  new Field("a.a", DataType.DOUBLE),
                  new Field("a.b", DataType.INTEGER),
                  new Field("a.c", DataType.BOOLEAN)),
              Arrays.asList(
                  Arrays.asList(3.0, 3, true),
                  Arrays.asList(5.0, 5, true),
                  Arrays.asList(3.0, 3, true)));

      RowStream stream =
          getExecutor().executeBinaryOperator(intersect, tableAHasKey, tableBHasKey, null);
      assertStreamEqual(stream, target);
    }

    {
      tableAHasNoKey.reset();
      tableBHasNoKey.reset();

      Intersect intersect =
          new Intersect(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              Arrays.asList("a.a", "a.b", "a.c"),
              Arrays.asList("b.a", "b.c", "b.b"),
              false);

      Table target =
          generateTableFromValues(
              false,
              Arrays.asList(
                  new Field("a.a", DataType.DOUBLE),
                  new Field("a.b", DataType.INTEGER),
                  new Field("a.c", DataType.BOOLEAN)),
              Arrays.asList(
                  Arrays.asList(3.0, 3, true),
                  Arrays.asList(5.0, 5, true),
                  Arrays.asList(3.0, 3, true)));

      RowStream stream =
          getExecutor().executeBinaryOperator(intersect, tableAHasNoKey, tableBHasNoKey, null);
      assertStreamEqual(stream, target);
    }

    {
      tableAHasNoKey.reset();
      tableBHasNoKey.reset();

      Intersect intersect =
          new Intersect(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              Arrays.asList("a.a", "a.b", "a.c"),
              Arrays.asList("b.a", "b.c", "b.b"),
              true);

      Table target =
          generateTableFromValues(
              false,
              Arrays.asList(
                  new Field("a.a", DataType.DOUBLE),
                  new Field("a.b", DataType.INTEGER),
                  new Field("a.c", DataType.BOOLEAN)),
              Arrays.asList(Arrays.asList(3.0, 3, true), Arrays.asList(5.0, 5, true)));

      RowStream stream =
          getExecutor().executeBinaryOperator(intersect, tableAHasNoKey, tableBHasNoKey, null);
      assertStreamEqual(stream, target);
    }
  }

  // for debug
  private Table transformToTable(RowStream stream) throws PhysicalException {
    if (stream instanceof Table) {
      return (Table) stream;
    }
    Header header = stream.getHeader();
    List<Row> rows = new ArrayList<>();
    while (stream.hasNext()) {
      rows.add(stream.next());
    }
    stream.close();
    return new Table(header, rows);
  }

  @Test
  public void testDistinct() throws PhysicalException {
    List<Field> fields =
        Arrays.asList(
            new Field("a.a", DataType.LONG),
            new Field("a.b", DataType.BINARY),
            new Field("a.c", DataType.DOUBLE));
    List<List<Object>> expected =
        Arrays.asList(
            Arrays.asList(1L, "x".getBytes(), 1.0),
            Arrays.asList(1L, "y".getBytes(), 1.0),
            Arrays.asList(1L, null, 1.0),
            Arrays.asList(null, "x".getBytes(), 1.0),
            Arrays.asList(null, null, Double.NaN),
            Arrays.asList(null, null, null),
            Arrays.asList(1L, "x".getBytes(), 0.0),
            Arrays.asList(1L, "x".getBytes(), -0.0));
    List<List<Object>> values = new ArrayList<>(expected);
    for (List<Object> row : expected) {
      List<Object> copy = new ArrayList<>(row);
      if (copy.get(1) != null) {
        copy.set(1, ((byte[]) copy.get(1)).clone());
      }
      values.add(copy);
    }

    Distinct distinct = new Distinct(EmptySource.EMPTY_SOURCE, Arrays.asList("a.a", "a.b", "a.c"));
    RowStream stream =
        getExecutor()
            .executeUnaryOperator(distinct, generateTableFromValues(false, fields, values), null);
    assertStreamEqual(stream, generateTableFromValues(false, fields, expected));
  }

  @Test
  public void testSetOperatorsWithDifferentNumericTypes() throws PhysicalException {
    List<Field> fieldsA =
        Arrays.asList(
            new Field("a.a", DataType.LONG),
            new Field("a.b", DataType.FLOAT),
            new Field("a.c", DataType.BINARY));
    List<Field> fieldsB =
        Arrays.asList(
            new Field("b.a", DataType.DOUBLE),
            new Field("b.b", DataType.DOUBLE),
            new Field("b.c", DataType.BINARY));
    byte[] x = "x".getBytes();
    List<List<Object>> valuesA =
        Arrays.asList(
            Arrays.asList(1L, 0.1f, x),
            Arrays.asList(1L, 0.2f, x),
            Arrays.asList(1L, 0.1f, x),
            Arrays.asList(null, 0.1f, x),
            Arrays.asList(1L, Float.POSITIVE_INFINITY, x));
    // 右侧有重复的行，且与左侧的类型不同
    List<List<Object>> valuesB =
        Arrays.asList(
            Arrays.asList(1.0, 0.1, x.clone()),
            Arrays.asList(1.0, 0.3, x.clone()),
            Arrays.asList(1.0, 0.3, x.clone()),
            Arrays.asList(null, 0.1, x.clone()));

    // 只检查去重后的行数，不涉及两侧类型不同时结果列的类型
    Union union =
        new Union(
            EmptySource.EMPTY_SOURCE,
            EmptySource.EMPTY_SOURCE,
            names(fieldsA),
            names(fieldsB),
            true);
    Table tableA = generateTableFromValues(false, fieldsA, valuesA);
    Table tableB = generateTableFromValues(false, fieldsB, valuesB);
    assertRowCount(5, getExecutor().executeBinaryOperator(union, tableA, tableB, null));
    assertSetOperator(
        new Except(
            EmptySource.EMPTY_SOURCE,
            EmptySource.EMPTY_SOURCE,
            names(fieldsA),
            names(fieldsB),
            true),
        generateTableFromValues(false, fieldsA, valuesA),
        generateTableFromValues(false, fieldsB, valuesB),
        Arrays.asList(valuesA.get(1), valuesA.get(4)));
    assertSetOperator(
        new Intersect(
            EmptySource.EMPTY_SOURCE,
            EmptySource.EMPTY_SOURCE,
            names(fieldsA),
            names(fieldsB),
            true),
        generateTableFromValues(false, fieldsA, valuesA),
        generateTableFromValues(false, fieldsB, valuesB),
        Arrays.asList(valuesA.get(0), valuesA.get(3)));
  }

  /** 第一列只有几种值时，不能让每一行都与之前的行逐一比较。只用第一列计算哈希时，每种算子都要十几秒以上 */
  @Test
  public void testDuplicatesWithFewValuesInFirstColumn() {
    int size = 50000;
    List<Field> fields =
        Arrays.asList(new Field("a.a", DataType.LONG), new Field("a.b", DataType.LONG));
    List<List<Object>> values = new ArrayList<>();
    for (int i = 0; i < size; i++) {
      values.add(Arrays.asList((long) i % 5, (long) i));
    }
    List<String> names = names(fields);
    EmptySource source = EmptySource.EMPTY_SOURCE;
    Duration timeout = Duration.ofSeconds(5);

    assertTimeoutPreemptively(
        timeout,
        () ->
            assertRowCount(
                size,
                getExecutor()
                    .executeUnaryOperator(
                        new Distinct(source, names),
                        generateTableFromValues(false, fields, values),
                        null)));
    for (BinaryOperator operator :
        Arrays.asList(
            new Union(source, source, names, names, true),
            new Except(source, source, names, names, true),
            new Intersect(source, source, names, names, true))) {
      assertTimeoutPreemptively(
          timeout,
          () ->
              assertRowCount(
                  operator instanceof Except ? 0 : size,
                  getExecutor()
                      .executeBinaryOperator(
                          operator,
                          generateTableFromValues(false, fields, values),
                          generateTableFromValues(false, fields, values),
                          null)));
    }
  }

  private void assertSetOperator(
      BinaryOperator operator, Table tableA, Table tableB, List<List<Object>> expected)
      throws PhysicalException {
    List<Field> fields = tableA.getHeader().getFields();
    RowStream stream = getExecutor().executeBinaryOperator(operator, tableA, tableB, null);
    assertStreamEqual(stream, generateTableFromValues(false, fields, expected));
  }

  private static void assertRowCount(int expected, RowStream stream) throws PhysicalException {
    int count = 0;
    while (stream.hasNext()) {
      stream.next();
      count++;
    }
    assertEquals(expected, count);
  }

  private static List<String> names(List<Field> fields) {
    List<String> names = new ArrayList<>();
    fields.forEach(field -> names.add(field.getName()));
    return names;
  }

  @Test
  public void testProjectWithPattern() throws PhysicalException {
    Table table = generateTableForUnaryOperator(true);
    Project project =
        new Project(EmptySource.EMPTY_SOURCE, Collections.singletonList("a.a.*"), null);
    RowStream stream = getExecutor().executeUnaryOperator(project, table, null);

    Header targetHeader = stream.getHeader();
    assertTrue(targetHeader.hasKey());
    assertEquals(2, targetHeader.getFields().size());
    assertEquals("a.a.b", targetHeader.getFields().get(0).getFullName());
    assertEquals(DataType.INTEGER, targetHeader.getFields().get(0).getType());
    assertEquals("a.a.b", targetHeader.getFields().get(0).getFullName());
    assertEquals(DataType.INTEGER, targetHeader.getFields().get(1).getType());

    int index = 0;
    while (stream.hasNext()) {
      Row targetRow = stream.next();
      Row row = table.getRow(index);
      assertEquals(row.getKey(), targetRow.getKey());
      assertEquals(row.getValue(0), targetRow.getValue(0));
      assertEquals(row.getValue(2), targetRow.getValue(1));
      index++;
    }
    assertEquals(table.getRowSize(), index);
  }

  @Test
  public void testReorder() throws PhysicalException {
    Table table = generateTableForUnaryOperator(true);

    // without wildcast
    {
      table.reset();
      Reorder reorder =
          new Reorder(EmptySource.EMPTY_SOURCE, Arrays.asList("a.a.b", "a.a.c", "a.b.c"));
      RowStream stream = getExecutor().executeUnaryOperator(reorder, table, null);
      Header targetHeader = stream.getHeader();
      assertTrue(targetHeader.hasKey());
      assertEquals(3, targetHeader.getFields().size());
      assertEquals("a.a.b", targetHeader.getFields().get(0).getFullName());
      assertEquals(DataType.INTEGER, targetHeader.getFields().get(0).getType());
      assertEquals("a.a.c", targetHeader.getFields().get(1).getFullName());
      assertEquals(DataType.INTEGER, targetHeader.getFields().get(1).getType());
      assertEquals("a.b.c", targetHeader.getFields().get(2).getFullName());
      assertEquals(DataType.INTEGER, targetHeader.getFields().get(2).getType());

      int index = 0;
      while (stream.hasNext()) {
        Row targetRow = stream.next();
        assertEquals(index, targetRow.getKey());
        assertEquals(index, targetRow.getValue(0));
        assertEquals(index + 2, targetRow.getValue(1));
        assertEquals(index + 1, targetRow.getValue(2));
        index++;
      }
      assertEquals(table.getRowSize(), index);
    }

    // with wildcast 1
    {
      table.reset();
      Reorder reorder = new Reorder(EmptySource.EMPTY_SOURCE, Arrays.asList("a.a.*", "a.b.c"));
      RowStream stream = getExecutor().executeUnaryOperator(reorder, table, null);
      Header targetHeader = stream.getHeader();
      assertTrue(targetHeader.hasKey());
      assertEquals(3, targetHeader.getFields().size());
      assertEquals("a.a.b", targetHeader.getFields().get(0).getFullName());
      assertEquals(DataType.INTEGER, targetHeader.getFields().get(0).getType());
      assertEquals("a.a.c", targetHeader.getFields().get(1).getFullName());
      assertEquals(DataType.INTEGER, targetHeader.getFields().get(1).getType());
      assertEquals("a.b.c", targetHeader.getFields().get(2).getFullName());
      assertEquals(DataType.INTEGER, targetHeader.getFields().get(2).getType());

      int index = 0;
      while (stream.hasNext()) {
        Row targetRow = stream.next();
        assertEquals(index, targetRow.getKey());
        assertEquals(index, targetRow.getValue(0));
        assertEquals(index + 2, targetRow.getValue(1));
        assertEquals(index + 1, targetRow.getValue(2));
        index++;
      }
      assertEquals(table.getRowSize(), index);
    }

    // with wildcast 2
    {
      table.reset();
      Reorder reorder = new Reorder(EmptySource.EMPTY_SOURCE, Arrays.asList("a.*", "a.b.c"));
      RowStream stream = getExecutor().executeUnaryOperator(reorder, table, null);
      Header targetHeader = stream.getHeader();
      assertTrue(targetHeader.hasKey());
      assertEquals(4, targetHeader.getFields().size());
      assertEquals("a.a.b", targetHeader.getFields().get(0).getFullName());
      assertEquals(DataType.INTEGER, targetHeader.getFields().get(0).getType());
      assertEquals("a.a.c", targetHeader.getFields().get(1).getFullName());
      assertEquals(DataType.INTEGER, targetHeader.getFields().get(1).getType());
      assertEquals("a.b.c", targetHeader.getFields().get(2).getFullName());
      assertEquals(DataType.INTEGER, targetHeader.getFields().get(2).getType());
      assertEquals("a.b.c", targetHeader.getFields().get(3).getFullName());
      assertEquals(DataType.INTEGER, targetHeader.getFields().get(3).getType());

      int index = 0;
      while (stream.hasNext()) {
        Row targetRow = stream.next();
        assertEquals(index, targetRow.getKey());
        assertEquals(index, targetRow.getValue(0));
        assertEquals(index + 2, targetRow.getValue(1));
        assertEquals(index + 1, targetRow.getValue(2));
        assertEquals(index + 1, targetRow.getValue(3));
        index++;
      }
      assertEquals(table.getRowSize(), index);
    }
  }

  @Test
  public void testProjectWithoutPattern() throws PhysicalException {
    Table table = generateTableForUnaryOperator(true);
    Project project =
        new Project(EmptySource.EMPTY_SOURCE, Collections.singletonList("a.a.b"), null);
    RowStream stream = getExecutor().executeUnaryOperator(project, table, null);

    Header targetHeader = stream.getHeader();
    assertTrue(targetHeader.hasKey());
    assertEquals(1, targetHeader.getFields().size());
    assertEquals("a.a.b", targetHeader.getFields().get(0).getFullName());
    assertEquals(DataType.INTEGER, targetHeader.getFields().get(0).getType());

    int index = 0;
    while (stream.hasNext()) {
      Row targetRow = stream.next();
      Row row = table.getRow(index);
      assertEquals(row.getKey(), targetRow.getKey());
      assertEquals(row.getValue(0), targetRow.getValue(0));
      index++;
    }
    assertEquals(table.getRowSize(), index);
  }

  @Test
  public void testProjectWithMixedPattern() throws PhysicalException {
    Table table = generateTableForUnaryOperator(true);
    Project project = new Project(EmptySource.EMPTY_SOURCE, Arrays.asList("a.*.c", "a.a.b"), null);
    RowStream stream = getExecutor().executeUnaryOperator(project, table, null);

    Header targetHeader = stream.getHeader();
    assertTrue(targetHeader.hasKey());
    assertEquals(3, targetHeader.getFields().size());
    for (Field field : table.getHeader().getFields()) {
      assertTrue(targetHeader.getFields().contains(field));
    }

    int index = 0;
    while (stream.hasNext()) {
      Row targetRow = stream.next();
      Row row = table.getRow(index);
      assertEquals(row.getKey(), targetRow.getKey());
      for (int i = 0; i < 3; i++) {
        assertEquals(row.getValue(i), targetRow.getValue(i));
      }
      index++;
    }
    assertEquals(table.getRowSize(), index);
  }

  @Test
  public void testSelectWithTimeFilter() throws PhysicalException {
    Table table = generateTableForUnaryOperator(true);
    Filter filter = new KeyFilter(Op.GE, 5);
    Select select = new Select(EmptySource.EMPTY_SOURCE, filter, null);
    RowStream stream = getExecutor().executeUnaryOperator(select, table, null);

    assertEquals(table.getHeader(), stream.getHeader());

    int index = 5;
    while (stream.hasNext()) {
      assertEquals(table.getRow(index), stream.next());
      index++;
    }
    assertEquals(table.getRowSize(), index);
  }

  @Test
  public void testSelectWithValueFilter() throws PhysicalException {
    Table table = generateTableForUnaryOperator(true);
    Filter filter = new ValueFilter("a.a.b", Op.NE, new Value(3));
    Select select = new Select(EmptySource.EMPTY_SOURCE, filter, null);
    RowStream stream = getExecutor().executeUnaryOperator(select, table, null);

    assertEquals(table.getHeader(), stream.getHeader());

    int index = 0;
    while (stream.hasNext()) {
      assertEquals(table.getRow(index), stream.next());
      index++;
      if (index == 3) {
        index++;
      }
    }
    assertEquals(table.getRowSize(), index);
  }

  @Test
  public void testSelectWithCompoundFilter() throws PhysicalException {
    Table table = generateTableForUnaryOperator(true);
    Filter filter =
        new AndFilter(
            Arrays.asList(new KeyFilter(Op.LE, 5), new ValueFilter("a.a.b", Op.NE, new Value(3))));
    Select select = new Select(EmptySource.EMPTY_SOURCE, filter, null);
    RowStream stream = getExecutor().executeUnaryOperator(select, table, null);

    assertEquals(table.getHeader(), stream.getHeader());

    int index = 0;
    while (stream.hasNext()) {
      assertEquals(table.getRow(index), stream.next());
      index++;
      if (index == 3) {
        index++;
      }
    }
    assertEquals(6, index);
  }

  @Test
  public void testSortByTimeAsc() throws PhysicalException {
    Table table = generateTableForUnaryOperator(true);
    Sort sort =
        new Sort(
            EmptySource.EMPTY_SOURCE,
            Collections.singletonList(new KeyExpression(SQLConstant.KEY)),
            Collections.singletonList(Sort.SortType.ASC));
    RowStream stream = getExecutor().executeUnaryOperator(sort, table, null);
    assertEquals(table.getHeader(), stream.getHeader());
    int index = 0;
    while (stream.hasNext()) {
      Row targetRow = stream.next();
      Row row = table.getRow(index);
      assertEquals(row, targetRow);
      index++;
    }
    assertEquals(table.getRowSize(), index);
  }

  @Test
  public void testSortByTimeDesc() throws PhysicalException {
    Table table = generateTableForUnaryOperator(true);
    Table copyTable = generateTableForUnaryOperator(true);
    Sort sort =
        new Sort(
            EmptySource.EMPTY_SOURCE,
            Collections.singletonList(new KeyExpression(SQLConstant.KEY)),
            Collections.singletonList(Sort.SortType.DESC));
    RowStream stream = getExecutor().executeUnaryOperator(sort, copyTable, null);
    assertEquals(table.getHeader(), stream.getHeader());
    int index = table.getRowSize();
    while (stream.hasNext()) {
      index--;
      Row targetRow = stream.next();
      Row row = table.getRow(index);
      assertEquals(row, targetRow);
    }
    assertEquals(0, index);
  }

  @Test
  public void testLimit() throws PhysicalException {
    Table table = generateTableForUnaryOperator(true);
    Limit limit = new Limit(EmptySource.EMPTY_SOURCE, 5, 2);
    RowStream stream = getExecutor().executeUnaryOperator(limit, table, null);
    assertEquals(table.getHeader(), stream.getHeader());
    int index = 2;
    while (stream.hasNext()) {
      Row targetRow = stream.next();
      Row row = table.getRow(index);
      assertEquals(row, targetRow);
      index++;
    }
    assertEquals(7, index);
  }

  @Test
  public void testLimitWithOutOfRangeA() throws PhysicalException {
    Table table = generateTableForUnaryOperator(true);
    Limit limit = new Limit(EmptySource.EMPTY_SOURCE, 100, 2);
    RowStream stream = getExecutor().executeUnaryOperator(limit, table, null);
    assertEquals(table.getHeader(), stream.getHeader());
    int index = 2;
    while (stream.hasNext()) {
      Row targetRow = stream.next();
      Row row = table.getRow(index);
      assertEquals(row, targetRow);
      index++;
    }
    assertEquals(table.getRowSize(), index);
  }

  @Test
  public void testLimitWithOutOfRangeB() throws PhysicalException {
    Table table = generateTableForUnaryOperator(true);
    Limit limit = new Limit(EmptySource.EMPTY_SOURCE, 100, 200);
    RowStream stream = getExecutor().executeUnaryOperator(limit, table, null);
    assertEquals(table.getHeader(), stream.getHeader());
    assertFalse(stream.hasNext());
  }

  @Test
  public void testDownsample() throws PhysicalException {
    Table table = generateTableForUnaryOperator(true);

    FunctionParams params =
        new FunctionParams(Collections.singletonList(new BaseExpression("a.a.b")));

    Downsample downsample =
        new Downsample(
            EmptySource.EMPTY_SOURCE,
            3,
            3,
            Collections.singletonList(new FunctionCall(Avg.getInstance(), params)),
            new KeyRange(0, 11));
    RowStream stream = getExecutor().executeUnaryOperator(downsample, table, null);

    Header targetHeader = stream.getHeader();
    assertTrue(targetHeader.hasKey());
    assertEquals(3, targetHeader.getFields().size());
    assertEquals(WINDOW_START_COL, targetHeader.getFields().get(0).getFullName());
    assertEquals(WINDOW_END_COL, targetHeader.getFields().get(1).getFullName());
    assertEquals("avg(a.a.b)", targetHeader.getFields().get(2).getFullName());
    assertEquals(DataType.DOUBLE, targetHeader.getFields().get(2).getType());

    int index = 0;
    while (stream.hasNext()) {
      Row targetRow = stream.next();
      int sum = 0;
      int cnt = 0;
      while (cnt < 3 && index + cnt < table.getRowSize()) {
        sum += (int) table.getRow(index + cnt).getValue("a.a.b");
        cnt++;
      }
      assertEquals(sum * 1.0 / cnt, (double) targetRow.getValue(2), 0.01);
      index += cnt;
    }
    assertEquals(table.getRowSize(), index);
  }

  @Test
  public void testDownsampleWithoutTimestamp() throws PhysicalException {
    assertThrows(
        InvalidOperatorParameterException.class,
        () -> {
          Table table = generateTableForUnaryOperator(false);

          FunctionParams params =
              new FunctionParams(Collections.singletonList(new BaseExpression("a.a.b")));

          Downsample downsample =
              new Downsample(
                  EmptySource.EMPTY_SOURCE,
                  3,
                  3,
                  Collections.singletonList(new FunctionCall(Max.getInstance(), params)),
                  new KeyRange(0, 11));
          getExecutor().executeUnaryOperator(downsample, table, null);
          fail();
        });
  }

  @Test
  public void testMappingTransform() throws PhysicalException {
    Table table = generateTableForUnaryOperator(false);

    FunctionParams params =
        new FunctionParams(Collections.singletonList(new BaseExpression("a.a.b")));

    MappingTransform mappingTransform =
        new MappingTransform(
            EmptySource.EMPTY_SOURCE,
            Collections.singletonList(new FunctionCall(Last.getInstance(), params)));

    RowStream stream = getExecutor().executeUnaryOperator(mappingTransform, table, null);

    Header targetHeader = stream.getHeader();
    assertTrue(targetHeader.hasKey());
    assertEquals(2, targetHeader.getFields().size());
    assertEquals("path", targetHeader.getFields().get(0).getFullName());
    assertEquals(DataType.BINARY, targetHeader.getFields().get(0).getType());
    assertEquals("value", targetHeader.getFields().get(1).getFullName());
    assertEquals(DataType.BINARY, targetHeader.getFields().get(1).getType());

    assertTrue(stream.hasNext());

    Row targetRow = stream.next();
    Row row = table.getRow(table.getRowSize() - 1);
    assertEquals(row.getKey(), targetRow.getKey());
    assertEquals("a.a.b", targetRow.getAsValue("path").getBinaryVAsString());
    assertEquals("9", targetRow.getAsValue("value").getBinaryVAsString());
    assertFalse(stream.hasNext());
  }

  @Test
  public void testSetTransform() throws PhysicalException {
    Table table = generateTableForUnaryOperator(false);

    FunctionParams params =
        new FunctionParams(Collections.singletonList(new BaseExpression("a.a.b")));

    SetTransform setTransform =
        new SetTransform(
            EmptySource.EMPTY_SOURCE,
            Collections.singletonList(new FunctionCall(Avg.getInstance(), params)));

    RowStream stream = getExecutor().executeUnaryOperator(setTransform, table, null);

    Header targetHeader = stream.getHeader();
    assertFalse(targetHeader.hasKey());
    assertEquals(1, targetHeader.getFields().size());
    assertEquals("avg(a.a.b)", targetHeader.getFields().get(0).getFullName());
    assertEquals(DataType.DOUBLE, targetHeader.getFields().get(0).getType());

    assertTrue(stream.hasNext());

    Row targetRow = stream.next();

    int sum = 0;
    int cnt = 0;
    while (cnt < table.getRowSize()) {
      sum += (int) table.getRow(cnt).getValue("a.a.b");
      cnt++;
    }
    assertEquals(sum * 1.0 / cnt, (double) targetRow.getValue(0), 0.01);

    assertFalse(stream.hasNext());
  }

  @Test
  public void testGroupByWithEmptyInput() throws PhysicalException {
    BaseExpression v = new BaseExpression("a.v");
    List<FunctionCall> functionCalls =
        Arrays.asList(
            new FunctionCall(Sum.getInstance(), new FunctionParams(v)),
            new FunctionCall(Avg.getInstance(), new FunctionParams(v)),
            new FunctionCall(Count.getInstance(), new FunctionParams(new BaseExpression("a.name"))),
            new FunctionCall(Max.getInstance(), new FunctionParams(new BaseExpression("a.name"))),
            new FunctionCall(
                Sum.getInstance(),
                new FunctionParams(
                    new BinaryExpression(v, new ConstantExpression(0.5D), Operator.STAR))),
            new FunctionCall(
                Count.getInstance(),
                new FunctionParams(Collections.singletonList(v), null, null, true)));

    RowStream result = executeGroupByWithEmptyInput(functionCalls);
    assertFalse(result.getHeader().hasKey());
    assertEquals(
        Arrays.asList(
            new Field("a.k", DataType.LONG),
            new Field("sum(a.v)", DataType.LONG),
            new Field("avg(a.v)", DataType.DOUBLE),
            new Field("count(a.name)", DataType.LONG),
            new Field("max(a.name)", DataType.BINARY),
            new Field("sum(a.v × 0.50000)", DataType.DOUBLE),
            new Field("count(distinct a.v)", DataType.LONG)),
        result.getHeader().getFields());
    assertFalse(result.hasNext());
  }

  @Test
  public void testHashJoinWithEmptyGroupBy() throws PhysicalException {
    RowStream groupByResult =
        executeGroupByWithEmptyInput(
            Collections.singletonList(
                new FunctionCall(
                    Sum.getInstance(), new FunctionParams(new BaseExpression("a.v")))));
    Table table =
        generateTableFromValues(
            false,
            Collections.singletonList(new Field("b.k", DataType.LONG)),
            Collections.singletonList(Collections.singletonList(1L)));

    InnerJoin innerJoin =
        new InnerJoin(
            EmptySource.EMPTY_SOURCE,
            EmptySource.EMPTY_SOURCE,
            null,
            null,
            new PathFilter("a.k", Op.E, "b.k"),
            Collections.emptyList(),
            false,
            JoinAlgType.HashJoin);
    RowStream result = getExecutor().executeBinaryOperator(innerJoin, groupByResult, table, null);
    assertEquals(
        Arrays.asList(
            new Field("a.k", DataType.LONG),
            new Field("sum(a.v)", DataType.LONG),
            new Field("b.k", DataType.LONG)),
        result.getHeader().getFields());
    assertFalse(result.hasNext());
  }

  private RowStream executeGroupByWithEmptyInput(List<FunctionCall> functionCalls)
      throws PhysicalException {
    Table table =
        generateTableFromValues(
            true,
            Arrays.asList(
                new Field("a.k", DataType.LONG),
                new Field("a.v", DataType.LONG),
                new Field("a.name", DataType.BINARY)),
            Collections.emptyList());
    GroupBy groupBy =
        new GroupBy(
            EmptySource.EMPTY_SOURCE,
            Collections.singletonList(new BaseExpression("a.k")),
            functionCalls);
    return getExecutor().executeUnaryOperator(groupBy, table, null);
  }

  private static final List<Field> FIELDS_WITH_TYPES =
      Arrays.asList(
          new Field("a.k", DataType.LONG),
          new Field("a.v", DataType.LONG),
          new Field("a.s", DataType.BINARY));

  private Table tableWithTypes(List<List<Object>> values) {
    return generateTableFromValues(true, FIELDS_WITH_TYPES, values);
  }

  private static BinaryExpression binary(String path, Operator operator, Object constant) {
    return new BinaryExpression(
        new BaseExpression(path), new ConstantExpression(constant), operator);
  }

  private static FunctionCall arithmetic(Expression expression) {
    return new FunctionCall(ArithmeticExpr.getInstance(), new FunctionParams(expression));
  }

  private static FunctionCall withArgs(Function function, String path, Object... args) {
    return new FunctionCall(
        function,
        new FunctionParams(
            Collections.singletonList(new BaseExpression(path)),
            Arrays.asList(args),
            new HashMap<>()));
  }

  private static List<FunctionCall> rowFunctionCalls() {
    return Arrays.asList(
        arithmetic(new BaseExpression("a.k")),
        arithmetic(new BaseExpression("a.*")),
        arithmetic(new KeyExpression(SQLConstant.KEY)),
        arithmetic(binary("a.k", Operator.PLUS, 1L)),
        arithmetic(binary("a.k", Operator.DIV, 2L)),
        arithmetic(binary("a.v", Operator.STAR, 0.5D)),
        new FunctionCall(
            Ratio.getInstance(),
            new FunctionParams(
                Arrays.asList(new BaseExpression("a.k"), new BaseExpression("a.v")))),
        withArgs(SubString.getInstance(), "a.s", 1L, 2L),
        withArgs(Extract.getInstance(), "a.k", "year".getBytes()));
  }

  /** The columns of a result do not depend on whether there are rows. */
  @Test
  public void testRowTransformWithEmptyInput() throws PhysicalException {
    RowTransform rowTransform = new RowTransform(EmptySource.EMPTY_SOURCE, rowFunctionCalls());
    Table table = tableWithTypes(Collections.singletonList(Arrays.asList(1L, 2L, "s".getBytes())));
    Header header = getExecutor().executeUnaryOperator(rowTransform, table, null).getHeader();
    assertEquals(11, header.getFieldSize());

    RowStream result =
        getExecutor()
            .executeUnaryOperator(rowTransform, tableWithTypes(Collections.emptyList()), null);
    assertEquals(header, result.getHeader());
    assertFalse(result.hasNext());

    // a column without data may be missing in the input, operators above still refer to the result
    FunctionCall missing = arithmetic(binary("a.unknown", Operator.PLUS, 1L));
    FunctionCall missingColumn = arithmetic(new BaseExpression("a.unknown"));
    result =
        getExecutor()
            .executeUnaryOperator(
                new RowTransform(
                    EmptySource.EMPTY_SOURCE,
                    Arrays.asList(arithmetic(new BaseExpression("a.k")), missing, missingColumn)),
                tableWithTypes(Collections.emptyList()),
                null);
    assertEquals(
        Arrays.asList(new Field("a.k", DataType.LONG), new Field("a.unknown + 1", DataType.DOUBLE)),
        result.getHeader().getFields());
    assertFalse(result.hasNext());

    // the same if there are rows, but none of them has a result
    result =
        getExecutor()
            .executeUnaryOperator(
                new RowTransform(EmptySource.EMPTY_SOURCE, Collections.singletonList(missing)),
                tableWithTypes(Collections.singletonList(Arrays.asList(1L, 2L, null))),
                null);
    assertEquals(
        Collections.singletonList(new Field("a.unknown + 1", DataType.DOUBLE)),
        result.getHeader().getFields());
    assertFalse(result.hasNext());
  }

  /** The result of NULL is NULL, in the same columns as for other values. */
  @Test
  public void testRowTransformWithNullArguments() throws PhysicalException {
    List<Object> nulls = Arrays.asList(null, null, null);
    List<Object> divisorIsZero = Arrays.asList(4L, 0L, "text".getBytes());
    List<Object> values = Arrays.asList(4L, 2L, "text".getBytes());
    RowStream result =
        getExecutor()
            .executeUnaryOperator(
                new RowTransform(EmptySource.EMPTY_SOURCE, rowFunctionCalls()),
                tableWithTypes(Arrays.asList(nulls, divisorIsZero, values)),
                null);
    Header header = result.getHeader();
    assertEquals(11, header.getFieldSize());

    Row row = result.next();
    for (Field field : header.getFields()) {
      Object expected = field.getName().equals(SQLConstant.KEY) ? (Object) 1L : null;
      assertEquals(expected, row.getValue(field), field.getName());
    }
    row = result.next();
    assertEquals(null, row.getValue("ratio(a.k, a.v)"));
    assertEquals(1970, row.getValue("extract(a.k, year)"));
    row = result.next();
    assertEquals(2D, row.getValue("ratio(a.k, a.v)"));
    assertEquals(2D, row.getValue("a.k ÷ 2"));
    assertEquals("te", new String((byte[]) row.getValue("substring(a.s, 1, 2)")));
    assertFalse(result.hasNext());
  }

  /** The first row decides on the columns, also if it is NULL. */
  @Test
  public void testDivisionOfNull() throws PhysicalException {
    RowStream result =
        getExecutor()
            .executeUnaryOperator(
                new RowTransform(
                    EmptySource.EMPTY_SOURCE,
                    Collections.singletonList(arithmetic(binary("a.v", Operator.DIV, 2L)))),
                tableWithTypes(
                    Arrays.asList(Arrays.asList(1L, null, null), Arrays.asList(2L, 3L, null))),
                null);
    assertEquals(DataType.DOUBLE, result.getHeader().getField(0).getType());
    assertEquals(null, result.next().getValue(0));
    assertEquals(1.5D, result.next().getValue(0));
  }

  @Test
  public void testHashJoinWithEmptyRowTransform() throws PhysicalException {
    RowStream left =
        getExecutor()
            .executeUnaryOperator(
                new RowTransform(
                    EmptySource.EMPTY_SOURCE,
                    Collections.singletonList(arithmetic(binary("a.k", Operator.PLUS, 1L)))),
                tableWithTypes(Collections.emptyList()),
                null);
    Table right =
        generateTableFromValues(
            false,
            Collections.singletonList(new Field("b.k", DataType.LONG)),
            Collections.singletonList(Collections.singletonList(1L)));
    InnerJoin innerJoin =
        new InnerJoin(
            EmptySource.EMPTY_SOURCE,
            EmptySource.EMPTY_SOURCE,
            null,
            null,
            new PathFilter("a.k + 1", Op.E, "b.k"),
            Collections.emptyList(),
            false,
            JoinAlgType.HashJoin);
    RowStream result = getExecutor().executeBinaryOperator(innerJoin, left, right, null);
    assertEquals(
        Arrays.asList(new Field("a.k + 1", DataType.LONG), new Field("b.k", DataType.LONG)),
        result.getHeader().getFields());
    assertFalse(result.hasNext());
  }

  @Test
  public void testDownsampleWithEmptyInput() throws PhysicalException {
    List<FunctionCall> functionCalls =
        Arrays.asList(
            new FunctionCall(Sum.getInstance(), new FunctionParams(new BaseExpression("a.v"))),
            new FunctionCall(Max.getInstance(), new FunctionParams(new BaseExpression("a.s"))),
            new FunctionCall(
                Sum.getInstance(), new FunctionParams(binary("a.v", Operator.STAR, 0.5D))));
    KeyRange unset = new KeyRange(Long.MIN_VALUE + 1, Long.MAX_VALUE);
    for (KeyRange range : Arrays.asList(new KeyRange(0, 6), unset)) {
      Downsample downsample = new Downsample(EmptySource.EMPTY_SOURCE, 2, 2, functionCalls, range);
      Table table =
          tableWithTypes(Collections.singletonList(Arrays.asList(1L, 2L, "s".getBytes())));
      Header header = getExecutor().executeUnaryOperator(downsample, table, null).getHeader();
      assertEquals(5, header.getFieldSize());

      RowStream result =
          getExecutor()
              .executeUnaryOperator(downsample, tableWithTypes(Collections.emptyList()), null);
      assertEquals(header, result.getHeader());
      assertFalse(result.hasNext());
    }
  }

  /** The rows of one side are kept, filled up with as many NULLs as the other side has columns. */
  @Test
  public void testOuterJoinWithEmptySide() throws PhysicalException {
    List<List<Object>> rows = Arrays.asList(Arrays.asList(1L, 10L), Arrays.asList(2L, 20L));
    for (JoinAlgType algorithm :
        Arrays.asList(
            JoinAlgType.NestedLoopJoin, JoinAlgType.HashJoin, JoinAlgType.SortedMergeJoin)) {
      for (OuterJoinType type : OuterJoinType.values()) {
        for (boolean hasKey : Arrays.asList(true, false)) {
          for (boolean leftIsEmpty : Arrays.asList(true, false)) {
            OuterJoin outerJoin =
                new OuterJoin(
                    EmptySource.EMPTY_SOURCE,
                    EmptySource.EMPTY_SOURCE,
                    "a",
                    "b",
                    type,
                    new PathFilter("a.k", Op.E, "b.k"),
                    Collections.emptyList(),
                    false,
                    algorithm);
            Table left =
                generateTableFromValues(
                    hasKey,
                    Arrays.asList(new Field("a.k", DataType.LONG), new Field("a.v", DataType.LONG)),
                    leftIsEmpty ? Collections.emptyList() : rows);
            Table right =
                generateTableFromValues(
                    hasKey,
                    Arrays.asList(new Field("b.k", DataType.LONG), new Field("b.w", DataType.LONG)),
                    leftIsEmpty ? rows : Collections.emptyList());
            RowStream result = getExecutor().executeBinaryOperator(outerJoin, left, right, null);

            String message = algorithm + " " + type + " " + hasKey + " " + leftIsEmpty;
            Header header = result.getHeader();
            assertEquals(hasKey ? 6 : 4, header.getFieldSize(), message);
            boolean isKept =
                type == OuterJoinType.FULL
                    || type == (leftIsEmpty ? OuterJoinType.RIGHT : OuterJoinType.LEFT);
            for (List<Object> row : isKept ? rows : Collections.<List<Object>>emptyList()) {
              assertTrue(result.hasNext(), message);
              Row actual = result.next();
              assertEquals(header.getFieldSize(), actual.getValues().length, message);
              String kept = leftIsEmpty ? "b" : "a";
              String filled = leftIsEmpty ? "a" : "b";
              assertEquals(row.get(0), actual.getValue(kept + ".k"), message);
              assertEquals(row.get(1), actual.getValue(leftIsEmpty ? "b.w" : "a.v"), message);
              assertEquals(null, actual.getValue(filled + ".k"), message);
              assertEquals(null, actual.getValue(leftIsEmpty ? "a.v" : "b.w"), message);
            }
            assertFalse(result.hasNext(), message);
          }
        }
      }
    }
  }

  /** The types of the join columns are those of their own side, for each type of the join. */
  @Test
  public void testHashOuterJoinWithColumnsInDifferentPlaces() throws PhysicalException {
    for (OuterJoinType type : OuterJoinType.values()) {
      OuterJoin outerJoin =
          new OuterJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              type,
              new PathFilter("a.k", Op.E, "b.k"),
              Collections.emptyList(),
              false,
              JoinAlgType.HashJoin);
      Table left =
          generateTableFromValues(
              false,
              Arrays.asList(
                  new Field("a.s", DataType.BINARY),
                  new Field("a.t", DataType.BINARY),
                  new Field("a.k", DataType.LONG)),
              Collections.singletonList(Arrays.asList("s".getBytes(), "t".getBytes(), 1L)));
      Table right =
          generateTableFromValues(
              false,
              Collections.singletonList(new Field("b.k", DataType.DOUBLE)),
              Collections.singletonList(Collections.singletonList(1D)));
      RowStream result = getExecutor().executeBinaryOperator(outerJoin, left, right, null);
      assertTrue(result.hasNext(), type.toString());
      Row row = result.next();
      assertEquals(1L, row.getValue("a.k"), type.toString());
      assertEquals(1D, row.getValue("b.k"), type.toString());
      assertFalse(result.hasNext(), type.toString());
    }
  }

  /** Functions written by users may name the columns that they return in any way. */
  @Test
  public void testRowTransformWithOtherColumnNames() throws PhysicalException {
    Header header =
        new Header(
            Field.KEY,
            Arrays.asList(new Field("a.b", DataType.LONG), new Field("a.c", DataType.LONG)));
    List<Row> rows =
        Arrays.asList(
            new Row(header, 1, new Object[] {10L, 100L}),
            new Row(header, 2, new Object[] {null, 200L}),
            new Row(header, 3, new Object[] {30L, null}));
    RowMappingFunction function =
        new RowMappingFunction() {
          @Override
          public FunctionType getFunctionType() {
            return FunctionType.UDF;
          }

          @Override
          public MappingType getMappingType() {
            return MappingType.RowMapping;
          }

          @Override
          public String getIdentifier() {
            return "twice";
          }

          @Override
          public Row transform(Row row, FunctionParams params) {
            Object value = row.getValue("a.b");
            Header result =
                new Header(
                    Field.KEY,
                    Arrays.asList(new Field("x", DataType.LONG), new Field("y", DataType.LONG)));
            return new Row(
                result,
                row.getKey(),
                new Object[] {value, value == null ? null : 2 * (Long) value});
          }
        };
    RowTransform transform =
        new RowTransform(
            EmptySource.EMPTY_SOURCE,
            Arrays.asList(
                new FunctionCall(function, new FunctionParams(new BaseExpression("a.b"))),
                new FunctionCall(
                    ArithmeticExpr.getInstance(), new FunctionParams(new BaseExpression("a.c")))));
    // ORDER BY uses a.c, but the query does not select it, so the row with key 2 has no value.
    transform.setAuxiliaryColumns(Collections.singleton("a.c"));

    RowStream stream = getExecutor().executeUnaryOperator(transform, new Table(header, rows), null);
    assertEquals("x", stream.getHeader().getField(0).getName());
    assertEquals("y", stream.getHeader().getField(1).getName());
    assertTrue(stream.hasNext());
    Row row = stream.next();
    assertEquals(1, row.getKey());
    assertEquals(Arrays.asList(10L, 20L, 100L), Arrays.asList(row.getValues()));
    assertTrue(stream.hasNext());
    assertEquals(3, stream.next().getKey());
    assertFalse(stream.hasNext());
  }

  /** 计划中选择了哈希连接时，结果也必须与条件的写法无关 */
  @Test
  public void hashJoinKeepsRowsForAnyFormOfTheCondition() throws PhysicalException {
    Filter equal = new PathFilter("a.a", Op.E, "b.a");
    Filter less = new PathFilter("a.b", Op.L, "b.c");
    // a.a = b.a 且 a.b < b.c：(1,1)-(1,3)、(2,2)-(2,3)
    List<String> both = Arrays.asList("1,1,1,3", "2,2,2,3");
    checkInnerJoin(new AndFilter(Arrays.asList(equal, less)), both);
    checkInnerJoin(new AndFilter(Arrays.asList(less, equal)), both);
    checkInnerJoin(
        new AndFilter(
            Arrays.asList(
                new OrFilter(Arrays.asList(less, new PathFilter("a.b", Op.E, "b.c"))), equal)),
        both);
    // 等值条件只涉及一张表，没有可用的哈希键
    Filter oneTable = new PathFilter("a.a", Op.E, "a.b");
    checkInnerJoin(
        new AndFilter(Arrays.asList(oneTable, less)),
        Arrays.asList("1,1,1,3", "1,1,2,3", "2,2,1,3", "2,2,2,3"));
    checkInnerJoin(new AndFilter(Arrays.asList(oneTable, less, equal)), both);
  }

  private void checkInnerJoin(Filter filter, List<String> expected) throws PhysicalException {
    Table[] tables = conditionTables();
    InnerJoin join =
        new InnerJoin(
            EmptySource.EMPTY_SOURCE,
            EmptySource.EMPTY_SOURCE,
            "a",
            "b",
            filter,
            Collections.emptyList(),
            false,
            JoinAlgType.HashJoin);
    assertEquals(
        expected,
        sortedRows(getExecutor().executeBinaryOperator(join, tables[0], tables[1], null)),
        "" + filter);
  }

  @Test
  public void outerJoinOnOneTableKeepsUnmatchedRows() throws PhysicalException {
    Filter oneTable = new PathFilter("a.a", Op.E, "a.b");
    Filter less = new PathFilter("a.b", Op.L, "b.c");
    Filter filter = new AndFilter(Arrays.asList(oneTable, less));
    List<String> matched = Arrays.asList("1,1,1,3", "1,1,2,3", "2,2,1,3", "2,2,2,3");
    Map<OuterJoinType, String[]> unmatched = new LinkedHashMap<>();
    unmatched.put(OuterJoinType.LEFT, new String[] {"3,1,null,null"});
    unmatched.put(OuterJoinType.RIGHT, new String[] {"null,null,4,0"});
    unmatched.put(OuterJoinType.FULL, new String[] {"3,1,null,null", "null,null,4,0"});
    for (Map.Entry<OuterJoinType, String[]> entry : unmatched.entrySet()) {
      Table[] tables = conditionTables();
      OuterJoin join =
          new OuterJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              "a",
              "b",
              entry.getKey(),
              filter,
              Collections.emptyList(),
              false,
              JoinAlgType.HashJoin);
      List<String> expected = new ArrayList<>(matched);
      expected.addAll(Arrays.asList(entry.getValue()));
      assertEquals(
          expected,
          sortedRows(getExecutor().executeBinaryOperator(join, tables[0], tables[1], null)),
          "" + entry.getKey());
    }
  }

  @Test
  public void markAndSingleJoinOnOneTable() throws PhysicalException {
    Filter filter =
        new AndFilter(
            Arrays.asList(new PathFilter("a.a", Op.E, "a.b"), new PathFilter("a.b", Op.G, "b.c")));
    Table[] tables = conditionTables();
    MarkJoin markJoin =
        new MarkJoin(
            EmptySource.EMPTY_SOURCE,
            EmptySource.EMPTY_SOURCE,
            filter,
            "&mark",
            false,
            JoinAlgType.HashJoin);
    assertEquals(
        Arrays.asList("1,1,true", "2,2,true", "3,1,false"),
        sortedRows(getExecutor().executeBinaryOperator(markJoin, tables[0], tables[1], null)));

    tables = conditionTables();
    SingleJoin singleJoin =
        new SingleJoin(
            EmptySource.EMPTY_SOURCE, EmptySource.EMPTY_SOURCE, filter, JoinAlgType.HashJoin);
    assertEquals(
        Arrays.asList("1,1,4,0", "2,2,4,0", "3,1,null,null"),
        sortedRows(getExecutor().executeBinaryOperator(singleJoin, tables[0], tables[1], null)));
  }

  /** 条件中的列不存在时仍然报错，不能当作没有匹配的行 */
  @Test
  public void hashJoinOnUnknownColumnFails() {
    Table[] tables = conditionTables();
    InnerJoin join =
        new InnerJoin(
            EmptySource.EMPTY_SOURCE,
            EmptySource.EMPTY_SOURCE,
            "a",
            "b",
            new PathFilter("a.a", Op.E, "b.unknown"),
            Collections.emptyList(),
            false,
            JoinAlgType.HashJoin);
    assertThrows(
        PhysicalException.class,
        () -> sortedRows(getExecutor().executeBinaryOperator(join, tables[0], tables[1], null)));
  }

  private Table[] conditionTables() {
    Table tableA =
        generateTableFromValues(
            false,
            Arrays.asList(new Field("a.a", DataType.LONG), new Field("a.b", DataType.LONG)),
            Arrays.asList(Arrays.asList(1L, 1L), Arrays.asList(2L, 2L), Arrays.asList(3L, 1L)));
    Table tableB =
        generateTableFromValues(
            false,
            Arrays.asList(new Field("b.a", DataType.LONG), new Field("b.c", DataType.LONG)),
            Arrays.asList(Arrays.asList(1L, 3L), Arrays.asList(2L, 3L), Arrays.asList(4L, 0L)));
    return new Table[] {tableA, tableB};
  }

  private static List<String> sortedRows(RowStream stream) throws PhysicalException {
    List<String> rows = new ArrayList<>();
    while (stream.hasNext()) {
      rows.add(
          Arrays.stream(stream.next().getValues())
              .map(String::valueOf)
              .collect(Collectors.joining(",")));
    }
    Collections.sort(rows);
    return rows;
  }
}
