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
package cn.edu.tsinghua.iginx.engine.physical.memory.execute.naive;

import static org.junit.Assert.assertEquals;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.AbstractJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.MarkJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.SingleJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.BoolFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.JoinAlgType;
import cn.edu.tsinghua.iginx.engine.shared.source.EmptySource;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.Test;

/** 关联子查询的结果按关联列与外层查询连接，右侧重复的关联列不会输出 */
public class CorrelatedSingleJoinTest {

  private static final List<JoinAlgType> ALGORITHMS =
      Arrays.asList(JoinAlgType.HashJoin, JoinAlgType.NestedLoopJoin);

  /** 外层查询的行，k=3在所有子查询中都没有匹配 */
  private static final Object[][] OUTER = {{1L}, {2L}, {3L}};

  @Test
  public void rowsHaveTheSameSizeAsHeader() throws Exception {
    for (JoinAlgType algorithm : ALGORITHMS) {
      Table result =
          singleJoin(
              algorithm,
              table(new String[] {"o.k"}, OUTER),
              table(new String[] {"o.k", "sum(v)"}, new Object[][] {{1L, 60L}, {2L, 5L}}),
              "o.k");
      assertRows(result, new String[] {"o.k", "sum(v)"}, "[1, 60]", "[2, 5]", "[3, null]");
    }
  }

  @Test
  public void consecutiveSubQueriesKeepTheirOwnValues() throws Exception {
    // 对应 select k, (子查询1), (子查询2), (子查询3) from o
    for (JoinAlgType algorithm : ALGORITHMS) {
      Table result = table(new String[] {"o.k"}, OUTER);
      result =
          singleJoin(
              algorithm,
              result,
              table(new String[] {"o.k", "sum(v)"}, new Object[][] {{1L, 60L}, {2L, 5L}}),
              "o.k");
      // 关联列不在第一列
      result =
          singleJoin(
              algorithm,
              result,
              table(new String[] {"sum(w)", "o.k"}, new Object[][] {{400L, 1L}, {9L, 3L}}),
              "o.k");
      result =
          singleJoin(
              algorithm,
              result,
              table(new String[] {"o.k", "max(x)"}, new Object[][] {{1L, 2L}, {2L, 1L}}),
              "o.k");
      assertRows(
          result,
          new String[] {"o.k", "sum(v)", "sum(w)", "max(x)"},
          "[1, 60, 400, 2]",
          "[2, 5, null, 1]",
          "[3, null, 9, null]");
    }
  }

  @Test
  public void subQueriesWithDifferentCorrelatedColumnsKeepTheirOwnValues() throws Exception {
    // o.k是o.k2的前缀
    for (JoinAlgType algorithm : ALGORITHMS) {
      Table result =
          table(new String[] {"o.k", "o.k2"}, new Object[][] {{1L, 10L}, {1L, 20L}, {2L, 10L}});
      result =
          singleJoin(
              algorithm,
              result,
              table(
                  new String[] {"o.k", "o.k2", "sum(v)"},
                  new Object[][] {{1L, 10L, 60L}, {2L, 10L, 5L}}),
              "o.k",
              "o.k2");
      result =
          singleJoin(
              algorithm,
              result,
              table(new String[] {"o.k2", "max(x)"}, new Object[][] {{10L, 7L}, {20L, 8L}}),
              "o.k2");
      assertRows(
          result,
          new String[] {"o.k", "o.k2", "sum(v)", "max(x)"},
          "[1, 10, 60, 7]",
          "[1, 20, null, 8]",
          "[2, 10, 5, 7]");
    }
  }

  @Test
  public void markColumnIsNotShiftedAfterSubQuery() throws Exception {
    // 对应 where v >= (子查询1) and exists (子查询2)
    for (JoinAlgType algorithm : ALGORITHMS) {
      Table left =
          singleJoin(
              algorithm,
              table(new String[] {"o.k"}, OUTER),
              table(new String[] {"o.k", "max(v)"}, new Object[][] {{1L, 30L}, {2L, 5L}}),
              "o.k");
      MarkJoin markJoin =
          new MarkJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              new BoolFilter(true),
              "&mark",
              false,
              algorithm);
      Table right = table(new String[] {"o.k"}, new Object[][] {{1L}, {3L}});
      assertRows(
          execute(markJoin, left, right, "o.k"),
          new String[] {"o.k", "max(v)", "&mark"},
          "[1, 30, true]",
          "[2, 5, false]",
          "[3, null, true]");
    }
  }

  private static Table singleJoin(
      JoinAlgType algorithm, Table left, Table right, String... correlatedColumns)
      throws Exception {
    SingleJoin join =
        new SingleJoin(
            EmptySource.EMPTY_SOURCE, EmptySource.EMPTY_SOURCE, new BoolFilter(true), algorithm);
    return execute(join, left, right, correlatedColumns);
  }

  private static Table execute(
      AbstractJoin join, Table left, Table right, String... correlatedColumns) throws Exception {
    join.setExtraJoinPrefix(Arrays.asList(correlatedColumns));
    RowStream stream =
        NaiveOperatorMemoryExecutor.getInstance().executeBinaryOperator(join, left, right, null);
    List<Row> rows = new ArrayList<>();
    while (stream.hasNext()) {
      rows.add(stream.next());
    }
    return new Table(stream.getHeader(), rows);
  }

  private static Table table(String[] columns, Object[][] values) {
    List<Field> fields = new ArrayList<>();
    for (String column : columns) {
      fields.add(new Field(column, DataType.LONG));
    }
    Header header = new Header(fields);
    List<Row> rows = new ArrayList<>();
    for (Object[] value : values) {
      rows.add(new Row(header, value));
    }
    return new Table(header, rows);
  }

  private static void assertRows(Table table, String[] columns, String... expected) {
    List<String> names = new ArrayList<>();
    table.getHeader().getFields().forEach(field -> names.add(field.getName()));
    assertEquals(Arrays.asList(columns), names);
    List<String> rows = new ArrayList<>();
    table.getRows().forEach(row -> rows.add(Arrays.toString(row.getValues())));
    Collections.sort(rows);
    assertEquals(Arrays.asList(expected), rows);
  }
}
