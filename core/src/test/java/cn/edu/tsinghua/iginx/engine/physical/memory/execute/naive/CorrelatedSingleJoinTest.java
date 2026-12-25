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
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.AbstractJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.MarkJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.OuterJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.SingleJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.BoolFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.JoinAlgType;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OuterJoinType;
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

  @Test
  public void outerRowsWithNullCorrelatedColumnAreKept() throws Exception {
    for (JoinAlgType algorithm : ALGORITHMS) {
      Table outer =
          table(new String[] {"o.k", "o.v"}, new Object[][] {{1L, 10L}, {2L, 20L}, {null, 30L}});
      // 子查询没有关联列为NULL的结果
      assertRows(
          singleJoin(
              algorithm,
              outer,
              table(new String[] {"o.k", "sum(w)"}, new Object[][] {{1L, 400L}}),
              "o.k"),
          new String[] {"o.k", "o.v", "sum(w)"},
          "[1, 10, 400]",
          "[2, 20, null]",
          "[null, 30, null]");
      // count在关联列为NULL时的结果是0，不是NULL
      assertRows(
          singleJoin(
              algorithm,
              outer,
              table(
                  new String[] {"o.k", "count(w)"},
                  new Object[][] {{null, 0L}, {2L, 1L}, {1L, 3L}}),
              "o.k"),
          new String[] {"o.k", "o.v", "count(w)"},
          "[1, 10, 3]",
          "[2, 20, 1]",
          "[null, 30, 0]");
      // 右表为空
      assertRows(
          singleJoin(
              algorithm, outer, table(new String[] {"o.k", "sum(w)"}, new Object[0][]), "o.k"),
          new String[] {"o.k", "o.v", "sum(w)"},
          "[1, 10, null]",
          "[2, 20, null]",
          "[null, 30, null]");
    }
  }

  @Test
  public void anyOfTheCorrelatedColumnsCanBeNull() throws Exception {
    for (JoinAlgType algorithm : ALGORITHMS) {
      Table outer =
          table(
              new String[] {"o.k", "o.x"},
              new Object[][] {{1L, 1L}, {1L, null}, {null, 1L}, {null, null}});
      Table inner =
          table(
              new String[] {"o.k", "o.x", "count(w)"},
              new Object[][] {{null, 1L, 5L}, {1L, null, 6L}, {1L, 1L, 7L}});
      assertRows(
          singleJoin(algorithm, outer, inner, "o.k", "o.x"),
          new String[] {"o.k", "o.x", "count(w)"},
          "[1, 1, 7]",
          "[1, null, 6]",
          "[null, 1, 5]",
          "[null, null, null]");
    }
  }

  @Test
  public void outerRowsWithNullJoinKeyInFilterAreKept() throws Exception {
    Table outer = table(new String[] {"o.k"}, new Object[][] {{1L}, {null}, {2L}});
    Table inner = table(new String[] {"i.k", "i.v"}, new Object[][] {{null, 9L}, {1L, 8L}});
    for (JoinAlgType algorithm : ALGORITHMS) {
      SingleJoin join =
          new SingleJoin(
              EmptySource.EMPTY_SOURCE,
              EmptySource.EMPTY_SOURCE,
              new PathFilter("o.k", Op.E, "i.k"),
              algorithm);
      assertRows(
          execute(join, outer, inner),
          new String[] {"o.k", "i.k", "i.v"},
          "[1, 1, 8]",
          "[2, null, null]",
          "[null, null, null]");
    }
  }

  @Test
  public void markJoinKeepsRowsWithNullCorrelatedColumn() throws Exception {
    // 对应 [not] exists (select * from i where i.k = o.k)，只有一个关联列。子查询对NULL没有结果
    Table outer = table(new String[] {"o.k"}, new Object[][] {{1L}, {2L}, {null}});
    Table inner = table(new String[] {"o.k"}, new Object[][] {{1L}});
    for (JoinAlgType algorithm : ALGORITHMS) {
      for (boolean anti : new boolean[] {false, true}) {
        MarkJoin join = markJoin(new BoolFilter(true), anti, algorithm);
        assertRows(
            execute(join, outer, inner, "o.k"),
            new String[] {"o.k", "&mark"},
            "[1, " + !anti + "]",
            "[2, " + anti + "]",
            "[null, " + anti + "]");
      }
    }
  }

  @Test
  public void markJoinMatchesNullCorrelatedColumnWithNull() throws Exception {
    // 对应 [not] exists (select count(w) from i where i.k = o.k and i.x = o.x)
    // 右表的关联列来自左表，聚合对每一组关联列都有结果，包括关联列为NULL的组
    Table outer =
        table(
            new String[] {"o.k", "o.x"},
            new Object[][] {{1L, 1L}, {1L, null}, {null, null}, {2L, 1L}});
    Table inner =
        table(
            new String[] {"o.k", "o.x", "count(w)"},
            new Object[][] {{1L, 1L, 3L}, {1L, null, 0L}, {null, null, 0L}});
    for (JoinAlgType algorithm : ALGORITHMS) {
      for (boolean anti : new boolean[] {false, true}) {
        MarkJoin join = markJoin(new BoolFilter(true), anti, algorithm);
        assertRows(
            execute(join, outer, inner, "o.k", "o.x"),
            new String[] {"o.k", "o.x", "&mark"},
            "[1, 1, " + !anti + "]",
            "[1, null, " + !anti + "]",
            "[2, 1, " + anti + "]",
            "[null, null, " + !anti + "]");
      }
    }
    // 只有一个关联列，对应 0 [not] in (select count(w) from i where i.k = o.k)
    outer = table(new String[] {"o.k"}, new Object[][] {{1L}, {null}});
    inner = table(new String[] {"o.k", "count(w)"}, new Object[][] {{1L, 3L}, {null, 0L}});
    for (JoinAlgType algorithm : ALGORITHMS) {
      for (boolean anti : new boolean[] {false, true}) {
        MarkJoin join = markJoin(new ValueFilter("count(w)", Op.E, new Value(0L)), anti, algorithm);
        assertRows(
            execute(join, outer, inner, "o.k"),
            new String[] {"o.k", "&mark"},
            "[1, " + anti + "]",
            "[null, " + !anti + "]");
      }
    }
  }

  @Test
  public void markIsUnknownWhenNullIsComparedByInequality() throws Exception {
    // 对应 o.k > all (select i.k from i)，即不存在 o.k <= i.k 的行，以及 o.k <= some (select i.k from i)
    Table outer = table(new String[] {"o.k"}, new Object[][] {{1L}, {5L}, {null}});
    Table inner = table(new String[] {"i.k"}, new Object[][] {{1L}, {3L}});
    Table empty = table(new String[] {"i.k"}, new Object[0][]);
    for (boolean anti : new boolean[] {false, true}) {
      MarkJoin join =
          markJoin(new PathFilter("o.k", Op.LE, "i.k"), anti, JoinAlgType.NestedLoopJoin);
      // NULL与非空集合比较的结果未知，ALL和SOME都不成立
      assertRows(
          execute(join, outer, inner),
          new String[] {"o.k", "&mark"},
          "[1, " + !anti + "]",
          "[5, " + anti + "]",
          "[null, null]");
      // 子查询没有结果时，ALL成立，SOME不成立，与左侧是否为NULL无关
      assertRows(
          execute(join, outer, empty),
          new String[] {"o.k", "&mark"},
          "[1, " + anti + "]",
          "[5, " + anti + "]",
          "[null, " + anti + "]");
    }
  }

  @Test
  public void markIsUnknownWithinGroupOfCorrelatedColumn() throws Exception {
    // 对应 o.k > all (select i.k from i where i.x = o.x)，右表是每一组o.x、o.k在子查询中的行
    Table outer =
        table(new String[] {"o.x", "o.k"}, new Object[][] {{1L, 5L}, {1L, null}, {2L, null}});
    Table inner =
        table(
            new String[] {"o.x", "o.k", "i.k"},
            new Object[][] {{1L, 5L, 1L}, {1L, 5L, 3L}, {1L, null, 1L}, {1L, null, 3L}});
    for (JoinAlgType algorithm : ALGORITHMS) {
      MarkJoin join = markJoin(new PathFilter("o.k", Op.LE, "i.k"), true, algorithm);
      assertRows(
          execute(join, outer, inner, "o.x", "o.k"),
          new String[] {"o.x", "o.k", "&mark"},
          "[1, 5, true]",
          "[1, null, null]",
          // o.x=2时子查询没有结果
          "[2, null, true]");
    }
  }

  @Test
  public void markIsUnknownWhenSubQueryContainsNull() throws Exception {
    // 对应 o.k [not] in (select i.k from i)，没有相等的值，但是与NULL比较的结果未知
    Table outer = table(new String[] {"o.k"}, new Object[][] {{1L}, {2L}});
    Table inner = table(new String[] {"i.k"}, new Object[][] {{1L}, {null}});
    for (JoinAlgType algorithm : ALGORITHMS) {
      for (boolean anti : new boolean[] {false, true}) {
        MarkJoin join = markJoin(new PathFilter("o.k", Op.E, "i.k"), anti, algorithm);
        assertRows(
            execute(join, outer, inner),
            new String[] {"o.k", "&mark"},
            "[1, " + !anti + "]",
            "[2, null]");
      }
    }
  }

  @Test
  public void markIsUnknownWhenNullIsComparedWithNonEmptySubQuery() throws Exception {
    // 对应 o.k [not] in (select i.k from i)，这一行可能满足其他条件，例如 o.k in (...) or o.v = 30
    Table outer = table(new String[] {"o.k"}, new Object[][] {{1L}, {2L}, {null}});
    Table inner = table(new String[] {"i.k"}, new Object[][] {{1L}});
    Table empty = table(new String[] {"i.k"}, new Object[0][]);
    for (boolean anti : new boolean[] {false, true}) {
      MarkJoin join = markJoin(new PathFilter("o.k", Op.E, "i.k"), anti, JoinAlgType.HashJoin);
      assertRows(
          execute(join, outer, inner),
          new String[] {"o.k", "&mark"},
          "[1, " + !anti + "]",
          "[2, " + anti + "]",
          "[null, null]");
      assertRows(
          execute(join, outer, empty),
          new String[] {"o.k", "&mark"},
          "[1, " + anti + "]",
          "[2, " + anti + "]",
          "[null, " + anti + "]");
    }
  }

  @Test
  public void leftJoinOnCorrelatedColumnsKeepsEveryGroup() throws Exception {
    // 对应聚合之前按关联列补空行：左侧是关联列的每一组值，右侧是子查询中过滤后的行，可以有多行匹配
    Table groups = table(new String[] {"o.k", "o.x"}, new Object[][] {{1L, 1L}, {2L, 1L}});
    String[] columns = {"o.k", "o.x", "j.w"};
    Table rows = table(columns, new Object[][] {{1L, 1L, 100L}, {1L, 1L, 200L}});
    assertRows(
        execute(correlatedLeftJoin(), groups, rows, "o.k", "o.x"),
        columns,
        "[1, 1, 100]",
        "[1, 1, 200]",
        "[2, 1, null]");
    // 子查询中没有任何一行通过过滤时，每一组仍然有一行
    assertRows(
        execute(correlatedLeftJoin(), groups, table(columns, new Object[0][]), "o.k", "o.x"),
        columns,
        "[1, 1, null]",
        "[2, 1, null]");
  }

  @Test
  public void leftJoinOnCorrelatedColumnsMatchesNullWithNull() throws Exception {
    // 两侧的关联列来自同一组外层查询的值，关联列为NULL的行属于关联列同样为NULL的一组，不能被空行代替
    Table groups =
        table(new String[] {"o.k", "o.x"}, new Object[][] {{1L, null}, {null, 1L}, {null, null}});
    String[] columns = {"o.k", "o.x", "j.w"};
    Table rows = table(columns, new Object[][] {{1L, null, 300L}, {1L, null, 400L}});
    assertRows(
        execute(correlatedLeftJoin(), groups, rows, "o.k", "o.x"),
        columns,
        "[1, null, 300]",
        "[1, null, 400]",
        "[null, 1, null]",
        "[null, null, null]");
  }

  private static OuterJoin correlatedLeftJoin() {
    return new OuterJoin(
        EmptySource.EMPTY_SOURCE,
        EmptySource.EMPTY_SOURCE,
        null,
        null,
        OuterJoinType.LEFT,
        new BoolFilter(true),
        new ArrayList<>());
  }

  private static MarkJoin markJoin(Filter filter, boolean anti, JoinAlgType algorithm) {
    return new MarkJoin(
        EmptySource.EMPTY_SOURCE, EmptySource.EMPTY_SOURCE, filter, "&mark", anti, algorithm);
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
