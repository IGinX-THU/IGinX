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

import static cn.edu.tsinghua.iginx.engine.physical.memory.execute.AbstractOperatorMemoryExecutorTest.assertJoinRows;
import static cn.edu.tsinghua.iginx.engine.shared.operator.type.JoinAlgType.HashJoin;
import static cn.edu.tsinghua.iginx.engine.shared.operator.type.JoinAlgType.NestedLoopJoin;
import static cn.edu.tsinghua.iginx.engine.shared.operator.type.OuterJoinType.FULL;
import static cn.edu.tsinghua.iginx.engine.shared.operator.type.OuterJoinType.LEFT;
import static cn.edu.tsinghua.iginx.engine.shared.operator.type.OuterJoinType.RIGHT;
import static cn.edu.tsinghua.iginx.engine.shared.source.EmptySource.EMPTY_SOURCE;
import static cn.edu.tsinghua.iginx.thrift.DataType.LONG;
import static java.util.Arrays.asList;
import static java.util.Collections.emptyList;
import static java.util.Collections.singletonList;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import cn.edu.tsinghua.iginx.engine.physical.exception.InvalidOperatorParameterException;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.naive.NaiveOperatorMemoryExecutor;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream.StreamOperatorMemoryExecutor;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.BinaryExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.ConstantExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Operator;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionCall;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionParams;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Count;
import cn.edu.tsinghua.iginx.engine.shared.operator.AbstractJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.BinaryOperator;
import cn.edu.tsinghua.iginx.engine.shared.operator.CrossJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.InnerJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Join;
import cn.edu.tsinghua.iginx.engine.shared.operator.JoinLogicalSchema;
import cn.edu.tsinghua.iginx.engine.shared.operator.OuterJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Reorder;
import cn.edu.tsinghua.iginx.engine.shared.operator.Select;
import cn.edu.tsinghua.iginx.engine.shared.operator.SetTransform;
import cn.edu.tsinghua.iginx.engine.shared.operator.Sort;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ExprFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.NotFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.OrFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.JoinAlgType;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OuterJoinType;
import cn.edu.tsinghua.iginx.sql.statement.frompart.PathFromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.join.JoinCondition;
import cn.edu.tsinghua.iginx.sql.statement.frompart.join.JoinType;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

@RunWith(Parameterized.class)
public class JoinOperatorMemoryExecutorTest {
  @Parameterized.Parameters(name = "{0}")
  public static Object[][] executors() {
    return new Object[][] {
      {"Naive", NaiveOperatorMemoryExecutor.getInstance()},
      {"Stream", StreamOperatorMemoryExecutor.getInstance()}
    };
  }

  private final OperatorMemoryExecutor executor;

  public JoinOperatorMemoryExecutorTest(String name, OperatorMemoryExecutor executor) {
    this.executor = executor;
  }

  // INNER has no outer side to preserve.
  private static final OuterJoinType INNER = null;
  private static final List<Field> A = fields("a.v", "a.x");
  private static final List<Field> B = fields("b.v", "b.y");
  private static final List<Field> BOTH = fields("a.key", "a.v", "a.x", "b.key", "b.v", "b.y");
  private static final List<Field> MERGED = fields("a.key", "a.v", "a.x", "b.key", "b.y");

  private final Table a = table(A, row(10L, 100L), row(20L, 200L));
  private final Table b = table(B, row(10L, 150L), row(30L, 50L));
  private final Filter equal = new PathFilter("a.v", Op.E, "b.v");
  private final Filter greater = new PathFilter("a.x", Op.G, "b.y");

  private static List<Field> fields(String... names) {
    List<Field> result = new ArrayList<>();
    for (String name : names) {
      result.add(new Field(name, LONG));
    }
    return result;
  }

  private static Object[] row(Object... values) {
    return values;
  }

  private static Table table(List<Field> fields, Object[]... values) {
    Header header = new Header(Field.KEY, fields);
    List<Row> rows = new ArrayList<>();
    for (Object[] value : values) {
      rows.add(new Row(header, rows.size() + 1L, value));
    }
    return new Table(header, rows);
  }

  private static AbstractJoin join(
      OuterJoinType type,
      JoinAlgType algorithm,
      Filter on,
      List<String> columns,
      boolean natural,
      boolean byKey) {
    return type == INNER
        ? new InnerJoin(
            EMPTY_SOURCE, EMPTY_SOURCE, "a", "b", on, columns, natural, byKey, algorithm)
        : new OuterJoin(
            EMPTY_SOURCE, EMPTY_SOURCE, "a", "b", type, on, columns, natural, byKey, algorithm);
  }

  private static AbstractJoin on(OuterJoinType type, JoinAlgType algorithm, Filter filter) {
    return join(type, algorithm, filter, emptyList(), false, false);
  }

  private static AbstractJoin using(OuterJoinType type, JoinAlgType algorithm, String... names) {
    return join(type, algorithm, null, asList(names), false, false);
  }

  private static AbstractJoin natural(OuterJoinType type) {
    return join(type, HashJoin, null, emptyList(), true, false);
  }

  private static AbstractJoin byKey(OuterJoinType type, Filter residual) {
    return join(type, NestedLoopJoin, residual, emptyList(), false, true);
  }

  private RowStream execute(BinaryOperator operator, Table left, Table right)
      throws PhysicalException {
    left.reset();
    right.reset();
    return executor.executeBinaryOperator(operator, left, right, null);
  }

  private RowStream reorder(RowStream stream, String... names) throws PhysicalException {
    return executor.executeUnaryOperator(new Reorder(EMPTY_SOURCE, asList(names)), stream, null);
  }

  private static void assertRows(RowStream result, List<Field> fields, Object[]... rows)
      throws PhysicalException {
    assertJoinRows(result, new Header(fields), rows);
  }

  @Test
  public void disjointFragmentScansPreserveBufferedKeys() throws PhysicalException {
    Table left = table(fields("a.v"), row(10L));
    Header right = new Header(Field.KEY, fields("a.x"));
    Table later = new Table(right, singletonList(new Row(right, 2L, row(200L))));
    assertJoinRows(
        execute(new Join(EMPTY_SOURCE, EMPTY_SOURCE), left, later),
        new Header(Field.KEY, A),
        row(1L, 10L, null),
        row(2L, null, 200L));
  }

  @Test
  public void emptyInputsKeepKnownColumnsAndPadTheMissingSide() throws PhysicalException {
    for (JoinAlgType algorithm : JoinAlgType.values()) {
      for (OuterJoinType type : asList(LEFT, FULL)) {
        assertRows(
            execute(on(type, algorithm, equal), a, table(B)),
            BOTH,
            row(1L, 10L, 100L, null, null, null),
            row(2L, 20L, 200L, null, null, null));
      }
      for (OuterJoinType type : asList(RIGHT, FULL)) {
        if (type == RIGHT) {
          assertRows(
              execute(using(RIGHT, algorithm, "v"), table(A), b),
              fields("a.key", "a.x", "b.key", "b.v", "b.y"),
              row(null, null, 1L, 10L, 150L),
              row(null, null, 2L, 30L, 50L));
        } else {
          assertRows(
              execute(using(FULL, algorithm, "v"), table(A), b),
              MERGED,
              row(null, 10L, null, 1L, 150L),
              row(null, 30L, null, 2L, 50L));
        }
      }
      assertRows(execute(using(FULL, algorithm, "v"), table(A), table(B)), MERGED);
      assertRows(execute(on(INNER, algorithm, equal), a, table(B)), BOTH);
    }
  }

  @Test
  public void missingTablesHaveNoInventedValueColumns() throws PhysicalException {
    Table missing = table(emptyList());
    assertRows(
        execute(using(FULL, HashJoin, "v"), missing, b), fields("a.key", "b.key", "b.v", "b.y"),
        row(null, 1L, 10L, 150L), row(null, 2L, 30L, 50L));
    assertRows(
        execute(natural(RIGHT), missing, b), fields("a.key", "b.key", "b.v", "b.y"),
        row(null, 1L, 10L, 150L), row(null, 2L, 30L, 50L));
    assertRows(
        execute(using(LEFT, HashJoin, "v"), a, missing), fields("a.key", "a.v", "a.x", "b.key"),
        row(1L, 10L, 100L, null), row(2L, 20L, 200L, null));
    assertRows(
        execute(on(FULL, HashJoin, equal), a, missing), fields("a.key", "a.v", "a.x", "b.key"),
        row(1L, 10L, 100L, null), row(2L, 20L, 200L, null));
    assertRows(
        execute(using(INNER, HashJoin, "v"), missing, b), fields("a.key", "b.key", "b.v", "b.y"));
    assertRows(execute(using(FULL, HashJoin, "v"), missing, missing), fields("a.key", "b.key"));
    assertJoinRows(execute(byKey(FULL, null), missing, missing), Header.EMPTY_HEADER_WITH_KEY);
  }

  @Test
  public void residualFilterCanConsumeACrossJoinBeforeMaterialization() throws PhysicalException {
    RowStream joined = execute(new CrossJoin(EMPTY_SOURCE, EMPTY_SOURCE, "a", "b"), a, b);
    assertTrue(a.hasNext());
    RowStream filtered =
        executor.executeUnaryOperator(new Select(EMPTY_SOURCE, greater, null), joined, null);
    assertRows(
        filtered,
        BOTH,
        row(1L, 10L, 100L, 2L, 30L, 50L),
        row(2L, 20L, 200L, 1L, 10L, 150L),
        row(2L, 20L, 200L, 2L, 30L, 50L));
  }

  @Test
  public void unconditionalJoinsHandleEmptyAndSingleRowInputs() throws PhysicalException {
    Table one = table(A, row(10L, 100L));
    for (BinaryOperator operator :
        asList(
            new CrossJoin(EMPTY_SOURCE, EMPTY_SOURCE, "a", "b"),
            on(INNER, NestedLoopJoin, null),
            on(FULL, NestedLoopJoin, null))) {
      assertRows(
          execute(operator, one, b),
          BOTH,
          row(1L, 10L, 100L, 1L, 10L, 150L),
          row(1L, 10L, 100L, 2L, 30L, 50L));
      if (!(operator instanceof OuterJoin)) {
        assertRows(execute(operator, table(A), b), BOTH);
        assertRows(execute(operator, a, table(B)), BOTH);
      }
    }
    assertRows(
        execute(on(FULL, NestedLoopJoin, null), table(A), b),
        BOTH,
        row(null, null, null, 1L, 10L, 150L),
        row(null, null, null, 2L, 30L, 50L));
    assertRows(
        execute(on(FULL, NestedLoopJoin, null), a, table(B)),
        BOTH,
        row(1L, 10L, 100L, null, null, null),
        row(2L, 20L, 200L, null, null, null));
  }

  @Test
  public void expressionsAndNegationCannotSupplyHashKeys() throws PhysicalException {
    Filter plusTen =
        new ExprFilter(
            new BinaryExpression(
                new BaseExpression("a.v"), new ConstantExpression(10L), Operator.PLUS),
            Op.E,
            new BaseExpression("b.v"));
    Filter constant = new ExprFilter(new ConstantExpression(1L), Op.E, new ConstantExpression(1L));
    Filter notEqual = new NotFilter(equal);
    Filter either = new OrFilter(asList(equal, new PathFilter("a.v", Op.G, "b.v")));
    for (Filter filter : asList(plusTen, constant, notEqual, either)) {
      assertEquals(NestedLoopJoin, JoinAlgType.chooseJoinAlg(filter));
    }
    assertRows(execute(on(INNER, HashJoin, plusTen), a, b), BOTH, row(2L, 20L, 200L, 2L, 30L, 50L));
    assertRows(
        execute(on(INNER, HashJoin, constant), a, b), BOTH,
        row(1L, 10L, 100L, 1L, 10L, 150L), row(1L, 10L, 100L, 2L, 30L, 50L),
        row(2L, 20L, 200L, 1L, 10L, 150L), row(2L, 20L, 200L, 2L, 30L, 50L));
    assertRows(
        execute(on(INNER, HashJoin, notEqual), a, b),
        BOTH,
        row(1L, 10L, 100L, 2L, 30L, 50L),
        row(2L, 20L, 200L, 1L, 10L, 150L),
        row(2L, 20L, 200L, 2L, 30L, 50L));
    assertRows(
        execute(on(INNER, HashJoin, either), a, b),
        BOTH,
        row(1L, 10L, 100L, 1L, 10L, 150L),
        row(2L, 20L, 200L, 1L, 10L, 150L));
  }

  @Test
  public void onlyTopLevelCrossTableEqualitiesCanRestrictHashCandidates() throws PhysicalException {
    Filter reversed = new PathFilter("b.v", Op.E, "a.v");
    Filter less = new PathFilter("a.x", Op.L, "b.y");
    Filter otherEqual = new PathFilter("a.x", Op.E, "b.y");
    for (Filter first :
        asList(less, new NotFilter(otherEqual), new OrFilter(asList(otherEqual, less)))) {
      Filter filter = new AndFilter(asList(first, reversed));
      assertEquals(HashJoin, JoinAlgType.chooseJoinAlg(filter));
      assertRows(
          execute(on(INNER, HashJoin, filter), a, b), BOTH, row(1L, 10L, 100L, 1L, 10L, 150L));
    }
    Table left = table(A, row(10L, 10L), row(20L, 200L));
    assertRows(
        execute(on(LEFT, HashJoin, new PathFilter("a.v", Op.E, "a.x")), left, b),
        BOTH,
        row(1L, 10L, 10L, 1L, 10L, 150L),
        row(1L, 10L, 10L, 2L, 30L, 50L),
        row(2L, 20L, 200L, null, null, null));
  }

  @Test
  public void naturalRequiresCommonOrdinaryColumns() {
    for (OuterJoinType type : asList(INNER, LEFT, RIGHT, FULL)) {
      assertInvalid(natural(type), a, table(fields("b.y"), row(1L), row(2L)));
    }
  }

  @Test
  public void wildcardUsesThePublicNameAndNeverExposesSourceKeys() throws PhysicalException {
    List<Field> visible = fields("a.v", "a.x", "b.y");
    Object[] matched = row(10L, 100L, 150L);
    Object[] leftOnly = row(20L, 200L, null);
    Object[] rightOnly = row(30L, null, 50L);
    for (JoinAlgType algorithm : JoinAlgType.values()) {
      assertRows(reorder(execute(using(INNER, algorithm, "v"), a, b), "*"), visible, matched);
      assertRows(
          reorder(execute(using(LEFT, algorithm, "v"), a, b), "*"), visible, matched, leftOnly);
      assertRows(
          reorder(execute(using(RIGHT, algorithm, "v"), a, b), "*"),
          fields("a.x", "b.v", "b.y"),
          row(100L, 10L, 150L),
          row(null, 30L, 50L));
      assertRows(
          reorder(execute(using(FULL, algorithm, "v"), a, b), "*"),
          visible,
          matched,
          leftOnly,
          rightOnly);
    }
    assertRows(reorder(execute(natural(FULL), a, b), "*"), visible, matched, leftOnly, rightOnly);
  }

  @Test
  public void mergedNameAndQualifiedProjectionUseTheSamePublicSlot() throws PhysicalException {
    Header keyed =
        new Header(
            Field.KEY,
            asList(new Field("a.v", LONG).withJoinAlias("v"), new Field("&key@1", LONG)));
    Header output = keyed.reorderedHeader(asList("a.v", "&key@1"), asList(false, false));
    assertEquals(0, keyed.indexOf("v"));
    assertEquals(-1, output.indexOf("v"));
    assertEquals(0, output.indexOf("a.v"));
    assertEquals(keyed.getColumnRoles(), output.getColumnRoles());

    PathFromPart right = new PathFromPart("b");
    right.setJoinCondition(new JoinCondition(JoinType.FullOuterJoin, null, singletonList("v")));
    AbstractJoin operator = using(FULL, HashJoin, "v");
    operator.setJoinLogicalSchema(
        new JoinLogicalSchema(
            asList(new PathFromPart("a"), right),
            1,
            new HashSet<>(asList("v", "a.v", "b.v", "*"))));
    assertRows(reorder(execute(operator, a, b), "v"), fields("v"), row(10L), row(20L), row(30L));
    assertRows(
        reorder(execute(operator, a, b), "a.v", "b.v"),
        fields("a.v"),
        row(10L),
        row(20L),
        row(30L));
  }

  @Test
  public void usingMergesOnlyListedColumnsAndChecksEveryComponent() throws PhysicalException {
    Table right = table(fields("b.v", "b.x"), row(10L, 99L), row(20L, 200L));
    assertRows(
        execute(using(INNER, HashJoin, "v"), a, right),
            fields("a.key", "a.v", "a.x", "b.key", "b.x"),
        row(1L, 10L, 100L, 1L, 99L), row(2L, 20L, 200L, 2L, 200L));
    List<Field> merged = fields("a.key", "a.v", "a.x", "b.key");
    for (AbstractJoin operator : asList(using(INNER, HashJoin, "v", "x"), natural(INNER))) {
      assertRows(execute(operator, a, right), merged, row(2L, 20L, 200L, 2L));
      assertRows(execute(operator, table(A, row(10L, 100L)), right), merged);
    }
  }

  @Test
  public void ordinaryKeyColumnIsNotTheSystemKey() throws PhysicalException {
    Table left = table(fields("a.key", "a.v"), row(10L, 100L));
    Table right = table(fields("b.key", "b.y"), row(20L, 200L), row(10L, 300L));
    assertRows(
        execute(using(INNER, HashJoin, "key"), left, right),
        fields("a.key", "a.key", "a.v", "b.key", "b.y"),
        row(1L, 10L, 100L, 2L, 300L));
  }

  @Test
  public void nullKeysNeverMatchButSurviveFullJoins() throws PhysicalException {
    Table left = table(A, row(10L, 100L), row(null, 200L));
    Table right = table(B, row(10L, 150L), row(null, 250L));
    for (JoinAlgType algorithm : JoinAlgType.values()) {
      assertRows(
          execute(on(FULL, algorithm, equal), left, right),
          BOTH,
          row(1L, 10L, 100L, 1L, 10L, 150L),
          row(2L, null, 200L, null, null, null),
          row(null, null, null, 2L, null, 250L));
      assertRows(
          execute(using(FULL, algorithm, "v"), left, right),
          MERGED,
          row(1L, 10L, 100L, 1L, 150L),
          row(2L, null, 200L, null, null),
          row(null, null, null, 2L, 250L));
    }
    assertRows(
        execute(on(FULL, NestedLoopJoin, new PathFilter("a.v", Op.NE, "b.v")), left, right), BOTH,
        row(1L, 10L, 100L, null, null, null), row(2L, null, 200L, null, null, null),
        row(null, null, null, 1L, 10L, 150L), row(null, null, null, 2L, null, 250L));
  }

  @Test
  public void compositeHashChecksReversedKeysAndCollisions() throws PhysicalException {
    Filter both = new AndFilter(asList(equal, new PathFilter("b.y", Op.E, "a.x")));
    Table left = table(A, row(1L, 32L));
    // (2, 1) and (1, 32) collide under 31 * first + second.
    Table right = table(B, row(2L, 1L), row(1L, 32L), row(1L, 33L));
    assertRows(
        execute(on(INNER, HashJoin, both), left, right), BOTH, row(1L, 1L, 32L, 2L, 1L, 32L));
    Table mixed =
        table(asList(new Field("b.v", LONG), new Field("b.y", DataType.DOUBLE)), row(1L, 32.0));
    assertRows(
        execute(on(INNER, HashJoin, both), left, mixed),
        asList(
            BOTH.get(0),
            BOTH.get(1),
            BOTH.get(2),
            BOTH.get(3),
            BOTH.get(4),
            new Field("b.y", DataType.DOUBLE)),
        row(1L, 1L, 32L, 1L, 1L, 32.0));
  }

  @Test
  public void nullInASecondaryJoinColumnDoesNotMatch() throws PhysicalException {
    Table left = table(A, row(10L, null), row(10L, 100L));
    Table right = table(fields("b.v", "b.x"), row(10L, null), row(10L, 100L));
    Filter both = new AndFilter(asList(equal, new PathFilter("a.x", Op.E, "b.x")));
    assertRows(
        execute(on(FULL, HashJoin, both), left, right),
        fields("a.key", "a.v", "a.x", "b.key", "b.v", "b.x"),
        row(2L, 10L, 100L, 2L, 10L, 100L),
        row(1L, 10L, null, null, null, null),
        row(null, null, null, 1L, 10L, null));
    assertRows(
        execute(using(FULL, HashJoin, "v", "x"), left, right),
        fields("a.key", "a.v", "a.x", "b.key"),
        row(2L, 10L, 100L, 2L),
        row(1L, 10L, null, null),
        row(null, 10L, null, 1L));
  }

  @Test
  public void duplicateKeysTrackMatchesPerRowAfterTheFullPredicate() throws PhysicalException {
    Table left = table(A, row(10L, 100L), row(10L, 200L), row(20L, 300L));
    Table right = table(B, row(10L, 150L), row(10L, 250L), row(30L, 350L));
    Filter filter = new AndFilter(asList(equal, greater));
    Object[] matched = row(2L, 10L, 200L, 1L, 10L, 150L);
    Object[] failedLeft = row(1L, 10L, 100L, null, null, null);
    Object[] leftOnly = row(3L, 20L, 300L, null, null, null);
    Object[] failedRight = row(null, null, null, 2L, 10L, 250L);
    Object[] rightOnly = row(null, null, null, 3L, 30L, 350L);
    for (JoinAlgType algorithm : JoinAlgType.values()) {
      assertRows(
          execute(on(LEFT, algorithm, filter), left, right), BOTH, matched, failedLeft, leftOnly);
      assertRows(
          execute(on(RIGHT, algorithm, filter), left, right),
          BOTH,
          matched,
          failedRight,
          rightOnly);
      assertRows(
          execute(on(FULL, algorithm, filter), left, right),
          BOTH,
          matched,
          failedLeft,
          leftOnly,
          failedRight,
          rightOnly);
    }
    assertRows(
        execute(on(FULL, HashJoin, filter), table(A, row(10L, 100L)), table(B, row(10L, 150L))),
        BOTH,
        failedLeft,
        row(null, null, null, 1L, 10L, 150L));
    assertRows(
        execute(using(FULL, HashJoin, "v"), left, right), MERGED,
        row(1L, 10L, 100L, 1L, 150L), row(1L, 10L, 100L, 2L, 250L),
        row(2L, 10L, 200L, 1L, 150L), row(2L, 10L, 200L, 2L, 250L),
        row(3L, 20L, 300L, null, null), row(null, 30L, null, 3L, 350L));
  }

  @Test
  public void usingKeyMatchesSystemKeysAndAppliesResidualFilter() throws PhysicalException {
    Header header = new Header(Field.KEY, fields("a.v", "a.x", "b.v", "b.y"));
    assertJoinRows(
        execute(byKey(INNER, null), a, b),
        header,
        row(1L, 10L, 100L, 10L, 150L),
        row(2L, 20L, 200L, 30L, 50L));
    assertJoinRows(execute(byKey(INNER, greater), a, b), header, row(2L, 20L, 200L, 30L, 50L));
    assertJoinRows(
        execute(byKey(FULL, null), a, table(B)),
        header,
        row(1L, 10L, 100L, null, null),
        row(2L, 20L, 200L, null, null));
    assertJoinRows(
        execute(byKey(RIGHT, null), table(A), b),
        header,
        row(1L, null, null, 10L, 150L),
        row(2L, null, null, 30L, 50L));
  }

  @Test
  public void usingKeyAlignsByKeyInsteadOfRowPosition() throws PhysicalException {
    Header header = new Header(Field.KEY, fields("a.v", "a.x", "b.v", "b.y"));
    Table right =
        new Table(
            b.getHeader(),
            asList(
                new Row(b.getHeader(), 3L, row(30L, 50L)),
                new Row(b.getHeader(), 2L, row(10L, 150L))));
    assertJoinRows(
        execute(byKey(FULL, null), a, right),
        header,
        row(1L, 10L, 100L, null, null),
        row(2L, 20L, 200L, 10L, 150L),
        row(3L, null, null, 30L, 50L));
    assertInvalid(
        byKey(INNER, null),
        a,
        new Table(new Header(B), singletonList(new Row(new Header(B), row(1L, 2L)))));
  }

  @Test
  public void countsShareOneOuterJoinInput() throws PhysicalException {
    RowStream joined = execute(on(LEFT, HashJoin, equal), a, b);
    List<FunctionCall> counts = new ArrayList<>();
    for (String name : asList("a.v", "b.v", "b.y")) {
      counts.add(
          new FunctionCall(
              Count.getInstance(), new FunctionParams(singletonList(new BaseExpression(name)))));
    }
    assertRows(
        executor.executeUnaryOperator(new SetTransform(EMPTY_SOURCE, counts), joined, null),
        fields("count(a.v)", "count(b.v)", "count(b.y)"),
        row(2L, 1L, 1L));
  }

  @Test
  public void descendingMergeRetainsUnmatchedRows() throws PhysicalException {
    Table left = table(A, row(20L, 200L), row(10L, 100L));
    Table right = table(B, row(30L, 50L), row(10L, 150L));
    assertRows(
        execute(using(FULL, JoinAlgType.SortedMergeJoin, "v"), left, right),
        MERGED,
        row(null, 30L, null, 1L, 50L),
        row(1L, 20L, 200L, null, null),
        row(2L, 10L, 100L, 2L, 150L));
  }

  @Test
  public void mixedNumericKeysPromoteOnlyTheMergedColumn() throws PhysicalException {
    Table right =
        table(
            asList(new Field("b.v", DataType.DOUBLE), new Field("b.y", LONG)),
            row(10.0, 150L),
            row(30.5, 50L));
    List<Field> merged = fields("a.key", "a.v", "a.x", "b.key", "b.y");
    merged.set(1, new Field("a.v", DataType.DOUBLE));
    for (JoinAlgType algorithm : JoinAlgType.values()) {
      assertRows(
          execute(using(FULL, algorithm, "v"), a, right),
          merged,
          row(1L, 10.0, 100L, 1L, 150L),
          row(2L, 20.0, 200L, null, null),
          row(null, 30.5, null, 2L, 50L));
    }
    Table nullFirst = table(A, row(null, 100L), row(10L, 200L));
    assertRows(
        execute(using(LEFT, HashJoin, "v"), nullFirst, right),
        merged,
        row(1L, null, 100L, null, null),
        row(2L, 10.0, 200L, 1L, 150L));
    Table reversed =
        table(
            asList(new Field("b.y", LONG), new Field("b.v", DataType.DOUBLE)),
            row(150L, 10.0),
            row(50L, 30.5));
    List<Field> separate = fields("a.key", "a.v", "a.x", "b.key", "b.y", "b.v");
    separate.set(5, new Field("b.v", DataType.DOUBLE));
    assertRows(
        execute(on(RIGHT, HashJoin, equal), a, reversed),
        separate,
        row(1L, 10L, 100L, 1L, 150L, 10.0),
        row(null, null, null, 2L, 50L, 30.5));
  }

  private void assertInvalid(BinaryOperator operator, Table left, Table right) {
    assertThrows(
        InvalidOperatorParameterException.class,
        () -> {
          try (RowStream result = execute(operator, left, right)) {
            result.getHeader();
          }
        });
  }

  @Test
  public void missingColumnsOnKnownInputsAreErrorsEvenWithNoRows() {
    for (JoinAlgType algorithm : asList(HashJoin, NestedLoopJoin)) {
      for (Table right : asList(table(fields("b.y")), table(fields("b.y"), row(5L)))) {
        assertInvalid(on(INNER, algorithm, equal), a, right);
        assertInvalid(on(LEFT, algorithm, new PathFilter("a.v", Op.G, "b.v")), a, right);
        assertInvalid(using(FULL, algorithm, "v"), a, right);
        assertInvalid(using(FULL, algorithm, "v"), table(emptyList()), right);
      }
      assertInvalid(using(FULL, algorithm, "v", "z"), a, table(emptyList()));
    }
    assertInvalid(using(INNER, HashJoin, "v"), table(fields("a.nested.v"), row(10L)), b);
  }

  @Test
  public void incompatibleTypesFailBeforeComparingRows() {
    List<Field> binary = singletonList(new Field("b.v", DataType.BINARY));
    for (Table right : asList(table(binary), table(binary, row(new byte[] {10})))) {
      assertInvalid(on(INNER, HashJoin, equal), a, right);
      assertInvalid(on(LEFT, NestedLoopJoin, new PathFilter("a.v", Op.G, "b.v")), a, right);
      assertInvalid(using(FULL, HashJoin, "v"), a, right);
    }
  }

  @Test
  public void comparisonWithNullAfterOuterJoinReturnsNoRows() throws PhysicalException {
    Value literal = new Value((Object) null);
    assertTrue(literal.isNull());
    for (Op op : asList(Op.E, Op.NE)) {
      Select select = new Select(EMPTY_SOURCE, new ValueFilter("b.y", op, literal), null);
      RowStream result = execute(on(LEFT, HashJoin, equal), a, b);
      assertRows(executor.executeUnaryOperator(select, result, null), BOTH);
    }
  }

  @Test
  public void joinProjectionRetainsAllNullRows() throws PhysicalException {
    Project project = new Project(EMPTY_SOURCE, asList("b.v", "b.y"), null);

    RowStream result = execute(on(LEFT, HashJoin, equal), a, b);
    assertRows(
        executor.executeUnaryOperator(project, result, null), B, row(10L, 150L), row(null, null));
  }

  @Test
  public void sortPlacesNullsLastAscendingAndFirstDescendingAndBreaksTies()
      throws PhysicalException {
    Table right = table(B, row(10L, 150L), row(20L, 50L), row(30L, 300L), row(40L, 400L));
    for (Sort.SortType direction : Sort.SortType.values()) {
      Sort sort =
          new Sort(
              EMPTY_SOURCE,
              asList(new BaseExpression("a.v"), new BaseExpression("b.v")),
              asList(direction, Sort.SortType.DESC));
      RowStream joined = execute(on(FULL, HashJoin, equal), a, right);
      try (RowStream sorted = executor.executeUnaryOperator(sort, joined, null)) {
        List<Object> order = new ArrayList<>();
        while (sorted.hasNext()) {
          order.add(sorted.next().getValue("b.v"));
        }
        assertEquals(
            direction == Sort.SortType.ASC
                ? asList(10L, 20L, 40L, 30L)
                : asList(40L, 30L, 20L, 10L),
            order);
      }
    }
  }
}
