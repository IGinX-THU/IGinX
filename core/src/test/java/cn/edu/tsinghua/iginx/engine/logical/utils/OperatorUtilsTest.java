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
package cn.edu.tsinghua.iginx.engine.logical.utils;

import static org.junit.Assert.assertEquals;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionCall;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionParams;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Count;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Max;
import cn.edu.tsinghua.iginx.engine.shared.operator.AbstractJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.BinaryOperator;
import cn.edu.tsinghua.iginx.engine.shared.operator.Distinct;
import cn.edu.tsinghua.iginx.engine.shared.operator.GroupBy;
import cn.edu.tsinghua.iginx.engine.shared.operator.InnerJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.MarkJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.OuterJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Rename;
import cn.edu.tsinghua.iginx.engine.shared.operator.Select;
import cn.edu.tsinghua.iginx.engine.shared.operator.SetTransform;
import cn.edu.tsinghua.iginx.engine.shared.operator.SingleJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.UnaryOperator;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.BoolFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.JoinAlgType;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OuterJoinType;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import cn.edu.tsinghua.iginx.engine.shared.source.SourceType;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.junit.Test;

public class OperatorUtilsTest {

  @Test
  public void laterSubQueryDoesNotChangeColumnsOfEarlierSubQuery() {
    // select b, (select v from test.b where test.b.a = test.a.a),
    //           (select v from test.c where test.c.a = test.a.a) from test.a
    // 三张表有共同的前缀test
    Operator root = scan("test.a.b");
    root = OperatorUtils.translateApply(singleJoin(root, "test.b"), columns("test.a.a"));
    root = OperatorUtils.translateApply(singleJoin(root, "test.c"), columns("test.a.a"));

    assertScannedColumns(root, "test.a", "test.a.a", "test.a.b");
    assertScannedColumns(root, "test.b", "test.b.a", "test.b.v");
    assertScannedColumns(root, "test.c", "test.c.a", "test.c.v");
  }

  @Test
  public void subQueryAfterMarkJoinDoesNotChangeColumnsOfMarkJoin() {
    // where exists (select v from test.b where test.b.a = test.a.a) and b > (子查询)
    Operator root =
        new MarkJoin(
            new OperatorSource(scan("test.a.b")),
            new OperatorSource(subQuery("test.b")),
            new BoolFilter(true),
            "&mark",
            false,
            JoinAlgType.NestedLoopJoin);
    root = OperatorUtils.translateApply(root, columns("test.a.a"));
    root = OperatorUtils.translateApply(singleJoin(root, "test.c"), columns("test.a.a"));

    assertScannedColumns(root, "test.a", "test.a.a", "test.a.b");
    assertScannedColumns(root, "test.b", "test.b.a", "test.b.v");
    assertScannedColumns(root, "test.c", "test.c.a", "test.c.v");
  }

  @Test
  public void correlatedColumnsAreAddedToRenamedOuterQuery() {
    // select b, (子查询) from test.a as o，关联变量为o.a
    Operator outer =
        new Rename(
            new OperatorSource(scan("test.a.b")),
            new ArrayList<>(Collections.singletonList(new Pair<>("test.a.*", "o.*"))));
    Operator subQuery =
        new Select(
            new OperatorSource(scan("test.b.a", "test.b.v")),
            new PathFilter("test.b.a", Op.E, "o.a"),
            null);
    Operator root =
        new SingleJoin(
            new OperatorSource(outer),
            new OperatorSource(subQuery),
            new BoolFilter(true),
            JoinAlgType.NestedLoopJoin);
    root = OperatorUtils.translateApply(root, columns("o.a"));

    assertScannedColumns(root, "test.a", "test.a.a", "test.a.b");
    assertScannedColumns(root, "test.b", "test.b.a", "test.b.v");
  }

  @Test
  public void markJoinFilterIsNotEvaluatedBelowAggregation() {
    // where b in (select max(v) from test.b where test.b.a = test.a.a)
    // max(test.b.v)在聚合之后才存在，聚合下方的连接不能使用它
    Operator subQuery = new SetTransform(new OperatorSource(subQuery("test.b")), max("test.b.v"));
    Operator root = translateMarkJoin(subQuery, "max(test.b.v)");

    assertEquals(new PathFilter("test.a.b", Op.E, "max(test.b.v)"), ((MarkJoin) root).getFilter());
    // 没有匹配的行时聚合也返回一行，因此保留左侧的行
    OuterJoin join = (OuterJoin) findJoin(rightOf(root));
    assertEquals(OuterJoinType.LEFT, join.getOuterJoinType());
    assertEquals(Collections.singleton("test.a.a = test.b.a"), equalities(join.getFilter()));
  }

  @Test
  public void markJoinFilterIsNotEvaluatedBelowGroupBy() {
    // where b in (select max(v) from test.b where test.b.a = test.a.a group by c)
    Operator subQuery =
        new GroupBy(
            new OperatorSource(subQuery("test.b")),
            new ArrayList<>(Collections.singletonList(new BaseExpression("test.b.c"))),
            max("test.b.v"));
    Operator root = translateMarkJoin(subQuery, "max(test.b.v)");

    assertEquals(new PathFilter("test.a.b", Op.E, "max(test.b.v)"), ((MarkJoin) root).getFilter());
    InnerJoin join = (InnerJoin) findJoin(rightOf(root));
    assertEquals(Collections.singleton("test.a.a = test.b.a"), equalities(join.getFilter()));
  }

  @Test
  public void markJoinFilterIsNotEvaluatedBelowRename() {
    // where b in (select v as m from test.b where test.b.a = test.a.a)
    Operator subQuery =
        new Rename(
            new OperatorSource(subQuery("test.b")),
            new ArrayList<>(Collections.singletonList(new Pair<>("test.b.v", "m"))));
    Operator root = translateMarkJoin(subQuery, "m");

    assertEquals(new PathFilter("test.a.b", Op.E, "m"), ((MarkJoin) root).getFilter());
    InnerJoin join = (InnerJoin) findJoin(rightOf(root));
    assertEquals(Collections.singleton("test.a.a = test.b.a"), equalities(join.getFilter()));
  }

  @Test
  public void markJoinFilterOnScannedColumnIsStillPushedDown() {
    // where b in (select v from test.b where test.b.a = test.a.a)，v直接从表中读取，可以提前过滤
    Operator root = translateMarkJoin(subQuery("test.b"), "test.b.v");

    InnerJoin join = (InnerJoin) findJoin(rightOf(root));
    assertEquals(
        new TreeSet<>(Arrays.asList("test.a.a = test.b.a", "test.a.b = test.b.v")),
        equalities(join.getFilter()));
  }

  @Test
  public void antiMarkJoinFilterIsNotEvaluatedBelowMarkJoin() {
    // where b not in (select v from test.b where test.b.a = test.a.a)
    // b为NULL且子查询有结果时，NOT IN的结果未知。如果提前按b = v过滤，就无法区分子查询有没有结果
    MarkJoin root =
        (MarkJoin)
            OperatorUtils.translateApply(
                new MarkJoin(
                    new OperatorSource(scan("test.a.b")),
                    new OperatorSource(subQuery("test.b")),
                    new PathFilter("test.a.b", Op.E, "test.b.v"),
                    "&mark",
                    true,
                    JoinAlgType.HashJoin),
                columns("test.a.a", "test.a.b"));

    assertEquals(new PathFilter("test.a.b", Op.E, "test.b.v"), root.getFilter());
    assertEquals(columns("test.a.a", "test.a.b"), root.getExtraJoinPrefix());
    InnerJoin join = (InnerJoin) findJoin(rightOf(root));
    assertEquals(Collections.singleton("test.a.a = test.b.a"), equalities(join.getFilter()));
  }

  @Test
  public void scalarSubQueryWithGroupByJoinsBeforeAggregation() {
    // where b > (select max(v) from test.b where test.b.a = test.a.a group by c)
    Operator root = translateSingleJoin(groupBy(subQuery("test.b")));
    assertGroupedByCorrelatedColumn(rightOf(root));
  }

  @Test
  public void correlatedFilterBelowHavingIsFound() {
    // where b > (select max(v) from test.b where test.b.a = test.a.a group by c having max(v) > 1)
    Filter having = new ValueFilter("max(test.b.v)", Op.G, new Value(1L));
    Operator root =
        translateSingleJoin(
            new Select(new OperatorSource(groupBy(subQuery("test.b"))), having, null));

    assertEquals(columns("test.a.a"), ((SingleJoin) root).getExtraJoinPrefix());
    Select select = (Select) rightOf(root);
    assertEquals(having, select.getFilter());
    assertGroupedByCorrelatedColumn(((OperatorSource) select.getSource()).getOperator());
  }

  @Test
  public void correlatedJoinConditionIsEvaluatedAboveJoin() {
    // where b > (select v from test.b join test.c on test.b.a = test.c.a and test.b.a = test.a.a)
    Operator root = translateSingleJoin(correlatedJoin());

    assertEquals(columns("test.a.a"), ((SingleJoin) root).getExtraJoinPrefix());
    AbstractJoin apply = (AbstractJoin) rightOf(root);
    assertEquals(Collections.singleton("test.a.a = test.b.a"), equalities(filterOf(apply)));
    // 不使用关联变量的条件留在原来的连接中，避免产生笛卡尔积
    InnerJoin join = (InnerJoin) rightOf(apply);
    assertEquals(Collections.singleton("test.b.a = test.c.a"), equalities(join.getFilter()));
    assertEquals(JoinAlgType.HashJoin, join.getJoinAlgType());
  }

  @Test
  public void nestedSubQueryKeepsItsOwnCorrelatedColumns() {
    // where exists (select a from test.b where exists (
    //     select v from test.c where test.c.a = test.a.a and test.c.a = test.b.a))
    Operator nested = markJoin(scan("test.b.a"), twoLevelSubQuery());
    nested = OperatorUtils.translateApply(nested, columns("test.b.a"));
    Operator root = markJoin(scan("test.a.b"), nested);
    root = OperatorUtils.translateApply(root, columns("test.a.a"));

    assertEquals(columns("test.a.a"), ((MarkJoin) root).getExtraJoinPrefix());
    MarkJoin inner = (MarkJoin) rightOf(root);
    assertEquals(columns("test.b.a", "test.a.a"), inner.getExtraJoinPrefix());
  }

  @Test
  public void nestedSubQueryIsNotPaddedWithEmptyRows() {
    // select (select max(v) from test.b where exists (
    //     select v from test.c where test.c.a = test.a.a)) from test.a
    Operator source = markJoin(scan("test.b.v"), subQuery("test.c"));
    Operator root =
        translateSingleJoin(new SetTransform(new OperatorSource(source), max("test.b.v")));

    // 左侧补空行，使聚合总能返回结果；右侧如果也补空行，EXISTS会在没有匹配的行时成立
    MarkJoin join = (MarkJoin) findJoin(rightOf(root));
    assertEquals(
        OperatorType.OuterJoin, ((OperatorSource) join.getSourceA()).getOperator().getType());
    assertEquals(OperatorType.InnerJoin, findJoin(rightOf(join)).getType());
  }

  @Test
  public void scalarSubQueryDoesNotCheckRowsBelowJoin() {
    // where b > (select v from test.b where exists (
    //     select v from test.c where test.c.a = test.a.a))，过滤之前test.b可以有多行
    Operator root = translateSingleJoin(markJoin(scan("test.b.v"), subQuery("test.c")));

    MarkJoin join = (MarkJoin) rightOf(root);
    assertEquals(
        OperatorType.CrossJoin, ((OperatorSource) join.getSourceA()).getOperator().getType());
    assertEquals(OperatorType.InnerJoin, findJoin(rightOf(join)).getType());
  }

  @Test
  public void markJoinFilterIsNotEvaluatedOnOneSideOfJoin() {
    // where b in (select v from test.b where exists (
    //     select v from test.c where test.c.a = test.a.a))，test.c一侧没有test.b.v
    Operator root = translateMarkJoin(markJoin(scan("test.b.v"), subQuery("test.c")), "test.b.v");

    assertEquals(new PathFilter("test.a.b", Op.E, "test.b.v"), ((MarkJoin) root).getFilter());
    InnerJoin join = (InnerJoin) findJoin(rightOf(rightOf(root)));
    assertEquals(Collections.singleton("test.a.a = test.c.a"), equalities(join.getFilter()));
  }

  @Test
  public void correlatedFilterBelowDistinctIsFound() {
    // where b in (select distinct v from test.b where test.b.a = test.a.a)
    Operator root =
        translateMarkJoin(
            new Distinct(new OperatorSource(subQuery("test.b")), columns("test.b.v")), "test.b.v");

    Distinct distinct = (Distinct) rightOf(root);
    assertEquals(columns("test.b.v", "test.a.a", "test.a.b"), distinct.getPatterns());
    assertEquals(
        new TreeSet<>(Arrays.asList("test.a.a = test.b.a", "test.a.b = test.b.v")),
        equalities(((InnerJoin) findJoin(distinct)).getFilter()));
  }

  @Test
  public void emptyRowsAreAddedAboveFilterOfNestedSubQuery() {
    // select (select count(v) from test.b where exists (
    //     select v from test.c where test.c.a = test.a.a)) from test.a
    // EXISTS的结果在MarkJoin之后才能判断，补在MarkJoin下方的空行会被这个条件去掉，count得到NULL而不是0
    Filter exists = new ValueFilter("&mark", Op.E, new Value(true));
    Operator source =
        new Select(
            new OperatorSource(markJoin(scan("test.b.v"), subQuery("test.c"))), exists, null);
    Operator root =
        translateSingleJoin(new SetTransform(new OperatorSource(source), count("test.b.v")));

    OuterJoin padding = (OuterJoin) sourceOf(rightOf(root));
    assertEquals(OuterJoinType.LEFT, padding.getOuterJoinType());
    assertEquals(columns("test.a.a"), padding.getExtraJoinPrefix());
    assertEquals(OperatorType.Distinct, leftOf(padding).getType());
    // 过滤条件下方不需要再补空行
    Select select = (Select) rightOf(padding);
    assertEquals(exists, select.getFilter());
    MarkJoin join = (MarkJoin) sourceOf(select);
    assertEquals(OperatorType.CrossJoin, leftOf(join).getType());
    assertEquals(OperatorType.InnerJoin, findJoin(rightOf(join)).getType());
  }

  @Test
  public void emptyRowsAreAddedAboveJoinOfSubQuery() {
    // select (select count(test.c.a) from (select a from test.b where test.b.a = test.a.a)
    //     join test.c on test.b.a = test.c.a) from test.a
    // 补在连接一侧的空行不满足连接条件
    Operator join =
        new InnerJoin(
            new OperatorSource(subQuery("test.b")),
            new OperatorSource(scan("test.c.a")),
            "test.b",
            "test.c",
            new PathFilter("test.b.a", Op.E, "test.c.a"),
            new ArrayList<>());
    Operator root =
        translateSingleJoin(new SetTransform(new OperatorSource(join), count("test.c.a")));

    OuterJoin padding = (OuterJoin) sourceOf(rightOf(root));
    assertEquals(OuterJoinType.LEFT, padding.getOuterJoinType());
    assertEquals(columns("test.a.a"), padding.getExtraJoinPrefix());
    InnerJoin inner = (InnerJoin) rightOf(padding);
    assertEquals(Collections.singleton("test.b.a = test.c.a"), equalities(inner.getFilter()));
    assertEquals(OperatorType.InnerJoin, leftOf(inner).getType());

    // 连接整体在左外连接的右侧时，空行不会丢失
    root =
        translateSingleJoin(
            new SetTransform(new OperatorSource(correlatedJoin()), count("test.b.v")));
    padding = (OuterJoin) sourceOf(rightOf(root));
    assertEquals(Collections.emptyList(), padding.getExtraJoinPrefix());
    assertEquals(Collections.singleton("test.a.a = test.b.a"), equalities(padding.getFilter()));
  }

  @Test
  public void groupsOfCountAreReadFromOuterRows() {
    // select (select count(v) from test.b where test.b.a = test.a.a) from test.a
    // 只读取test.a.a时，test.a.a为NULL的行不存在，这些行的count应为0
    Operator subQuery = new SetTransform(new OperatorSource(subQuery("test.b")), count("test.b.v"));
    OuterJoin padding = (OuterJoin) sourceOf(rightOf(translateSingleJoin(subQuery)));
    Distinct distinct = (Distinct) leftOf(padding);
    assertEquals(columns("test.a.a"), distinct.getPatterns());
    assertScannedColumns(distinct, "test.a", "test.a.a", "test.a.b");
    // 过滤条件合并到左外连接中，空行不会丢失
    assertEquals(Collections.singleton("test.a.a = test.b.a"), equalities(padding.getFilter()));
    assertEquals(Collections.emptyList(), padding.getExtraJoinPrefix());

    // max在没有输入时为NULL，与没有对应分组时的结果相同，只需要读取关联变量
    subQuery = new SetTransform(new OperatorSource(subQuery("test.b")), max("test.b.v"));
    padding = (OuterJoin) sourceOf(rightOf(translateSingleJoin(subQuery)));
    distinct = (Distinct) leftOf(padding);
    assertEquals(columns("test.a.a"), distinct.getPatterns());
    assertEquals(columns("test.a.a"), ((Project) sourceOf(distinct)).getPatterns());
  }

  @Test
  public void correlatedValuesAreDistinct() {
    // select b, (select v from test.b where test.b.a = test.a.a) from test.a
    // test.a.a相同的行只计算一次子查询，否则子查询的结果重复，标量子查询会被当作返回多行
    Operator root = translateSingleJoin(subQuery("test.b"));
    assertDistinctOnCorrelatedColumn(leftOf(findJoin(rightOf(root))));

    // where b in (select v from test.b where test.b.a = test.a.a)
    root = translateMarkJoin(subQuery("test.b"), "test.b.v");
    Distinct distinct = (Distinct) leftOf(findJoin(rightOf(root)));
    assertEquals(columns("test.a.a", "test.a.b"), distinct.getPatterns());

    // 聚合只按关联变量去重。外层查询是连接时，Project保留的key列各不相同，按所有列去重没有效果，sum会重复计算
    root =
        translateSingleJoin(
            new SetTransform(new OperatorSource(subQuery("test.b")), max("test.b.v")));
    assertDistinctOnCorrelatedColumn(leftOf(findJoin(rightOf(root))));
    root = translateSingleJoin(groupBy(subQuery("test.b")));
    assertDistinctOnCorrelatedColumn(leftOf(findJoin(rightOf(root))));
  }

  private static void assertDistinctOnCorrelatedColumn(Operator operator) {
    Distinct distinct = (Distinct) operator;
    assertEquals(columns("test.a.a"), distinct.getPatterns());
    assertEquals(columns("test.a.a"), ((Project) sourceOf(distinct)).getPatterns());
  }

  private static List<FunctionCall> count(String column) {
    FunctionParams params =
        new FunctionParams(Collections.singletonList(new BaseExpression(column)));
    return new ArrayList<>(
        Collections.singletonList(new FunctionCall(Count.getInstance(), params)));
  }

  private static Operator leftOf(Operator join) {
    return ((OperatorSource) ((BinaryOperator) join).getSourceA()).getOperator();
  }

  private static Operator sourceOf(Operator operator) {
    return ((OperatorSource) ((UnaryOperator) operator).getSource()).getOperator();
  }

  private static Operator correlatedJoin() {
    return new InnerJoin(
        new OperatorSource(scan("test.b.a", "test.b.v")),
        new OperatorSource(scan("test.c.a")),
        "test.b",
        "test.c",
        new AndFilter(
            Arrays.asList(
                new PathFilter("test.b.a", Op.E, "test.c.a"),
                new PathFilter("test.b.a", Op.E, "test.a.a"))),
        new ArrayList<>());
  }

  /** 同时使用test.a.a和test.b.a的子查询 */
  private static Operator twoLevelSubQuery() {
    return new Select(
        new OperatorSource(scan("test.c.a", "test.c.v")),
        new AndFilter(
            Arrays.asList(
                new PathFilter("test.c.a", Op.E, "test.a.a"),
                new PathFilter("test.c.a", Op.E, "test.b.a"))),
        null);
  }

  private static Operator markJoin(Operator outer, Operator subQuery) {
    return new MarkJoin(
        new OperatorSource(outer),
        new OperatorSource(subQuery),
        new BoolFilter(true),
        "&mark",
        false,
        JoinAlgType.NestedLoopJoin);
  }

  private static Filter filterOf(AbstractJoin join) {
    return join.getType() == OperatorType.SingleJoin
        ? ((SingleJoin) join).getFilter()
        : ((InnerJoin) join).getFilter();
  }

  private static Operator groupBy(Operator source) {
    return new GroupBy(
        new OperatorSource(source),
        new ArrayList<>(Collections.singletonList(new BaseExpression("test.b.c"))),
        max("test.b.v"));
  }

  private static Operator translateSingleJoin(Operator subQuery) {
    Operator root =
        new SingleJoin(
            new OperatorSource(scan("test.a.b")),
            new OperatorSource(subQuery),
            new BoolFilter(true),
            JoinAlgType.NestedLoopJoin);
    return OperatorUtils.translateApply(root, columns("test.a.a"));
  }

  private static void assertGroupedByCorrelatedColumn(Operator operator) {
    GroupBy groupBy = (GroupBy) operator;
    assertEquals(
        new TreeSet<>(Arrays.asList("test.a.a", "test.b.c")),
        groupBy.getGroupByExpressions().stream()
            .map(Expression::getColumnName)
            .collect(Collectors.toCollection(TreeSet::new)));
    // 聚合之前每组可以有多行，不能使用SingleJoin；左侧不去重会重复计算
    InnerJoin join = (InnerJoin) findJoin(groupBy);
    assertEquals(Collections.singleton("test.a.a = test.b.a"), equalities(join.getFilter()));
    assertEquals(
        OperatorType.Distinct, ((OperatorSource) join.getSourceA()).getOperator().getType());
  }

  /** where test.a.b in (子查询)，子查询输出output列，关联变量为test.a.a */
  private static Operator translateMarkJoin(Operator subQuery, String output) {
    Operator root =
        new MarkJoin(
            new OperatorSource(scan("test.a.b")),
            new OperatorSource(subQuery),
            new PathFilter("test.a.b", Op.E, output),
            "&mark",
            false,
            JoinAlgType.HashJoin);
    return OperatorUtils.translateApply(root, columns("test.a.a", "test.a.b"));
  }

  private static List<FunctionCall> max(String column) {
    FunctionParams params =
        new FunctionParams(Collections.singletonList(new BaseExpression(column)));
    return new ArrayList<>(Collections.singletonList(new FunctionCall(Max.getInstance(), params)));
  }

  private static Operator rightOf(Operator join) {
    return ((OperatorSource) ((BinaryOperator) join).getSourceB()).getOperator();
  }

  private static Operator findJoin(Operator root) {
    while (OperatorType.isUnaryOperator(root.getType())) {
      root = ((OperatorSource) ((UnaryOperator) root).getSource()).getOperator();
    }
    return root;
  }

  /** 收集条件中的等值比较，忽略两侧的先后顺序 */
  private static TreeSet<String> equalities(Filter filter) {
    TreeSet<String> result = new TreeSet<>();
    for (PathFilter equality : FilterUtils.getEqualPathFilter(filter)) {
      String[] paths = {equality.getPathA(), equality.getPathB()};
      Arrays.sort(paths);
      result.add(paths[0] + " = " + paths[1]);
    }
    return result;
  }

  private static Operator singleJoin(Operator outer, String table) {
    return new SingleJoin(
        new OperatorSource(outer),
        new OperatorSource(subQuery(table)),
        new BoolFilter(true),
        JoinAlgType.NestedLoopJoin);
  }

  private static Operator subQuery(String table) {
    return new Select(
        new OperatorSource(scan(table + ".a", table + ".v")),
        new PathFilter(table + ".a", Op.E, "test.a.a"),
        null);
  }

  private static Operator scan(String... columns) {
    FragmentMeta fragment = new FragmentMeta(null, null, 0, Long.MAX_VALUE);
    return new Project(new FragmentSource(fragment), columns(columns), null);
  }

  private static List<String> columns(String... columns) {
    return new ArrayList<>(Arrays.asList(columns));
  }

  /** 检查计划中每一处对该表的读取都只包含期望的列 */
  private static void assertScannedColumns(Operator root, String table, String... expected) {
    List<List<String>> scans = new ArrayList<>();
    collectScans(root, table, scans);
    assertEquals(Collections.singleton(Arrays.asList(expected).toString()), distinctScans(scans));
  }

  private static TreeSet<String> distinctScans(List<List<String>> scans) {
    TreeSet<String> result = new TreeSet<>();
    scans.forEach(scan -> result.add(new TreeSet<>(scan).toString()));
    return result;
  }

  private static void collectScans(Operator operator, String table, List<List<String>> scans) {
    if (OperatorType.isUnaryOperator(operator.getType())) {
      Source source = ((UnaryOperator) operator).getSource();
      if (source.getType() == SourceType.Fragment) {
        List<String> patterns = ((Project) operator).getPatterns();
        if (patterns.get(0).startsWith(table + ".")) {
          scans.add(patterns);
        }
      } else {
        collectScans(((OperatorSource) source).getOperator(), table, scans);
      }
    } else {
      BinaryOperator binary = (BinaryOperator) operator;
      collectScans(((OperatorSource) binary.getSourceA()).getOperator(), table, scans);
      collectScans(((OperatorSource) binary.getSourceB()).getOperator(), table, scans);
    }
  }
}
