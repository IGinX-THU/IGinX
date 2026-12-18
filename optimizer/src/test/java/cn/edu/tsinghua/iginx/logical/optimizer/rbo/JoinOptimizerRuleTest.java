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
package cn.edu.tsinghua.iginx.logical.optimizer.rbo;

import static cn.edu.tsinghua.iginx.engine.shared.operator.type.JoinAlgType.HashJoin;
import static cn.edu.tsinghua.iginx.engine.shared.operator.type.OuterJoinType.*;
import static java.util.Collections.*;
import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionCall;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionParams;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Count;
import cn.edu.tsinghua.iginx.engine.shared.operator.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OuterJoinType;
import cn.edu.tsinghua.iginx.engine.shared.operator.visitor.IndexVisitor;
import cn.edu.tsinghua.iginx.engine.shared.source.ConstantSource;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import cn.edu.tsinghua.iginx.logical.optimizer.core.RuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.*;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.sql.statement.frompart.PathFromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.join.JoinCondition;
import cn.edu.tsinghua.iginx.sql.statement.frompart.join.JoinType;
import java.util.Arrays;
import java.util.List;
import org.junit.Test;

public class JoinOptimizerRuleTest {
  private static OperatorSource scan(String pattern) {
    return new OperatorSource(
        new Project(new ConstantSource(emptyList()), singletonList(pattern), null));
  }

  private static Operator child(Source source) {
    return ((OperatorSource) source).getOperator();
  }

  private static JoinLogicalSchema schema(boolean natural, List<String> columns, boolean key) {
    PathFromPart right = new PathFromPart("b");
    right.setJoinCondition(
        new JoinCondition(
            natural ? JoinType.InnerNaturalJoin : JoinType.InnerJoin, null, columns, key));
    return new JoinLogicalSchema(Arrays.asList(new PathFromPart("a"), right), 1, singleton("a.v"));
  }

  private static OuterJoin outer(OuterJoinType type, boolean key) {
    OuterJoin join =
        new OuterJoin(
            scan("a.*"), scan("b.*"), "a", "b", type, null, emptyList(), false, key, HashJoin);
    join.setJoinLogicalSchema(schema(false, emptyList(), key));
    return join;
  }

  private static ValueFilter gt(String path) {
    return new ValueFilter(path, Op.G, new Value(350L));
  }

  /** Apply a single rule without changing the global SPI rule registry. */
  private static Operator apply(Rule rule, Operator operator, boolean expectedMatch) {
    Reorder parent = new Reorder(new OperatorSource(operator), singletonList("*"));
    IndexVisitor index = new IndexVisitor();
    parent.accept(index);
    RuleCall call = new RBORuleCall(operator, index.getParentMap(), index.getChildrenMap(), null);
    assertEquals(expectedMatch, rule.matches(call));
    if (expectedMatch) {
      rule.onMatch(call);
    }
    return child(parent.getSource());
  }

  private static Operator pushWhere(OuterJoin join, Filter filter, boolean expectedMatch) {
    return apply(
        new FilterPushDownPathUnionJoinRule(),
        new Select(new OperatorSource(join), filter, null),
        expectedMatch);
  }

  @Test
  public void aggregatePushdownRequiresOnPathsAndExplicitColumns() {
    OuterJoin join = outer(LEFT, true);
    assertTrue(requiresJoinOutput(join, "a.x"));
    for (boolean natural : Arrays.asList(false, true)) {
      join.setJoinLogicalSchema(schema(natural, natural ? emptyList() : singletonList("v"), false));
      assertTrue(requiresJoinOutput(join, "a.x"));
    }
    PathFromPart right = new PathFromPart("b");
    right.setJoinCondition(
        new JoinCondition(
            JoinType.InnerJoin, new PathFilter("a.v", Op.E, "b.v"), emptyList(), false));
    join.setJoinLogicalSchema(
        new JoinLogicalSchema(Arrays.asList(new PathFromPart("a"), right), 1, singleton("a.x")));
    assertFalse(requiresJoinOutput(join, "a.x"));
    assertTrue(requiresJoinOutput(join, "*"));
    assertTrue(requiresJoinOutput(join, "a.*"));
    join.setPrefixA(null);
    assertTrue(requiresJoinOutput(join, "b.y"));
    join.setPrefixA("a");
    join.setPrefixB(null);
    assertTrue(requiresJoinOutput(join, "a.x"));
  }

  private static boolean requiresJoinOutput(AbstractJoin join, String path) {
    FunctionCall count =
        new FunctionCall(Count.getInstance(), new FunctionParams(new BaseExpression(path)));
    return RuleBasedPlanner.requiresJoinOutput(
        new SetTransform(new OperatorSource(join), singletonList(count)), join);
  }

  @Test
  public void usingAndNaturalDoNotBecomeCrossAfterPushingWhereOut() {
    for (int i = 0; i < 3; i++) {
      List<String> columns = i == 0 ? singletonList("v") : emptyList();
      InnerJoin join =
          new InnerJoin(
              scan("a.*"), scan("b.*"), "a", "b", null, columns, i == 1, i == 2, HashJoin);
      join.setJoinLogicalSchema(schema(i == 1, columns, i == 2));
      Select select = new Select(new OperatorSource(join), gt("b.y"), null);
      Operator pushed = apply(new FilterPushIntoJoinConditionRule(), select, true);
      assertSame(join, apply(new FilterPushOutJoinConditionRule(), pushed, true));
      assertTrue(child(join.getSourceB()) instanceof Select);
      assertTrue(((BoolFilter) join.getFilter()).isTrue());
    }
  }

  @Test
  public void crossInputWhereOnSharedKeyIsNotSplitAcrossInputs() {
    InnerJoin join =
        new InnerJoin(scan("a.*"), scan("b.*"), "a", "b", null, emptyList(), false, true, HashJoin);
    join.setJoinLogicalSchema(schema(false, emptyList(), true));
    Filter cross = new PathFilter("a.x", Op.G, "b.y");
    Select select = new Select(new OperatorSource(join), cross, null);
    assertSame(join, apply(new FilterPushIntoJoinConditionRule(), select, true));
    assertEquals(cross, join.getFilter());
    apply(new FilterPushOutJoinConditionRule(), join, false);
  }

  @Test
  public void sharedKeyOuterJoinNarrowsOnlyForNullRejectingColumns() {
    OuterJoin left = outer(LEFT, true);
    InnerJoin inner = (InnerJoin) pushWhere(left, gt("b.y"), true);
    assertTrue(inner.isJoinByKey());
    assertTrue(child(inner.getSourceB()) instanceof Select);
    assertSame(left.getJoinLogicalSchema(), inner.getJoinLogicalSchema());
    assertTrue(pushWhere(outer(RIGHT, true), gt("a.x"), true) instanceof InnerJoin);
    assertEquals(
        LEFT, ((OuterJoin) pushWhere(outer(FULL, true), gt("a.x"), true)).getOuterJoinType());
    assertEquals(
        RIGHT, ((OuterJoin) pushWhere(outer(FULL, true), gt("b.y"), true)).getOuterJoinType());
  }

  @Test
  public void sharedKeyPredicatePreservesBothSidesEvenWithOtherConditions() {
    Filter key = new KeyFilter(Op.GE, 2);
    OuterJoin full = (OuterJoin) pushWhere(outer(FULL, true), key, true);
    assertEquals(FULL, full.getOuterJoinType());
    assertTrue(child(full.getSourceA()) instanceof Select);
    assertTrue(child(full.getSourceB()) instanceof Select);
    Filter mixed = new AndFilter(Arrays.asList(key, gt("b.y")));
    OuterJoin right = (OuterJoin) pushWhere(outer(FULL, true), mixed, true);
    assertEquals(RIGHT, right.getOuterJoinType());
  }

  @Test
  public void unknownOrNullableConditionsStayAboveOuterJoin() {
    for (Filter filter :
        Arrays.asList(
            gt("a.key"),
            gt("missing.x"),
            new OrFilter(Arrays.asList(gt("a.x"), gt("b.y"))),
            new NotFilter(gt("b.y")),
            new ValueFilter("b.y", Op.E, new Value((Object) null)),
            new KeyFilter(Op.GE, 2))) {
      pushWhere(outer(LEFT, false), filter, false);
    }
  }

  @Test
  public void derivedColumnsStayAboveJoinWhileSafeConjunctMoves() {
    for (boolean natural : Arrays.asList(false, true)) {
      List<String> columns = natural ? emptyList() : singletonList("v");
      InnerJoin join =
          new InnerJoin(
              scan("a.*"), scan("b.*"), "a", "b", null, columns, natural, false, HashJoin);
      join.setJoinLogicalSchema(schema(natural, columns, false));
      List<Filter> filters = Arrays.asList(gt("v"), gt("a.key"), gt("b.y"));
      Select select = new Select(new OperatorSource(join), new AndFilter(filters), null);
      assertSame(select, apply(new FilterPushIntoJoinConditionRule(), select, true));
      assertEquals(filters.subList(0, 2), ((AndFilter) select.getFilter()).getChildren());
      assertEquals(gt("b.y"), join.getFilter());
      apply(new FilterPushIntoJoinConditionRule(), select, false);
      join.setFilter(select.getFilter());
      apply(new FilterPushOutJoinConditionRule(), join, false);
      OuterJoin outer = outer(LEFT, false);
      outer.setJoinLogicalSchema(join.getJoinLogicalSchema());
      pushWhere(outer, gt("v"), false);
    }
  }

  @Test
  public void copyAndCrossInnerRewritesKeepDependencies() {
    CrossJoin cross = new CrossJoin(scan("a.*"), scan("b.*"), "a", "b");
    JoinLogicalSchema schema = schema(false, emptyList(), false);
    cross.setJoinLogicalSchema(schema);
    Select select = new Select(new OperatorSource(cross), gt("a.x"), null);
    InnerJoin inner = (InnerJoin) apply(new FilterPushIntoJoinConditionRule(), select, true);
    assertSame(schema, inner.getJoinLogicalSchema());
    CrossJoin rewritten = (CrossJoin) apply(new FilterPushOutJoinConditionRule(), inner, true);
    assertSame(schema, rewritten.getJoinLogicalSchema());
    inner.setFilter(null);
    for (AbstractJoin join : Arrays.asList(inner, rewritten, outer(LEFT, true))) {
      AbstractJoin copy = (AbstractJoin) join.copy();
      assertSame(join.getJoinLogicalSchema(), copy.getJoinLogicalSchema());
      assertTrue(copy.getJoinLogicalSchema().needsOriginal("a.v"));
      assertTrue(
          JoinLogicalSchema.containsJoin(
              new Project(new OperatorSource(copy), singletonList("*"), null)));
    }
    assertFalse(JoinLogicalSchema.containsJoin(child(scan("a.*"))));
  }

  @Test
  public void columnPruningCannotNarrowTheSourceScans() {
    OuterJoin join = outer(LEFT, true);
    Project project = new Project(new OperatorSource(join), singletonList("a.x"), null);
    apply(new ColumnPruningRule(), project, true);
    assertEquals(singletonList("a.*"), ((Project) child(join.getSourceA())).getPatterns());
    assertEquals(singletonList("b.*"), ((Project) child(join.getSourceB())).getPatterns());
  }

  @Test
  public void lastEmptyScanIsNotPrunedAlongWithItsJoin() {
    OuterJoin join = outer(LEFT, true);
    Project empty =
        new Project(new FragmentSource(new FragmentMeta("b", "c", 0, 1)), emptyList(), null);
    join.setSourceB(new OperatorSource(empty));
    IndexVisitor index = new IndexVisitor();
    join.accept(index);
    RuleCall call = new RBORuleCall(empty, index.getParentMap(), index.getChildrenMap(), null);
    assertFalse(new FragmentPruningByPatternRule().matches(call));
  }

  private static boolean canEliminate(Operator root, OuterJoin join) {
    IndexVisitor index = new IndexVisitor();
    root.accept(index);
    return RuleBasedPlanner.hasEliminationAncestor(join, index.getParentMap());
  }

  @Test
  public void eliminationGuardOnlyAllowsDistinctOrMarkAncestors() {
    OuterJoin join = outer(LEFT, false);
    Project project = new Project(new OperatorSource(join), singletonList("a.*"), null);
    assertFalse(canEliminate(project, join));
    assertTrue(canEliminate(new Distinct(new OperatorSource(project), singletonList("a.*")), join));
    assertTrue(
        canEliminate(
            new MarkJoin(
                scan("c.*"),
                new OperatorSource(project),
                new BoolFilter(true),
                "&mark1",
                false,
                HashJoin),
            join));
  }
}
