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
import java.util.HashSet;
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

  private static InnerJoin inner(Filter on) {
    InnerJoin join = new InnerJoin(scan("a.*"), scan("b.*"), "a", "b", on, emptyList());
    PathFromPart right = new PathFromPart("b");
    right.setJoinCondition(new JoinCondition(JoinType.InnerJoin, on, emptyList(), false));
    join.setJoinLogicalSchema(
        new JoinLogicalSchema(Arrays.asList(new PathFromPart("a"), right), 1, emptySet()));
    return join;
  }

  private static AndFilter and(Filter... filters) {
    return new AndFilter(Arrays.asList(filters));
  }

  private static OrFilter or(Filter... filters) {
    return new OrFilter(Arrays.asList(filters));
  }

  private static InFilter in(String path, String first, String second) {
    return new InFilter(
        path, InFilter.InOp.IN_OR, Arrays.asList(new Value(first), new Value(second)));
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
    return JoinRuleGuard.requiresJoinOutput(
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
      if (join.isJoinByKey()) {
        apply(new FilterPushIntoJoinConditionRule(), select, false);
        assertSame(join, child(select.getSource()));
        continue;
      }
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
    apply(new FilterPushIntoJoinConditionRule(), select, false);
    assertSame(cross, select.getFilter());
    apply(new FilterPushOutJoinConditionRule(), join, false);
  }

  @Test
  public void decorrelatedInnerJoinOnlyPushesUnambiguousProjectedPaths() {
    Filter key = new PathFilter("a.id", Op.E, "b.id");
    Filter dates = new PathFilter("b.commit", Op.L, "b.receipt");
    OperatorSource right =
        new OperatorSource(
            new Project(
                new ConstantSource(emptyList()),
                Arrays.asList("b.id", "b.commit", "b.receipt"),
                null));
    InnerJoin join = new InnerJoin(scan("a.id"), right, null, null, and(key, dates), emptyList());
    assertSame(join, apply(new FilterPushOutJoinConditionRule(), join, true));
    assertEquals(and(key), join.getFilter());
    assertEquals(and(dates), ((Select) child(join.getSourceB())).getFilter());
    for (String pattern : Arrays.asList("b.*", "b.commit", "*")) {
      InnerJoin ambiguous =
          new InnerJoin(scan(pattern), right, null, null, and(key, dates), emptyList());
      apply(new FilterPushOutJoinConditionRule(), ambiguous, false);
    }
  }

  @Test
  public void q19aPushesWholeSingleInputDisjunctionsAndIn() {
    Filter key = new PathFilter("a.partkey", Op.E, "b.partkey");
    InnerJoin join = inner(key);
    Filter mode =
        or(
            new ValueFilter("a.shipmode", Op.E, new Value("AIR")),
            new ValueFilter("a.shipmode", Op.E, new Value("AIR REG")));
    Filter container = or(gt("b.small"), gt("b.medium"));
    Filter brand = in("b.brand", "Brand#12", "Brand#23");
    Select where = new Select(new OperatorSource(join), and(mode, container, brand), null);

    assertSame(join, apply(new FilterPushIntoJoinConditionRule(), where, true));
    assertSame(join, apply(new FilterPushOutJoinConditionRule(), join, true));
    assertEquals(and(mode), ((Select) child(join.getSourceA())).getFilter());
    assertEquals(and(container, brand), ((Select) child(join.getSourceB())).getFilter());
    assertEquals(and(key), join.getFilter());
    assertEquals(HashJoin, join.getJoinAlgType());
    apply(new FilterPushOutJoinConditionRule(), join, false);
  }

  @Test
  public void q24PrefiltersBothInputsOnceAndKeepsCrossInputWhere() {
    Filter key = new PathFilter("a.partkey", Op.E, "b.partkey");
    InnerJoin join = inner(key);
    Filter mode = in("a.shipmode", "AIR", "AIR REG");
    Filter small = in("b.container", "SM CASE", "SM BOX");
    Filter medium = in("b.container", "MED BAG", "MED BOX");
    Filter large = in("b.container", "LG PACK", "LG BOX");
    Filter low = new ValueFilter("a.quantity", Op.GE, new Value(1L));
    Filter mid = new ValueFilter("a.quantity", Op.GE, new Value(10L));
    Filter high = new ValueFilter("a.quantity", Op.GE, new Value(20L));
    Filter original = or(and(small, low, mode), and(medium, mid, mode), and(large, high, mode));
    Select where = new Select(new OperatorSource(join), original, null);

    assertSame(where, apply(new FilterPushIntoJoinConditionRule(), where, true));
    assertSame(original, ((AndFilter) where.getFilter()).getChildren().get(0));
    apply(new FilterPushIntoJoinConditionRule(), where, false);
    assertSame(join, apply(new FilterPushOutJoinConditionRule(), join, true));
    assertEquals(and(key), join.getFilter());
    assertEquals(
        and(or(and(low, mode), and(mid, mode), and(high, mode))),
        ((Select) child(join.getSourceA())).getFilter());
    AndFilter right = (AndFilter) ((Select) child(join.getSourceB())).getFilter();
    assertEquals(and(or(small, medium, large)), right);
    assertNotSame(small, ((OrFilter) right.getChildren().get(0)).getChildren().get(0));
    apply(new FilterPushOutJoinConditionRule(), join, false);
    apply(new FilterPushIntoJoinConditionRule(), where, false);
  }

  @Test
  public void crossInputOnRequiresEveryBranchToConstrainTheInput() {
    Filter key = new PathFilter("a.id", Op.E, "b.id");
    Filter mixed = or(and(gt("a.x"), gt("b.y")), gt("a.z"));
    InnerJoin join = inner(and(key, mixed));
    assertSame(join, apply(new FilterPushOutJoinConditionRule(), join, true));
    assertEquals(and(or(gt("a.x"), gt("a.z"))), ((Select) child(join.getSourceA())).getFilter());
    assertTrue(child(join.getSourceB()) instanceof Project);
    assertEquals(Arrays.asList(key, mixed), ((AndFilter) join.getFilter()).getChildren());
    apply(new FilterPushOutJoinConditionRule(), join, false);
    Operator moved =
        apply(new FilterPushDownProjectReorderSortRule(), child(join.getSourceA()), true);
    join.setSourceA(new OperatorSource(moved));
    join.setFilter(join.getFilter().copy());
    apply(new FilterPushOutJoinConditionRule(), join, false);

    Filter uncovered = or(gt("a.x"), gt("b.y"));
    apply(new FilterPushOutJoinConditionRule(), inner(uncovered), false);
    apply(
        new FilterPushIntoJoinConditionRule(),
        new Select(new OperatorSource(inner(key)), uncovered, null),
        false);
  }

  @Test
  public void disjunctionsAndInRespectJoinAndPredicateBoundaries() {
    Filter key = new PathFilter("a.id", Op.E, "b.id");
    Filter right = or(gt("b.x"), gt("b.y"));
    Filter kind = in("b.kind", "x", "y");
    for (Filter filter :
        Arrays.asList(
            new NotFilter(right),
            or(gt("b.y"), new NotFilter(gt("b.x"))),
            or(gt("a.x"), gt(JoinLogicalSchema.originalPath("a.v"))),
            or(gt("a.x"), gt("a.*")),
            or(gt("a.x"), gt("missing.x")),
            in(JoinLogicalSchema.originalPath("b.v"), "x", "y"),
            new InFilter("b.x", InFilter.InOp.NOT_IN_OR, singleton(new Value(1L))),
            new InFilter("b.x", InFilter.InOp.IN_OR, singleton(new Value((Object) null))))) {
      apply(
          new FilterPushIntoJoinConditionRule(),
          new Select(new OperatorSource(inner(key)), filter, null),
          false);
      apply(new FilterPushOutJoinConditionRule(), inner(and(key, filter)), false);
    }
    OuterJoin outer = outer(LEFT, false);
    outer.setFilter(and(key, right, kind));
    apply(new FilterPushOutJoinConditionRule(), outer, false);
    pushWhere(outer, and(right, kind), false);
    for (int i = 0; i < 3; i++) {
      List<String> columns = i == 0 ? singletonList("v") : emptyList();
      InnerJoin join =
          new InnerJoin(scan("a.*"), scan("b.*"), "a", "b", key, columns, i == 1, i == 2, HashJoin);
      join.setJoinLogicalSchema(schema(i == 1, columns, i == 2));
      Select where =
          new Select(new OperatorSource(join), and(right, kind, or(gt("v"), gt("b.y"))), null);
      apply(new FilterPushIntoJoinConditionRule(), where, false);
    }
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
  public void qualifiedKeyIsAnOrdinaryColumnForPredicatePushdown() {
    InnerJoin join = (InnerJoin) pushWhere(outer(LEFT, false), gt("b.key"), true);
    assertTrue(child(join.getSourceB()) instanceof Select);
    assertFalse(join.isJoinByKey());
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
            gt(JoinLogicalSchema.originalPath("a.v")),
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
      List<Filter> filters =
          Arrays.asList(gt("v"), gt(JoinLogicalSchema.originalPath("a.v")), gt("b.y"));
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
    }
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
  public void q21PrunesOnlyTheCopiedJoinBelowTheCorrelationProjection() {
    PathFromPart line = new PathFromPart("lineitem", "l1");
    PathFromPart supplier = new PathFromPart("s");
    PathFromPart orders = new PathFromPart("o");
    Filter bySupplier = new PathFilter("l1.supp", Op.E, "s.id");
    Filter byOrder = new PathFilter("l1.order", Op.E, "o.id");
    supplier.setJoinCondition(
        new JoinCondition(JoinType.InnerJoin, bySupplier, emptyList(), false));
    orders.setJoinCondition(new JoinCondition(JoinType.InnerJoin, byOrder, emptyList(), false));
    JoinLogicalSchema first =
        new JoinLogicalSchema(
            Arrays.asList(line, supplier),
            1,
            new HashSet<>(Arrays.asList("l1.order", "l1.date", "l1.region", "l1.id")),
            true);
    Project original =
        new Project(
            new FragmentSource(new FragmentMeta("a", "z", 0, 1)),
            first.getInputScan(true).paths,
            null);
    InnerJoin inner =
        new InnerJoin(
            new OperatorSource(new Rename(new OperatorSource(original), line.getAliasList())),
            scan("s.id"),
            "l1",
            "s",
            bySupplier,
            emptyList());
    inner.setJoinLogicalSchema(first);
    InnerJoin outer =
        new InnerJoin(new OperatorSource(inner), scan("o.id"), null, "o", byOrder, emptyList());
    outer.setJoinLogicalSchema(
        new JoinLogicalSchema(Arrays.asList(line, supplier, orders), 2, emptySet(), true));
    InnerJoin copy = (InnerJoin) outer.copy();
    MarkJoin mark =
        new MarkJoin(
            new OperatorSource(copy),
            scan("x.id"),
            new BoolFilter(true),
            "&mark1",
            false,
            HashJoin,
            singletonList("l1.region"));
    Project keys = new Project(new OperatorSource(mark), singletonList("l1.id"), null, false, true);
    apply(new ColumnPruningRule(), keys, true);
    InnerJoin copiedInner = (InnerJoin) child(copy.getSourceA());
    Project copiedScan = (Project) child(((Rename) child(copiedInner.getSourceA())).getSource());
    assertEquals(
        Arrays.asList("lineitem.id", "lineitem.order", "lineitem.region", "lineitem.supp"),
        copiedScan.getPatterns());
    assertEquals(first.getInputScan(true).paths, original.getPatterns());
    assertTrue(original.getPatterns().contains("lineitem.date"));
  }

  @Test
  public void correlationPruningKeepsOriginalOnAndCurrentFilterDependencies() {
    Filter key = new PathFilter("a.id", Op.E, "b.id");
    PathFromPart b = new PathFromPart("b");
    b.setJoinCondition(
        new JoinCondition(JoinType.InnerJoin, and(key, gt("b.on")), emptyList(), false));
    JoinLogicalSchema schema =
        new JoinLogicalSchema(
            Arrays.asList(new PathFromPart("a"), b),
            1,
            new HashSet<>(Arrays.asList("b.outer", "b.filter")),
            true);
    Project right =
        new Project(
            new FragmentSource(new FragmentMeta("a", "z", 0, 1)),
            schema.getInputScan(false).paths,
            null);
    InnerJoin join =
        new InnerJoin(
            scan("a.id"),
            new OperatorSource(right),
            "a",
            "b",
            and(key, gt("b.filter")),
            emptyList());
    join.setJoinLogicalSchema(schema);
    apply(
        new ColumnPruningRule(),
        new Project(new OperatorSource(join), singletonList("a.id"), null),
        true);
    assertEquals(schema.getInputScan(false).paths, right.getPatterns());
    apply(
        new ColumnPruningRule(),
        new Project(new OperatorSource(join), singletonList("*"), null, false, true),
        true);
    assertEquals(schema.getInputScan(false).paths, right.getPatterns());
    apply(
        new ColumnPruningRule(),
        new Project(new OperatorSource(join), singletonList("a.id"), null, false, true),
        true);
    assertEquals(Arrays.asList("b.filter", "b.id", "b.on"), right.getPatterns());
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
    return JoinRuleGuard.canEliminate(join, index.getParentMap());
  }

  @Test
  public void eliminationGuardOnlyAllowsDistinctOrMarkAncestors() {
    OuterJoin join = outer(LEFT, false);
    Project project = new Project(new OperatorSource(join), singletonList("a.*"), null);
    assertFalse(canEliminate(project, join));
    Project other = new Project(new OperatorSource(join), singletonList("ba.v"), null);
    assertFalse(canEliminate(new Distinct(new OperatorSource(other), singletonList("ba.v")), join));
    for (boolean natural : Arrays.asList(false, true)) {
      OuterJoin merged =
          new OuterJoin(
              scan("a.*"),
              scan("b.*"),
              "a",
              "b",
              LEFT,
              null,
              natural ? emptyList() : singletonList("v"),
              natural,
              false,
              HashJoin);
      Project onlyLeft = new Project(new OperatorSource(merged), singletonList("a.x"), null);
      assertFalse(
          canEliminate(new Distinct(new OperatorSource(onlyLeft), singletonList("a.x")), merged));
    }
    assertFalse(
        canEliminate(
            new MarkJoin(
                new OperatorSource(project),
                scan("c.*"),
                new BoolFilter(true),
                "&mark1",
                false,
                HashJoin),
            join));
    Limit limited = new Limit(new OperatorSource(project), 1, 0);
    assertFalse(
        canEliminate(new Distinct(new OperatorSource(limited), singletonList("a.*")), join));
    Select residual =
        new Select(new OperatorSource(join), gt(JoinLogicalSchema.originalPath("b.v")), null);
    Project filtered = new Project(new OperatorSource(residual), singletonList("a.*"), null);
    assertFalse(
        canEliminate(new Distinct(new OperatorSource(filtered), singletonList("a.*")), join));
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
