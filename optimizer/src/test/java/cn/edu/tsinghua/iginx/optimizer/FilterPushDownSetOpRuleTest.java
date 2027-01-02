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
package cn.edu.tsinghua.iginx.optimizer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.BinaryExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.CaseWhenExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.ConstantExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.operator.AbstractBinaryOperator;
import cn.edu.tsinghua.iginx.engine.shared.operator.Except;
import cn.edu.tsinghua.iginx.engine.shared.operator.Intersect;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Select;
import cn.edu.tsinghua.iginx.engine.shared.operator.Union;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ExprFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.InFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.BaseTagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.visitor.IndexVisitor;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import cn.edu.tsinghua.iginx.logical.optimizer.core.RuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.rbo.RBORuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.FilterPushDownSetOpRule;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

/** SetOperator的结果使用左侧的列名，下推到右侧的Filter必须换成右侧对应位置的列，换不了时原位置的Filter必须保留 */
public class FilterPushDownSetOpRuleTest {

  private final Source scanA = scan("a.k", "a.v");

  private final Source scanB = scan("b.k", "b.w");

  private final FilterPushDownSetOpRule rule = new FilterPushDownSetOpRule();

  @Test
  public void testSameColumnsWithoutTagFilter() {
    for (AbstractBinaryOperator setOp : setOperators(paths("k", "v"), paths("k", "v"))) {
      assertPushedToBothSides(setOp, greater("k", 1), "k > 1", "k > 1");
    }
  }

  @Test
  public void testDifferentColumnsUsePosition() {
    for (AbstractBinaryOperator setOp : setOperators(paths("a.k", "a.v"), paths("b.k", "b.w"))) {
      assertPushedToBothSides(setOp, greater("a.v", 1), "a.v > 1", "b.w > 1");
    }
  }

  @Test
  public void testSwappedColumns() {
    // select k, v from a union all select v, k from a
    assertPushedToBothSides(
        unionAll(paths("k", "v"), paths("v", "k")), greater("k", 1), "k > 1", "v > 1");
  }

  @Test
  public void testAllFilterTypes() {
    List<String> left = paths("a.k", "a.v");
    List<String> right = paths("b.k", "b.w");
    assertPushedToBothSides(
        unionAll(left, right), new PathFilter("a.k", Op.L, "a.v"), "a.k < a.v", "b.k < b.w");
    assertPushedToBothSides(unionAll(left, right), new KeyFilter(Op.GE, 3), "key >= 3", "key >= 3");
    assertPushedToBothSides(
        unionAll(left, right),
        new AndFilter(Arrays.asList(greater("a.k", 1), greater("a.v", 2))),
        "(a.k > 1 && a.v > 2)",
        "(b.k > 1 && b.w > 2)");

    AbstractBinaryOperator setOp = unionAll(left, right);
    InFilter in =
        new InFilter("a.v", InFilter.InOp.IN_AND, Collections.singletonList(new Value(1L)));
    push(setOp, in, null);
    assertEquals("a.v", ((InFilter) select(setOp.getSourceA()).getFilter()).getPath());
    assertEquals("b.w", ((InFilter) select(setOp.getSourceB()).getFilter()).getPath());
  }

  @Test
  public void testExpressionFilter() {
    Expression sum =
        new BinaryExpression(
            new BaseExpression("a.k"),
            new BaseExpression("a.v"),
            cn.edu.tsinghua.iginx.engine.shared.expr.Operator.PLUS);
    assertPushedToBothSides(
        unionAll(paths("a.k", "a.v"), paths("b.k", "b.w")),
        new ExprFilter(sum, Op.G, new ConstantExpression(3L)),
        "a.k + a.v > 3",
        "b.k + b.w > 3");
  }

  @Test
  public void testTagFilterIsCopied() {
    TagFilter tagFilter = new BaseTagFilter("t", "v1");
    AbstractBinaryOperator setOp = unionAll(paths("a.k"), paths("b.k"));
    push(setOp, greater("a.k", 1), tagFilter);
    assertTagFilterCopied(tagFilter, select(setOp.getSourceA()).getTagFilter());
    assertTagFilterCopied(tagFilter, select(setOp.getSourceB()).getTagFilter());
  }

  @Test
  public void testWildcardKeepsFilterAbove() {
    // select * from a union all select * from b，两侧的Order都是*，但是实际的列名不同
    for (AbstractBinaryOperator setOp : setOperators(paths("*"), paths("*"))) {
      assertPushedToLeftOnly(setOp, greater("a.k", 1));
    }
    for (AbstractBinaryOperator setOp : setOperators(paths("a.*"), paths("b.k", "b.w"))) {
      assertPushedToLeftOnly(setOp, greater("a.k", 1));
    }
  }

  @Test
  public void testUnknownColumnKeepsFilterAbove() {
    assertPushedToLeftOnly(unionAll(paths("a.k", "a.v"), paths("b.k", "b.w")), greater("a.*", 1));
  }

  @Test
  public void testAmbiguousColumnKeepsFilterAbove() {
    // select k, k from a union all select k, w from b，无法确定k对应右侧的哪一列
    assertPushedToLeftOnly(unionAll(paths("a.k", "a.k"), paths("b.k", "b.w")), greater("a.k", 1));
    assertPushedToBothSides(
        unionAll(paths("a.k", "a.k"), paths("b.k", "b.k")),
        greater("a.k", 1),
        "a.k > 1",
        "b.k > 1");
  }

  @Test
  public void testCaseWhenKeepsFilterAbove() {
    // CASE WHEN条件中的列不能保证全部被替换
    Expression caseWhen =
        new CaseWhenExpression(
            Collections.singletonList(greater("a.k", 1)),
            Collections.singletonList(new BaseExpression("a.v")),
            new ConstantExpression(0L),
            "case");
    assertPushedToLeftOnly(
        unionAll(paths("a.k", "a.v"), paths("b.k", "b.w")),
        new ExprFilter(caseWhen, Op.G, new ConstantExpression(3L)));
  }

  private void assertPushedToBothSides(
      AbstractBinaryOperator setOp, Filter filter, String left, String right) {
    Operator result = push(setOp, filter, null);
    assertSame(setOp, result);
    assertFilter(left, setOp.getSourceA(), scanA);
    assertFilter(right, setOp.getSourceB(), scanB);
  }

  private void assertPushedToLeftOnly(AbstractBinaryOperator setOp, Filter filter) {
    String expected = filter.toString();
    Operator result = push(setOp, filter, null);
    assertTrue(result instanceof Select, "filter above the set operator is lost");
    assertEquals(expected, ((Select) result).getFilter().toString());
    assertSame(setOp, child(((Select) result).getSource()));
    assertFilter(expected, setOp.getSourceA(), scanA);
    assertSame(scanB, setOp.getSourceB());
    // 保留在原位置的Select不能反复下推
    assertFalse(rule.matches(call(parentOf(result))));
  }

  private static void assertFilter(String expected, Source actual, Source source) {
    Select select = select(actual);
    assertEquals(expected, select.getFilter().toString());
    assertNull(select.getTagFilter());
    assertSame(source, select.getSource());
  }

  private static void assertTagFilterCopied(TagFilter expected, TagFilter actual) {
    assertNotSame(expected, actual);
    assertEquals(expected.toString(), actual.toString());
  }

  /** 返回规则执行后，原来Select所在位置的算子 */
  private Operator push(AbstractBinaryOperator setOp, Filter filter, TagFilter tagFilter) {
    Project root = parentOf(new Select(new OperatorSource(setOp), filter, tagFilter));
    RuleCall call = call(root);
    assertTrue(rule.matches(call));
    rule.onMatch(call);
    return child(root.getSource());
  }

  private static Project parentOf(Operator operator) {
    return new Project(new OperatorSource(operator), paths("a.k"), null);
  }

  private static RuleCall call(Project root) {
    IndexVisitor visitor = new IndexVisitor();
    root.accept(visitor);
    return new RBORuleCall(
        child(root.getSource()), visitor.getParentMap(), visitor.getChildrenMap(), null);
  }

  private List<AbstractBinaryOperator> setOperators(List<String> left, List<String> right) {
    return Arrays.asList(
        unionAll(left, right),
        new Union(scanA, scanB, left, right, true),
        new Intersect(scanA, scanB, left, right, true),
        new Except(scanA, scanB, left, right, true));
  }

  private Union unionAll(List<String> left, List<String> right) {
    return new Union(scanA, scanB, left, right, false);
  }

  private static Filter greater(String path, long value) {
    return new ValueFilter(path, Op.G, new Value(value));
  }

  private static Select select(Source source) {
    return (Select) child(source);
  }

  private static Operator child(Source source) {
    return ((OperatorSource) source).getOperator();
  }

  private static Source scan(String... columns) {
    FragmentMeta fragment = new FragmentMeta(null, null, 0, Long.MAX_VALUE);
    return new OperatorSource(new Project(new FragmentSource(fragment), paths(columns), null));
  }

  private static List<String> paths(String... paths) {
    return Arrays.asList(paths);
  }
}
