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

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.physical.exception.IntegerOverflowException;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.expr.BinaryExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.ConstantExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import org.junit.jupiter.api.Test;

public class FilterUtilsTest {

  private static final Header HEADER =
      new Header(
          Field.KEY,
          Arrays.asList(new Field("t.a", DataType.LONG), new Field("t.b", DataType.LONG)));

  private static final Filter A = new ValueFilter("t.a", Op.G, new Value(0L));

  private static final Filter B = new ValueFilter("t.b", Op.G, new Value(0L));

  private static Row row(Long a, Long b) {
    return new Row(HEADER, 1L, new Object[] {a, b});
  }

  private static Filter and(Filter... children) {
    return new AndFilter(Arrays.asList(children));
  }

  private static Filter or(Filter... children) {
    return new OrFilter(Arrays.asList(children));
  }

  /** A condition that cannot be evaluated. */
  private static Filter failing() {
    BinaryExpression overflow =
        new BinaryExpression(
            new ConstantExpression(Long.MAX_VALUE), new ConstantExpression(1L), Operator.PLUS);
    overflow.setExact(true);
    return new ExprFilter(overflow, Op.G, new ConstantExpression(0L));
  }

  @Test
  public void conditionsAfterOneThatDoesNotHoldAreNotEvaluated() throws Exception {
    assertThrows(
        IntegerOverflowException.class, () -> FilterUtils.validate(and(A, failing()), row(1L, 1L)));
    assertFalse(FilterUtils.validate(and(A, failing()), row(-1L, 1L)));
    assertFalse(FilterUtils.validate(and(A, failing()), row(null, 1L)));
    assertFalse(FilterUtils.validate(or(and(A, failing()), B), row(null, null)));
    assertTrue(FilterUtils.validate(or(A, failing()), row(1L, null)));
  }

  @Test
  public void nullValuesLeaveNegatedConditionsUnknown() throws Exception {
    Filter notBoth = new NotFilter(and(A, B));
    assertTrue(FilterUtils.validate(notBoth, row(null, -1L)));
    assertFalse(FilterUtils.validate(notBoth, row(null, 1L)));
    assertFalse(FilterUtils.validate(notBoth, row(1L, 1L)));
    Filter neither = new NotFilter(or(A, B));
    assertTrue(FilterUtils.validate(neither, row(-1L, -1L)));
    assertFalse(FilterUtils.validate(neither, row(null, -1L)));
    assertNull(FilterUtils.evaluate(and(A, B), row(null, 1L)));
  }

  /** 哈希键只能来自一定成立的等值条件，否则会漏掉只满足其他条件的行 */
  @Test
  public void onlyEqualitiesThatMustHoldAreHashKeys() {
    Filter equal = new PathFilter("a.a", Op.E, "b.a");
    Filter otherEqual = new PathFilter("a.b", Op.E, "b.b");
    Filter less = new PathFilter("a.b", Op.L, "b.c");

    assertEquals(Arrays.asList(equal), FilterUtils.getEqualPathFilter(equal));
    assertEquals(Arrays.asList(equal), FilterUtils.getEqualPathFilter(and(less, equal)));
    assertEquals(
        Arrays.asList(equal, otherEqual),
        FilterUtils.getEqualPathFilter(and(A, and(equal, less), otherEqual)));
    assertEquals(
        Arrays.asList(otherEqual),
        FilterUtils.getEqualPathFilter(and(or(equal, less), otherEqual)));
    assertEquals(Arrays.asList(equal), FilterUtils.getEqualPathFilter(or(equal)));
    for (Filter filter :
        Arrays.asList(
            A,
            less,
            new BoolFilter(true),
            or(equal, otherEqual),
            new NotFilter(equal),
            new NotFilter(new PathFilter("a.a", Op.NE, "b.a")),
            and(less, new NotFilter(equal), or(equal, less)))) {
      assertEquals(Collections.emptyList(), FilterUtils.getEqualPathFilter(filter), "" + filter);
      assertFalse(FilterUtils.canUseHashJoin(filter), "" + filter);
    }
    for (Filter filter : Arrays.asList(equal, and(less, equal), or(equal))) {
      assertTrue(FilterUtils.canUseHashJoin(filter), "" + filter);
    }
    assertFalse(FilterUtils.canUseHashJoin(null));
  }

  /** 列裁剪用它决定读取哪些列。漏掉NOT中的列时，条件按空值计算，结果会少行 */
  @Test
  public void columnsInsideNotAreCollected() {
    Filter filter = and(A, new NotFilter(or(new PathFilter("a.a", Op.E, "b.a"), new NotFilter(B))));
    assertEquals(
        new HashSet<>(Arrays.asList("t.a", "t.b", "a.a", "b.a")),
        new HashSet<>(FilterUtils.getAllPathsFromFilter(filter)));
  }
}
