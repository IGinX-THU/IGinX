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
package cn.edu.tsinghua.iginx.relational.tools;

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.BoolFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.FilterType;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.InFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.NotFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.OrFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import java.util.Arrays;
import java.util.Collections;
import java.util.Set;
import org.junit.jupiter.api.Test;

public class BinaryShadowUtilsTest {

  private static final Set<String> SHADOWED = Collections.singleton("t.c");

  private static final byte[] NON_TEXT = {(byte) 0x80};

  @Test
  public void hexRoundTrip() {
    byte[] bytes = {0, 1, (byte) 0x7f, (byte) 0x80, (byte) 0xff, 'a'};
    String hex = BinaryShadowUtils.toHex(bytes);
    assertEquals("00017f80ff61", hex);
    assertArrayEquals(bytes, BinaryShadowUtils.fromHex(hex));
  }

  @Test
  public void shadowNaming() {
    String shadow = BinaryShadowUtils.toShadow("c-k=v");
    assertEquals("c-k=v$bin", shadow);
    assertTrue(BinaryShadowUtils.isShadow(shadow));
    assertFalse(BinaryShadowUtils.isShadow("c-k=v"));
    assertEquals("c-k=v", BinaryShadowUtils.toBase(shadow));
  }

  @Test
  public void textEqualityIsPushedDown() {
    Filter filter = new ValueFilter("t.c", Op.E, new Value("abc"));
    assertEquals(filter, BinaryShadowUtils.pushDownFilter(filter, SHADOWED));

    Filter in = new InFilter("t.c", InFilter.InOp.IN_OR, Arrays.asList(new Value("a")));
    assertEquals(in, BinaryShadowUtils.pushDownFilter(in, SHADOWED));
  }

  @Test
  public void unsupportedPredicatesBecomeTrue() {
    Filter[] filters = {
      new ValueFilter("t.c", Op.E, new Value(NON_TEXT)),
      new ValueFilter("t.c", Op.G, new Value("a")),
      new ValueFilter("t.c", Op.NE, new Value("a")),
      new ValueFilter("t.*", Op.NE, new Value("a")),
      new InFilter("t.c", InFilter.InOp.NOT_IN_AND, Arrays.asList(new Value("a"))),
      new InFilter("t.c", InFilter.InOp.IN_OR, Arrays.asList(new Value(NON_TEXT))),
      new PathFilter("t.c", Op.E, "t.d"),
      new OrFilter(
          Arrays.asList(
              new ValueFilter("t.c", Op.G, new Value("a")),
              new ValueFilter("t.d", Op.E, new Value(1)))),
    };
    for (Filter filter : filters) {
      Filter result = BinaryShadowUtils.pushDownFilter(filter, SHADOWED);
      assertEquals(FilterType.Bool, result.getType(), filter.toString());
      assertTrue(((BoolFilter) result).isTrue(), filter.toString());
    }
  }

  @Test
  public void otherColumnsAreUntouched() {
    Filter other = new ValueFilter("t.d", Op.G, new Value(NON_TEXT));
    assertSame(other, BinaryShadowUtils.pushDownFilter(other, SHADOWED));

    Filter and =
        new AndFilter(
            Arrays.asList(
                new ValueFilter("t.c", Op.G, new Value("a")),
                new ValueFilter("t.d", Op.E, new Value(1))));
    Filter result = BinaryShadowUtils.pushDownFilter(and, SHADOWED);
    assertEquals(new ValueFilter("t.d", Op.E, new Value(1)), result);
  }

  /** NOT(s = 'hello') 消除后是 s != 'hello'，对有影子列的列不能下推。若先按内层 = 判断“支持”再决定是否消 NOT，会错误地原样返回。 */
  @Test
  public void notEqualityBecomesTrue() {
    Filter filter = new NotFilter(new ValueFilter("t.c", Op.E, new Value("hello")));
    Filter result = BinaryShadowUtils.pushDownFilter(filter, SHADOWED);
    assertEquals(FilterType.Bool, result.getType());
    assertTrue(((BoolFilter) result).isTrue());
  }
}
