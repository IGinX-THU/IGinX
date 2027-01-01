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
package cn.edu.tsinghua.iginx.engine.physical.storage.domain;

import static org.junit.jupiter.api.Assertions.assertEquals;

import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import java.util.ArrayList;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

public class DataAreaTest {
  private static final DataArea AREA = new DataArea("unit1", new KeyInterval(-2, 3));
  private static final Filter LEFT = new KeyFilter(Op.GE, -2);
  private static final Filter RIGHT = new KeyFilter(Op.L, 3);
  private static final Filter VALUE = new ValueFilter("a.v", Op.G, new Value(1L));

  @Test
  public void aPredicateIsRestrictedToTheHalfOpenIntervalOfTheArea() {
    assertEquals(new AndFilter(Arrays.asList(LEFT, RIGHT)), AREA.restrict(null));
    assertEquals(new AndFilter(Arrays.asList(LEFT, RIGHT, VALUE)), AREA.restrict(VALUE));
  }

  @Test
  public void theTermsOfAConjunctionStayDirectAndTheInputIsNotChanged() {
    Filter key = new KeyFilter(Op.NE, 0);
    Filter input = new AndFilter(new ArrayList<>(Arrays.asList(VALUE, key)));
    Filter copy = input.copy();
    assertEquals(new AndFilter(Arrays.asList(LEFT, RIGHT, VALUE, key)), AREA.restrict(input));
    assertEquals(copy, input);
  }
}
