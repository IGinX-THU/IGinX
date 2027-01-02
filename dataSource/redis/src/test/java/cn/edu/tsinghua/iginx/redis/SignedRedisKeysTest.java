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
package cn.edu.tsinghua.iginx.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.redis.tools.DataCoder;
import cn.edu.tsinghua.iginx.redis.tools.FilterUtils;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.Collections;
import org.junit.jupiter.api.Test;

public class SignedRedisKeysTest {
  @Test
  public void closedLexRangesExcludeTheComparedKey() {
    assertEquals(
        Arrays.asList(new Pair<>(Long.MIN_VALUE + 1, -2L), new Pair<>(0L, Long.MAX_VALUE - 1)),
        FilterUtils.keyRangesFrom(new KeyFilter(Op.NE, -1)));
    assertEquals(
        Collections.singletonList(new Pair<>(-1L, -1L)),
        FilterUtils.keyRangesFrom(new KeyFilter(Op.E, -1)));
    assertTrue(FilterUtils.keyRangesFrom(new KeyFilter(Op.G, Long.MAX_VALUE - 1)).isEmpty());
    assertTrue(FilterUtils.keyRangesFrom(new KeyFilter(Op.L, Long.MIN_VALUE + 1)).isEmpty());
  }

  @Test
  public void binaryMembersSortInSignedKeyOrder() {
    BigInteger previous = BigInteger.ZERO;
    for (long key : new long[] {Long.MIN_VALUE + 1, -2, -1, 0, 1, Long.MAX_VALUE - 1}) {
      byte[] member = DataCoder.encode(key);
      assertEquals(key, DataCoder.decodeToLong(member));
      BigInteger current = new BigInteger(1, member);
      assertTrue(current.compareTo(previous) > 0);
      previous = current;
    }
  }
}
