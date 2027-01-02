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
package cn.edu.tsinghua.iginx;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import org.junit.Test;

public class CurveMatcherTest {

  private static final int ROUNDS = 50;

  private static final List<Double> CURVE =
      Arrays.asList(0.0, 10.0, 25.0, 12.0, -8.0, -20.0, -5.0, 3.0);

  @Test
  public void testSmallestKeyWinsAmongEqualDistances() {
    // the curve appears at keys 105, 113, 121, ...
    List<Double> values = new ArrayList<>(Arrays.asList(4.0, 4.0, 4.0, 4.0, 4.0));
    for (int i = 0; i < 20; i++) {
      values.addAll(CURVE);
    }
    List<Long> keys = keysFrom(100, values.size());
    CurveMatcher matcher = new CurveMatcher(CURVE, 1);

    for (int round = 0; round < ROUNDS; round++) {
      CurveMatcher.Match match = matcher.findBestMatch(keys, values).get();
      assertEquals("round " + round, 0.0, match.getDistance(), 0.0);
      assertEquals("round " + round, 105, match.getKey());
    }
  }

  @Test
  public void testClosestWindowWins() {
    // the curve appears only once, at key 137, between windows that do not match it
    Random random = new Random(0);
    List<Double> values = new ArrayList<>();
    for (int i = 0; i < 200; i++) {
      values.add(random.nextDouble() * 50);
    }
    for (int i = 0; i < CURVE.size(); i++) {
      values.set(37 + i, CURVE.get(i));
    }
    List<Long> keys = keysFrom(100, values.size());
    CurveMatcher matcher = new CurveMatcher(CURVE, 1);

    for (int round = 0; round < ROUNDS; round++) {
      CurveMatcher.Match match = matcher.findBestMatch(keys, values).get();
      assertEquals("round " + round, 0.0, match.getDistance(), 0.0);
      assertEquals("round " + round, 137, match.getKey());
    }
  }

  @Test
  public void testNoMatchWithoutCompleteWindow() {
    CurveMatcher matcher = new CurveMatcher(CURVE, 1);

    assertFalse(
        matcher.findBestMatch(Collections.emptyList(), Collections.emptyList()).isPresent());
    assertFalse(matcher.findBestMatch(keysFrom(0, 3), CURVE.subList(0, 3)).isPresent());
  }

  private static List<Long> keysFrom(long start, int count) {
    List<Long> keys = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      keys.add(start + i);
    }
    return keys;
  }
}
