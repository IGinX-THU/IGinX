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
package cn.edu.tsinghua.iginx.utils;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;
import org.junit.Test;

public class CurveMatchUtilsTest {

  @Test
  public void testConcurrentCalcDTWMatchesSequential() {
    Random random = new Random(0);
    for (int curveSize : new int[] {2, 8, 64, 256}) {
      List<Double> query = CurveMatchUtils.norm(randomValues(random, curveSize));
      int maxWarpingWindow = (int) Math.ceil(curveSize / 4.0);
      List<Double> upper = CurveMatchUtils.getWindow(query, maxWarpingWindow, true);
      List<Double> lower = CurveMatchUtils.getWindow(query, maxWarpingWindow, false);
      List<List<Double>> sequences = new ArrayList<>();
      for (int i = 0; i < 200; i++) {
        sequences.add(randomValues(random, curveSize));
      }
      // a sequence with the same shape as the query has no distance to it
      sequences.add(query);

      double[] sequential =
          IntStream.range(0, sequences.size())
              .mapToDouble(i -> calcDTW(query, sequences.get(i), maxWarpingWindow, upper, lower))
              .toArray();
      double[] concurrent =
          IntStream.range(0, sequences.size())
              .parallel()
              .mapToDouble(i -> calcDTW(query, sequences.get(i), maxWarpingWindow, upper, lower))
              .toArray();

      assertArrayEquals("curve size " + curveSize, sequential, concurrent, 0.0);
      assertEquals("curve size " + curveSize, 0.0, sequential[sequences.size() - 1], 1e-9);
    }
  }

  private static double calcDTW(
      List<Double> query,
      List<Double> sequence,
      int maxWarpingWindow,
      List<Double> upper,
      List<Double> lower) {
    return CurveMatchUtils.calcDTW(
        query, sequence, maxWarpingWindow, Double.MAX_VALUE, upper, lower);
  }

  private static List<Double> randomValues(Random random, int count) {
    List<Double> values = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      values.add(random.nextDouble() * 50);
    }
    return values;
  }
}
