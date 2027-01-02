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

import cn.edu.tsinghua.iginx.utils.CurveMatchUtils;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

/** Finds the window of a series whose shape is the closest to a queried curve. */
final class CurveMatcher {

  private static final Comparator<Match> CLOSEST_THEN_SMALLEST_KEY =
      Comparator.comparingDouble(Match::getDistance).thenComparingLong(Match::getKey);

  private final int curveQuerySize;

  private final long curveUnit;

  private final int maxWarpingWindow;

  private final List<Double> query;

  private final List<Double> upper;

  private final List<Double> lower;

  CurveMatcher(List<Double> curveQuery, long curveUnit) {
    this.curveQuerySize = curveQuery.size();
    this.curveUnit = curveUnit;
    this.query =
        CurveMatchUtils.norm(
            CurveMatchUtils.calcShapePattern(curveQuery, true, true, true, 0.1, 0.05));
    this.maxWarpingWindow = (int) Math.ceil(query.size() / 4.0);
    this.upper = CurveMatchUtils.getWindow(query, maxWarpingWindow, true);
    this.lower = CurveMatchUtils.getWindow(query, maxWarpingWindow, false);
  }

  /**
   * Compares every complete window of a series with the queried curve.
   *
   * @return the window with the smallest distance, the one with the smallest key among equal
   *     distances, or empty if no window can be compared
   */
  Optional<Match> findBestMatch(List<Long> keys, List<Double> values) {
    return IntStream.range(0, keys.size())
        .parallel()
        .mapToObj(startIndex -> matchWindow(keys, values, startIndex))
        .filter(match -> match != null && match.distance < Double.MAX_VALUE)
        .min(CLOSEST_THEN_SMALLEST_KEY);
  }

  /** Returns null if the series ends before the window is complete. */
  private Match matchWindow(List<Long> keys, List<Double> values, int startIndex) {
    List<Double> window =
        CurveMatchUtils.fetch(keys, values, startIndex, curveUnit, curveQuerySize);
    if (window.size() != curveQuerySize) {
      return null;
    }
    double distance =
        CurveMatchUtils.calcDTW(
            query,
            CurveMatchUtils.calcShapePattern(window, true, true, true, 0.1, 0.05),
            maxWarpingWindow,
            Double.MAX_VALUE,
            upper,
            lower);
    return new Match(keys.get(startIndex), distance);
  }

  /** The start key of a window, together with the distance of that window to the queried curve. */
  static final class Match {

    private final long key;

    private final double distance;

    private Match(long key, double distance) {
      this.key = key;
      this.distance = distance;
    }

    long getKey() {
      return key;
    }

    double getDistance() {
      return distance;
    }
  }
}
