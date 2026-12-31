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
package cn.edu.tsinghua.iginx.filesystem.common;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MAX_VAL;
import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MIN_VAL;

import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import com.google.common.collect.BoundType;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import java.util.ArrayList;
import java.util.List;

public class Ranges {
  private Ranges() {}

  public static Range<Long> toClosedLongRange(Range<Long> range) {
    Range<Long> domain = Range.closed(KEY_MIN_VAL, KEY_MAX_VAL - 1);
    if (!range.isConnected(domain)) {
      return Range.closedOpen(KEY_MIN_VAL, KEY_MIN_VAL);
    }
    range = range.intersection(domain);
    long lower = range.lowerEndpoint();
    if (range.lowerBoundType() == BoundType.OPEN) {
      lower++;
    }
    long upper = range.upperEndpoint();
    if (range.upperBoundType() == BoundType.OPEN) {
      upper--;
    }
    return lower > upper ? Range.closedOpen(lower, lower) : Range.closed(lower, upper);
  }

  public static List<KeyRange> toKeyRanges(RangeSet<Long> rangeset) {
    List<KeyRange> keyRanges = new ArrayList<>();
    for (Range<Long> range : rangeset.asRanges()) {
      Range<Long> closedRange = toClosedLongRange(range);
      if (closedRange.isEmpty()) {
        continue;
      }
      KeyRange keyRange =
          new KeyRange(closedRange.lowerEndpoint(), true, closedRange.upperEndpoint(), true);
      keyRanges.add(keyRange);
    }
    return keyRanges;
  }

  public static boolean notEmpty(Range<Long> closedRange) {
    return false;
  }
}
