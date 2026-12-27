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
package cn.edu.tsinghua.iginx.engine.key;

import static cn.edu.tsinghua.iginx.engine.key.KeyPlan.error;
import static cn.edu.tsinghua.iginx.engine.shared.SqlControl.checkCancelled;

import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** AS KEY turns an ordinary value of each row into its row key. */
final class KeyReplacement {
  private static final int MAX_KEYS_PER_PARTITION = 1 << 18;

  private KeyReplacement() {}

  static void apply(List<Object[]> rows, int column) {
    for (Object[] row : rows) {
      checkCancelled();
      row[column] = toKey(row[column]);
    }
    verify(rows, column, new HashSet<>(), 0L, 0L);
  }

  /**
   * Data already stores the entire SQL page in input order. Replay it for large key partitions
   * instead of retaining an unbounded second copy of the keys or reordering the result.
   */
  private static void verify(
      List<Object[]> rows, int column, Set<Long> keys, long mask, long prefix) {
    keys.clear();
    long first = 0;
    for (Object[] row : rows) {
      checkCancelled();
      Long key = (Long) row[column];
      if ((key & mask) != prefix) {
        continue;
      }
      if (keys.isEmpty()) {
        first = key;
      }
      if (!keys.add(key)) {
        throw error("duplicated key found: " + key);
      }
      if (keys.size() > MAX_KEYS_PER_PARTITION) {
        // Split on a differing bit: both partitions are nonempty, depth is at most 64.
        long bit = Long.lowestOneBit(first ^ key);
        verify(rows, column, keys, mask | bit, prefix);
        verify(rows, column, keys, mask | bit, prefix | bit);
        return;
      }
    }
  }

  private static long toKey(Object value) {
    long key;
    if (value instanceof Long || value instanceof Integer) {
      key = ((Number) value).longValue();
    } else if (value instanceof Boolean) {
      key = (Boolean) value ? 1L : 0L;
    } else if (value instanceof Double || value instanceof Float) {
      double number = ((Number) value).doubleValue();
      // Long.MAX_VALUE rounds up to 2^63 as a double. Test the open upper bound explicitly.
      if (!Double.isFinite(number) || number < -0x1p63 || number >= 0x1p63) {
        throw error("The number " + number + " is outside the AS KEY range.");
      }
      key = Math.round(number);
    } else if (value instanceof byte[] || value instanceof String) {
      String text =
          value instanceof byte[]
              ? new String((byte[]) value, StandardCharsets.UTF_8)
              : (String) value;
      try {
        key = Long.parseLong(text);
      } catch (NumberFormatException ex) {
        throw error("The value '" + text + "' is not a valid integer for AS KEY.");
      }
    } else {
      throw error("The value " + value + " is not valid for AS KEY.");
    }
    if (key == Row.NON_EXISTED_KEY || key == Long.MAX_VALUE) {
      throw error("The value " + key + " is reserved and cannot be used as a row key.");
    }
    return key;
  }
}
