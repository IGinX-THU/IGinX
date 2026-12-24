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
package cn.edu.tsinghua.iginx.metadata.entity;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MAX_VAL;
import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MIN_VAL;

import java.util.Objects;

public final class KeyInterval {

  private long startKey;

  private long endKey;

  public KeyInterval(long startKey, long endKey) {
    this.startKey = startKey;
    this.endKey = endKey;
  }

  public long getStartKey() {
    return startKey;
  }

  public void setStartKey(long startKey) {
    this.startKey = startKey;
  }

  public long getSpan() {
    // A valid signed interval can be wider than Long.MAX_VALUE.
    return startKey < 0 && endKey > Long.MAX_VALUE + startKey ? Long.MAX_VALUE : endKey - startKey;
  }

  public long getEndKey() {
    return endKey;
  }

  public void setEndKey(long endKey) {
    this.endKey = endKey;
  }

  @Override
  public String toString() {
    return "" + startKey;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    KeyInterval that = (KeyInterval) o;
    return startKey == that.startKey && endKey == that.endKey;
  }

  @Override
  public int hashCode() {
    return Objects.hash(startKey, endKey);
  }

  /** Fragment ranges are half-open. Older metadata callers also use [k,k] for a point lookup. */
  public boolean isIntersect(KeyInterval keyInterval) {
    if (keyInterval.startKey == keyInterval.endKey) {
      return startKey <= keyInterval.startKey && keyInterval.startKey < endKey;
    }
    return overlaps(keyInterval.startKey, keyInterval.endKey);
  }

  /** Strict half-open overlap, including for an empty predicate range. */
  public boolean overlaps(long begin, long end) {
    return Math.max(startKey, begin) < Math.min(endKey, end);
  }

  public boolean isBefore(KeyInterval keyInterval) {
    return endKey <= keyInterval.startKey;
  }

  public boolean isAfter(KeyInterval keyInterval) {
    return keyInterval.startKey == keyInterval.endKey
        ? startKey > keyInterval.endKey
        : startKey >= keyInterval.endKey;
  }

  public KeyInterval getIntersectWithLCRO(KeyInterval keyInterval) {
    long start = Math.max(keyInterval.startKey, startKey);
    long end = Math.min(keyInterval.endKey, endKey);
    return new KeyInterval(start, end);
  }

  public static KeyInterval getDefaultKeyInterval() {
    return new KeyInterval(KEY_MIN_VAL, KEY_MAX_VAL);
  }
}
