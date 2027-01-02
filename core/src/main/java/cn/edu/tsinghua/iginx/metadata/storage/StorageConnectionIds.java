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
package cn.edu.tsinghua.iginx.metadata.storage;

import java.util.Arrays;
import java.util.stream.LongStream;

/** Persist canonical sets even when upgrading a node that wrote unordered duplicate ids. */
public final class StorageConnectionIds {
  private StorageConnectionIds() {}

  public static long[] merge(long[] ids, LongStream added) {
    return LongStream.concat(Arrays.stream(ids), added).distinct().sorted().toArray();
  }

  public static boolean contains(long[] ids, long target) {
    return Arrays.stream(ids).anyMatch(id -> id == target);
  }

  public static long[] without(long[] ids, long target) {
    return Arrays.stream(ids).filter(id -> id != target).distinct().sorted().toArray();
  }
}
