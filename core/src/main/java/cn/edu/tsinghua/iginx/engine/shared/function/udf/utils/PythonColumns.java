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
package cn.edu.tsinghua.iginx.engine.shared.function.udf.utils;

import java.util.regex.Pattern;

/** Wire names only. Python scripts may drop or reorder columns before returning them. */
public final class PythonColumns {
  public static final String KEY = "key";
  static final String NO_KEY_TYPE = "__iginx_no_key__";

  // Only the exact lower-case token is reserved. Quote every collision, including literal
  // `key`, ``key``, etc., so removing a single layer is reversible.
  private static final Pattern RESERVED = Pattern.compile("(`*)key\\1");

  private PythonColumns() {}

  public static String encodeValue(String name) {
    return RESERVED.matcher(name).matches() ? "`" + name + "`" : name;
  }

  public static String decodeValue(String name) {
    return name.startsWith("`") && RESERVED.matcher(name).matches()
        ? name.substring(1, name.length() - 1)
        : name;
  }
}
