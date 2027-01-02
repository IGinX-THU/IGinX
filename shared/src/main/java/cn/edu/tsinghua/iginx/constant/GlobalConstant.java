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
package cn.edu.tsinghua.iginx.constant;

public class GlobalConstant {

  public static final String KEY_NAME = "key";

  public static final String DOT = ".";

  public static final String ESCAPED_DOT = "\\.";

  public static final String CLEAR_DUMMY_DATA_CAUTION =
      "Unable to delete data from read-only nodes. The data of the writable nodes has been cleared.";

  public static final String NO_WRITABLE_FRAGMENT_CAUTION =
      "There is no writable fragment, no need to clear data.";

  public static final Long KEY_MIN_VAL = Long.MIN_VALUE + 1;

  public static final Long KEY_MAX_VAL = Long.MAX_VALUE;

  /** Annotations are stored at this row key and the next one, the last two writable keys. */
  public static final long ANNOTATION_MIN_KEY = Long.MAX_VALUE - 2;

  public static final String TRANSFORM_PREFIX = "transform";
}
