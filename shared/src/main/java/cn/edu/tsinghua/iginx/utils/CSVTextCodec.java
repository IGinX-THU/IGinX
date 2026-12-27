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

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_NAME;

import java.nio.charset.StandardCharsets;

/**
 * Keeps texts that look like a missing value, and ordinary columns that are named like the row key,
 * apart from those in the CSV files IGinX exports and imports. session.py implements the same
 * encoding for the Python client.
 */
public final class CSVTextCodec {

  private static final String TEXT_PREFIX = "~iginx~";

  private CSVTextCodec() {}

  /** Encode a value before CSV quoting is applied to it. */
  public static String encode(Object value, boolean quoted) {
    if (value == null) {
      return "null";
    }
    if (!(value instanceof byte[]) && !(value instanceof String)) {
      return value.toString();
    }
    String text =
        value instanceof byte[]
            ? new String((byte[]) value, StandardCharsets.UTF_8)
            : (String) value;
    if (quoted && text.equals("NULL")) {
      return text; // The enclosing quotes distinguish this literal from unquoted NULL.
    }
    return needsPrefix(text) ? TEXT_PREFIX + text : text;
  }

  /** Whether the cell was encoded as text. Other cells starting with the prefix are unchanged. */
  public static boolean isEncoded(String cell) {
    return cell.startsWith(TEXT_PREFIX) && needsPrefix(cell.substring(TEXT_PREFIX.length()));
  }

  /** Restore the text of an encoded cell. */
  public static String decode(String cell) {
    return isEncoded(cell) ? cell.substring(TEXT_PREFIX.length()) : cell;
  }

  /** An import takes the first column with such a header for the row key, in any case. */
  public static boolean isKeyHeader(String header) {
    return KEY_NAME.equalsIgnoreCase(header);
  }

  /** Quote the name of an ordinary column that an import would take for the row key. */
  public static String encodeHeader(String name, boolean rowKey) {
    return !rowKey && isKeyHeader(name) ? "`" + name + "`" : name;
  }

  private static boolean needsPrefix(String text) {
    return text.isEmpty() || text.equalsIgnoreCase("null") || text.startsWith(TEXT_PREFIX);
  }
}
