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

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * IGinX 的 BINARY 同时承载字符串与任意字节。数据源按 {@link #isText(byte[])} 把一个值路由到文本侧或二进制侧，二进制侧的值一定满足 isText 为
 * false，因此一定非空。
 */
public final class BinaryValueUtils {

  /** 前缀编码（策略 D）使用的前缀，编码值为 {@code ENCODED_PREFIX + Base64(bytes)}。 */
  public static final String ENCODED_PREFIX = "__iginx_b64__:";

  private static final byte[] ENCODED_PREFIX_BYTES =
      ENCODED_PREFIX.getBytes(StandardCharsets.UTF_8);

  private BinaryValueUtils() {}

  /** 无符号字节字典序。 */
  public static int compare(byte[] a, byte[] b) {
    int len = Math.min(a.length, b.length);
    for (int i = 0; i < len; i++) {
      int cmp = (a[i] & 0xFF) - (b[i] & 0xFF);
      if (cmp != 0) {
        return cmp;
      }
    }
    return a.length - b.length;
  }

  /** 严格合法的 UTF-8 且不含 0x00。 */
  public static boolean isText(byte[] bytes) {
    for (byte b : bytes) {
      if (b == 0) {
        return false;
      }
    }
    return isValidUtf8(bytes);
  }

  /** 前缀编码的数据源使用：额外要求非空、不以前缀开头，可选要求不含 \r 或 \n。空串在 InfluxDB 中读回为 null，因此也要编码。 */
  public static boolean isText(byte[] bytes, boolean forbidLineBreaks) {
    if (bytes.length == 0 || !isText(bytes) || startsWithPrefix(bytes)) {
      return false;
    }
    if (forbidLineBreaks) {
      for (byte b : bytes) {
        if (b == '\r' || b == '\n') {
          return false;
        }
      }
    }
    return true;
  }

  public static boolean isValidUtf8(byte[] bytes) {
    try {
      StandardCharsets.UTF_8
          .newDecoder()
          .onMalformedInput(CodingErrorAction.REPORT)
          .onUnmappableCharacter(CodingErrorAction.REPORT)
          .decode(ByteBuffer.wrap(bytes));
      return true;
    } catch (CharacterCodingException e) {
      return false;
    }
  }

  private static boolean startsWithPrefix(byte[] bytes) {
    if (bytes.length < ENCODED_PREFIX_BYTES.length) {
      return false;
    }
    for (int i = 0; i < ENCODED_PREFIX_BYTES.length; i++) {
      if (bytes[i] != ENCODED_PREFIX_BYTES[i]) {
        return false;
      }
    }
    return true;
  }

  /** 按策略 D 写入：文本原样返回，其余返回前缀加 base64。 */
  public static String encodeWithPrefix(byte[] bytes, boolean forbidLineBreaks) {
    if (isText(bytes, forbidLineBreaks)) {
      return new String(bytes, StandardCharsets.UTF_8);
    }
    return ENCODED_PREFIX + Base64.getEncoder().encodeToString(bytes);
  }

  /** {@link #encodeWithPrefix} 的逆过程。 */
  public static byte[] decodeWithPrefix(String value) {
    if (value.startsWith(ENCODED_PREFIX)) {
      return Base64.getDecoder().decode(value.substring(ENCODED_PREFIX.length()));
    }
    return value.getBytes(StandardCharsets.UTF_8);
  }

  public static boolean isEncoded(String value) {
    return value.startsWith(ENCODED_PREFIX);
  }
}
