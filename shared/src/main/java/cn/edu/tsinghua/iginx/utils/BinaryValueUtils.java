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
 * BINARY 值的通用处理工具。
 *
 * <p>IGinX 的 BINARY 类型既用来存字符串，也用来存任意字节（如图片）。很多数据源只有字符串类型，或者字符串和字节是两种不同的类型，所以写入时要先判断一个 BINARY
 * 值“能不能当字符串存”：能的就按字符串存，不能的才按二进制存。这个判断统一用 {@link #isText(byte[])}。
 *
 * <p>按这个规则，按二进制存的值一定不是合法文本，因此一定非空（空字节数组算作空字符串）。
 */
public final class BinaryValueUtils {

  /**
   * 只能存字符串的数据源（目前是 InfluxDB）用来标记二进制值的前缀：二进制值存成 {@code ENCODED_PREFIX +
   * Base64(bytes)}，读取时看到这个前缀就解码回字节。
   */
  public static final String ENCODED_PREFIX = "__iginx_b64__:";

  private static final byte[] ENCODED_PREFIX_BYTES =
      ENCODED_PREFIX.getBytes(StandardCharsets.UTF_8);

  private BinaryValueUtils() {}

  /**
   * 按字节逐个比较两个字节数组，每个字节当作 0 到 255 的无符号数，前面都相同时短的更小。
   *
   * <p>BINARY 值之间的大小比较统一用这个顺序。不能先转成字符串再比较，因为不同的非法 UTF-8 字节会被转成同一个替换字符，导致不相等的值被判为相等。
   *
   * @return 负数表示 a 小于 b，0 表示相等，正数表示 a 大于 b
   */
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

  /**
   * 判断一个 BINARY 值能不能当作字符串存储。
   *
   * <p>要求是合法的 UTF-8 且不含 0x00 字节：不合法的 UTF-8 转成字符串会丢失原始字节；0x00 会被很多数据库截断或拒绝。
   *
   * @return true 表示可以按字符串存，读回后字节不变；false 表示必须按二进制存
   */
  public static boolean isText(byte[] bytes) {
    for (byte b : bytes) {
      if (b == 0) {
        return false;
      }
    }
    return isValidUtf8(bytes);
  }

  /**
   * 给使用前缀编码的数据源（InfluxDB）用的 {@link #isText(byte[])}，在它的基础上多了几条限制，不满足的值都要编码后再存：
   *
   * <ul>
   *   <li>不能是空串：InfluxDB 会把空串读回成 null；
   *   <li>不能以 {@link #ENCODED_PREFIX} 开头：否则读取时会被误当成编码值去解码；
   *   <li>forbidLineBreaks 为 true 时不能含 \r 或 \n。
   * </ul>
   *
   * @return true 表示可以原样按字符串存；false 表示要用 {@link #encodeWithPrefix} 编码后再存
   */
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

  /** 判断字节数组是不是合法的 UTF-8 编码，遇到任何非法字节序列都返回 false。 */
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

  /**
   * 把一个 BINARY 值转成要写进 InfluxDB 的字符串：满足 {@link #isText(byte[], boolean)} 的原样转成字符串，其余的转成 {@link
   * #ENCODED_PREFIX} 加 base64。读取时用 {@link #decodeWithPrefix} 还原。
   */
  public static String encodeWithPrefix(byte[] bytes, boolean forbidLineBreaks) {
    if (isText(bytes, forbidLineBreaks)) {
      return new String(bytes, StandardCharsets.UTF_8);
    }
    return ENCODED_PREFIX + Base64.getEncoder().encodeToString(bytes);
  }

  /** 把从 InfluxDB 读出的字符串还原成原始字节：带 {@link #ENCODED_PREFIX} 的按 base64 解码，其余直接取 UTF-8 字节。 */
  public static byte[] decodeWithPrefix(String value) {
    if (value.startsWith(ENCODED_PREFIX)) {
      return Base64.getDecoder().decode(value.substring(ENCODED_PREFIX.length()));
    }
    return value.getBytes(StandardCharsets.UTF_8);
  }
}
