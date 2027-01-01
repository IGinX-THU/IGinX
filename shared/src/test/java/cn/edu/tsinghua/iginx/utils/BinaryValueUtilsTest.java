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

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

public class BinaryValueUtilsTest {

  private static byte[] utf8(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  @Test
  public void compareIsUnsignedLexicographic() {
    assertTrue(BinaryValueUtils.compare(new byte[] {(byte) 0x80}, new byte[] {(byte) 0x81}) < 0);
    assertTrue(BinaryValueUtils.compare(new byte[] {(byte) 0xFF}, new byte[] {0x01}) > 0);
    assertTrue(BinaryValueUtils.compare(new byte[] {1}, new byte[] {1, 0}) < 0);
    assertEquals(0, BinaryValueUtils.compare(new byte[] {1, 2}, new byte[] {1, 2}));
    assertTrue(BinaryValueUtils.compare(utf8("a"), utf8("b")) < 0);
    assertTrue(BinaryValueUtils.compare(utf8("\uFFFF"), utf8("\uD83D\uDE00")) < 0);
  }

  @Test
  public void isText() {
    assertTrue(BinaryValueUtils.isText(new byte[0]));
    assertTrue(BinaryValueUtils.isText(utf8("hello 中文\r\n")));
    assertFalse(BinaryValueUtils.isText(new byte[] {'a', 0, 'b'}));
    assertFalse(BinaryValueUtils.isText(new byte[] {(byte) 0x89, 'P', 'N', 'G'}));
    assertFalse(BinaryValueUtils.isText(new byte[] {(byte) 0xE4, (byte) 0xB8}));
  }

  @Test
  public void isTextForPrefixEncoding() {
    assertTrue(BinaryValueUtils.isText(utf8("abc"), true));
    assertTrue(BinaryValueUtils.isText(utf8("a\nb"), false));
    assertFalse(BinaryValueUtils.isText(utf8("a\nb"), true));
    assertFalse(BinaryValueUtils.isText(utf8("a\rb"), true));
    assertFalse(BinaryValueUtils.isText(utf8(BinaryValueUtils.ENCODED_PREFIX + "x"), false));
    assertTrue(BinaryValueUtils.isText(utf8("__iginx_b64_"), false));
    assertTrue(BinaryValueUtils.isText(new byte[0]));
    assertFalse(BinaryValueUtils.isText(new byte[0], false));
  }

  @Test
  public void prefixEncodingRoundTrip() {
    byte[][] samples = {
      new byte[0],
      utf8("plain"),
      utf8("a\r\nb\nc\rd"),
      utf8(BinaryValueUtils.ENCODED_PREFIX + "AAAA"),
      new byte[] {0, 1, 2},
      new byte[] {(byte) 0x89, 'P', 'N', 'G', '\r', '\n', 0x1A, '\n'}
    };
    for (boolean forbidLineBreaks : new boolean[] {true, false}) {
      for (byte[] sample : samples) {
        String encoded = BinaryValueUtils.encodeWithPrefix(sample, forbidLineBreaks);
        assertArrayEquals(sample, BinaryValueUtils.decodeWithPrefix(encoded));
      }
    }
    assertEquals("plain", BinaryValueUtils.encodeWithPrefix(utf8("plain"), true));
    assertTrue(
        BinaryValueUtils.encodeWithPrefix(utf8("a\nb"), true)
            .startsWith(BinaryValueUtils.ENCODED_PREFIX));
    assertEquals("a\nb", BinaryValueUtils.encodeWithPrefix(utf8("a\nb"), false));
  }
}
