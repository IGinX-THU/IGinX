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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.nio.charset.StandardCharsets;
import org.junit.Test;

public class CSVTextCodecTest {
  @Test
  public void rawLongsAreKeptAndOnlyAmbiguousTextIsEncoded() {
    for (boolean quoted : new boolean[] {false, true}) {
      assertEquals("-9223372036854775807", CSVTextCodec.encode(Long.MIN_VALUE + 1, quoted));
      assertEquals("-1", CSVTextCodec.encode(-1L, quoted));
      assertEquals("0", CSVTextCodec.encode(0L, quoted));
      assertEquals("1", CSVTextCodec.encode(1L, quoted));
      assertEquals("9223372036854775806", CSVTextCodec.encode(Long.MAX_VALUE - 1, quoted));
      assertEquals("null", CSVTextCodec.encode(null, quoted));
      assertEquals(
          quoted ? "NULL" : "~iginx~NULL",
          CSVTextCodec.encode("NULL".getBytes(StandardCharsets.UTF_8), quoted));
      assertEquals("~iginx~null", CSVTextCodec.encode("null", quoted));
      assertEquals("~iginx~NuLl", CSVTextCodec.encode("NuLl", quoted));
      assertEquals("~iginx~", CSVTextCodec.encode(new byte[0], quoted));
      assertEquals("~iginx~~iginx~NULL", CSVTextCodec.encode("~iginx~NULL", quoted));
      assertEquals("normal", CSVTextCodec.encode("normal", quoted));
    }
  }

  @Test
  public void onlyOrdinaryColumnsNamedLikeTheRowKeyAreQuoted() {
    for (String name : new String[] {"key", "KEY", "kEy"}) {
      assertTrue(CSVTextCodec.isKeyHeader(name));
      assertEquals(name, CSVTextCodec.encodeHeader(name, true));
      assertEquals("`" + name + "`", CSVTextCodec.encodeHeader(name, false));
      assertFalse(CSVTextCodec.isKeyHeader(CSVTextCodec.encodeHeader(name, false)));
    }
    for (String name : new String[] {"a.key", "keys", "v", ""}) {
      assertFalse(CSVTextCodec.isKeyHeader(name));
      assertEquals(name, CSVTextCodec.encodeHeader(name, false));
    }
  }

  @Test
  public void encodedTextIsRestoredAndOtherCellsAreKept() {
    for (String text : new String[] {"", "NULL", "null", "NuLl", "~iginx~", "~iginx~NULL"}) {
      String cell = CSVTextCodec.encode(text, false);
      assertTrue(cell, CSVTextCodec.isEncoded(cell));
      assertEquals(text, CSVTextCodec.decode(cell));
    }
    for (String cell : new String[] {"", "NULL", "null", "normal", "~iginx~old"}) {
      assertFalse(cell, CSVTextCodec.isEncoded(cell));
      assertEquals(cell, CSVTextCodec.decode(cell));
    }
  }
}
