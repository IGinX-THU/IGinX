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
package cn.edu.tsinghua.iginx.client;

import static org.junit.Assert.assertEquals;

import java.nio.charset.StandardCharsets;
import org.junit.Test;

public class IginxClientCsvTest {
  @Test
  public void csvUsesRawLongsAndEscapesOnlyAmbiguousText() {
    for (boolean quoted : new boolean[] {false, true}) {
      assertEquals("-9223372036854775807", IginxClient.csvValue(Long.MIN_VALUE + 1, quoted));
      assertEquals("-1", IginxClient.csvValue(-1L, quoted));
      assertEquals("0", IginxClient.csvValue(0L, quoted));
      assertEquals("1", IginxClient.csvValue(1L, quoted));
      assertEquals("9223372036854775806", IginxClient.csvValue(Long.MAX_VALUE - 1, quoted));
      assertEquals("null", IginxClient.csvValue(null, quoted));
      assertEquals(
          quoted ? "NULL" : "~iginx~NULL",
          IginxClient.csvValue("NULL".getBytes(StandardCharsets.UTF_8), quoted));
      assertEquals("~iginx~null", IginxClient.csvValue("null", quoted));
      assertEquals("~iginx~NuLl", IginxClient.csvValue("NuLl", quoted));
      assertEquals("~iginx~", IginxClient.csvValue(new byte[0], quoted));
      assertEquals("~iginx~~iginx~NULL", IginxClient.csvValue("~iginx~NULL", quoted));
      assertEquals("normal", IginxClient.csvValue("normal", quoted));
    }
  }
}
