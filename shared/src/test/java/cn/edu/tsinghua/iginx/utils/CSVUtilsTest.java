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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

public class CSVUtilsTest {

  @Test
  public void onlyOrdinaryColumnsNamedLikeTheRowKeyAreQuoted() {
    for (String name : new String[] {"key", "KEY", "kEy"}) {
      assertTrue(CSVUtils.isKeyHeader(name));
      assertEquals(name, CSVUtils.encodeHeader(name, true));
      assertEquals("`" + name + "`", CSVUtils.encodeHeader(name, false));
      assertFalse(CSVUtils.isKeyHeader(CSVUtils.encodeHeader(name, false)));
    }
    for (String name : new String[] {"a.key", "keys", "v", ""}) {
      assertFalse(CSVUtils.isKeyHeader(name));
      assertEquals(name, CSVUtils.encodeHeader(name, false));
    }
  }
}
