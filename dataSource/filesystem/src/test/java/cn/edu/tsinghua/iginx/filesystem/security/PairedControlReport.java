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
package cn.edu.tsinghua.iginx.filesystem.security;

import static cn.edu.tsinghua.iginx.filesystem.security.SecurityTestEnvironment.*;
import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

final class PairedControlReport implements AutoCloseable {
  final boolean baseline = System.getProperty("iginx.acceptance.baselineRoot") != null;
  final String phase = baseline ? "before" : "after";
  final java.io.BufferedWriter out;

  PairedControlReport(String group) throws Exception {
    Path path = projectRoot().resolve("target/security-baseline/" + group + "-" + phase + ".jsonl");
    Files.createDirectories(path.getParent());
    out = Files.newBufferedWriter(path, StandardCharsets.UTF_8);
  }

  void check(String id, Object value, Object expectedAfter, boolean unchanged) throws Exception {
    Map<String, Object> row = new TreeMap<>();
    row.put("id", id);
    row.put("phase", phase);
    row.put("value", String.valueOf(value));
    row.put("unchanged", unchanged);
    out.write(
        new String(cn.edu.tsinghua.iginx.utils.JsonUtils.toJson(row), StandardCharsets.UTF_8));
    out.newLine();
    out.flush();
    if (!baseline) {
      assertEquals(String.valueOf(expectedAfter), String.valueOf(value), id);
      assertTrue(unchanged, id + " changed protected state");
    }
  }

  public void close() throws Exception {
    out.close();
  }
}
