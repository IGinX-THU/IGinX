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
package cn.edu.tsinghua.iginx.engine.physical.storage.utils;

import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/** Shared by preflight and the adapter so that no shard starts a partially valid DELETE. */
public final class InfluxDBDelete {
  private InfluxDBDelete() {}

  /** An unrestricted measurement set is represented by null, including compaction cleanup. */
  public static List<String> measurements(List<String> patterns, TagFilter tagFilter) {
    if (tagFilter != null) {
      throw new IllegalArgumentException(
          "InfluxDB does not support deleting data with a tag filter");
    }
    // A union containing a full wildcard covers every field, even with narrower siblings.
    if (patterns == null
        || patterns.isEmpty()
        || patterns.contains("*")
        || patterns.contains("*.*")) {
      return null;
    }
    Set<String> measurements = new LinkedHashSet<>();
    for (String pattern : patterns) {
      int index = pattern.indexOf('.');
      String measurement = index > 0 ? pattern.substring(0, index) : "";
      if (measurement.isEmpty()
          || measurement.contains("*")
          || !pattern.substring(index).equals(".*")) {
        throw new IllegalArgumentException(
            String.format(
                "InfluxDB only supports deleting all data (\"*\") or whole measurements"
                    + " (\"<measurement>.*\"), but got \"%s\"",
                pattern));
      }
      measurements.add(measurement);
    }
    return new ArrayList<>(measurements);
  }
}
