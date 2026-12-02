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
package cn.edu.tsinghua.iginx.influxdb;

import com.influxdb.client.WriteApiBlocking;
import com.influxdb.client.write.Point;
import java.util.List;

/** Bounds requests to InfluxDB without replaying a write whose outcome is uncertain. */
final class InfluxDBPointWriter {
  // InfluxDB recommends 5000 lines per request. A Session insert can contain hundreds of
  // thousands of points; submitting them together can exceed the storage write timeout.
  private static final int BATCH_SIZE = 5000;

  private InfluxDBPointWriter() {}

  static void write(WriteApiBlocking api, String bucket, String organization, List<Point> points) {
    int offset = 0;
    while (offset < points.size()) {
      int end = offset + Math.min(BATCH_SIZE, points.size() - offset);
      api.writePoints(bucket, organization, points.subList(offset, end));
      offset = end;
    }
  }
}
