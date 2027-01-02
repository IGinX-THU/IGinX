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

import static cn.edu.tsinghua.iginx.influxdb.tools.TimeUtils.instantToNs;
import static cn.edu.tsinghua.iginx.influxdb.tools.TimeUtils.nanoTimeToStr;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import org.junit.jupiter.api.Test;

public class SignedTimestampTest {
  @Test
  public void nanosecondConversionPreservesSignedKeys() {
    assertEquals("1969-12-31T23:59:59.999999999Z", nanoTimeToStr(-1));
    for (long key : new long[] {Long.MIN_VALUE + 2, -1_000_000_001, -1, 0, 1, Long.MAX_VALUE - 1}) {
      assertEquals(key, instantToNs(Instant.parse(nanoTimeToStr(key))));
    }
    assertThrows(ArithmeticException.class, () -> instantToNs(Instant.MAX));
    assertThrows(ArithmeticException.class, () -> instantToNs(Instant.MIN));
  }

  @Test
  public void lowestKeyIsReservedByInfluxDB() throws PhysicalException {
    long lowest = Long.MIN_VALUE + 1;
    InfluxDBStorage.checkKeys(lowest + 1, Long.MAX_VALUE - 1);
    PhysicalException failure =
        assertThrows(PhysicalException.class, () -> InfluxDBStorage.checkKeys(lowest, 0));
    assertEquals("InfluxDB cannot store nanosecond key " + lowest, failure.getMessage());

    // A broad range may start at the lowest key, but that key alone cannot be addressed.
    InfluxDBStorage.checkKeyRanges(Collections.emptyList());
    InfluxDBStorage.checkKeyRanges(Collections.singletonList(new KeyRange(lowest, -1)));
    assertThrows(
        PhysicalException.class,
        () ->
            InfluxDBStorage.checkKeyRanges(
                Arrays.asList(new KeyRange(-3, -2), new KeyRange(lowest, lowest + 1))));
  }
}
