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
package cn.edu.tsinghua.iginx.integration.func.udf;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;

public class TransformScheduleTest {
  @Test
  public void clientTimeZoneDoesNotChangeServerSchedule() {
    Instant now = Instant.parse("2026-11-30T07:33:41Z");
    for (String zone :
        new String[] {"UTC", "America/Los_Angeles", "Asia/Shanghai", "Pacific/Auckland"}) {
      assertEquals(
          "every 5 second starts '2026-11-30 15:33:46' ends '2026-11-30 15:33:57'",
          TransformSchedule.threeExecutions(Clock.fixed(now, ZoneId.of(zone))),
          zone);
    }
  }

  @Test
  public void serverDateRolloverPreservesThreeFireTimes() {
    assertEquals(
        "every 5 second starts '2027-01-01 00:00:03' ends '2027-01-01 00:00:14'",
        TransformSchedule.threeExecutions(
            Clock.fixed(Instant.parse("2026-12-31T15:59:58Z"), ZoneOffset.UTC)));
  }

  @Test
  public void clientDaylightSavingTransitionDoesNotShiftSchedule() {
    assertEquals(
        "every 5 second starts '2026-11-01 17:00:03' ends '2026-11-01 17:00:14'",
        TransformSchedule.threeExecutions(
            Clock.fixed(
                Instant.parse("2026-11-01T08:59:58.999Z"), ZoneId.of("America/Los_Angeles"))));
  }
}
