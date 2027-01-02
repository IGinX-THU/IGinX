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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.influxdb.client.WriteApiBlocking;
import com.influxdb.client.domain.WritePrecision;
import com.influxdb.client.write.Point;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

public class InfluxDBPointWriterTest {

  @Test
  public void largeWriteKeepsEveryPointInOrderWithItsOriginalFields() {
    List<Point> points = new ArrayList<>();
    for (int i = 0; i < 10003; i++) {
      points.add(
          Point.measurement("measure ment")
              .addTag("tag", "a,b")
              .addField("integer", i)
              .addField("long", 9000000000L + i)
              .addField("float", (float) i + 0.25f)
              .addField("double", i + 0.125)
              .addField("binary", "中文, \"value\" " + i)
              .addField("boolean", i % 2 == 0)
              .time(i, WritePrecision.NS));
    }
    List<Point> received = new ArrayList<>();
    List<Integer> sizes = new ArrayList<>();
    InfluxDBPointWriter.write(
        api(
            batch -> {
              assertTrue(
                  batch.size() <= 5000,
                  "An oversized request can exceed the storage write deadline");
              sizes.add(batch.size());
              received.addAll(batch);
            }),
        "bucket-id",
        "org-id",
        points);
    assertEquals(Arrays.asList(5000, 5000, 3), sizes);
    assertEquals(points, received);
    for (int i = 0; i < points.size(); i++) {
      assertEquals(points.get(i).toLineProtocol(), received.get(i).toLineProtocol());
    }
  }

  @Test
  public void emptyAndExactMultipleDoNotSendAnEmptyRequest() {
    List<Integer> sizes = new ArrayList<>();
    WriteApiBlocking api = api(batch -> sizes.add(batch.size()));
    InfluxDBPointWriter.write(api, "bucket-id", "org-id", Collections.emptyList());
    assertTrue(sizes.isEmpty());
    InfluxDBPointWriter.write(api, "bucket-id", "org-id", points(10000));
    assertEquals(Arrays.asList(5000, 5000), sizes);
  }

  @Test
  public void uncertainWriteFailureIsPropagatedWithoutRetryOrLaterBatches() {
    AtomicInteger calls = new AtomicInteger();
    RuntimeException timeout = new RuntimeException("server write timeout; outcome unknown");
    WriteApiBlocking api =
        api(
            batch -> {
              if (calls.incrementAndGet() == 2) {
                throw timeout;
              }
            });
    assertSame(
        timeout,
        assertThrows(
            RuntimeException.class,
            () -> InfluxDBPointWriter.write(api, "bucket-id", "org-id", points(15000))));
    assertEquals(2, calls.get());
  }

  @Test
  public void independentCallsDoNotBufferOrReplayPreviousData() {
    List<Point> received = new ArrayList<>();
    WriteApiBlocking api = api(received::addAll);
    List<Point> first = points(5001);
    List<Point> second =
        Collections.singletonList(
            Point.measurement("next").addField("value", 2).time(2, WritePrecision.NS));
    InfluxDBPointWriter.write(api, "bucket-id", "org-id", first);
    assertEquals(first, received);
    received.clear();
    InfluxDBPointWriter.write(api, "bucket-id", "org-id", second);
    assertEquals(second, received);
  }

  private static List<Point> points(int count) {
    return Collections.nCopies(
        count, Point.measurement("m").addField("value", 1).time(1, WritePrecision.NS));
  }

  @SuppressWarnings("unchecked")
  private static WriteApiBlocking api(Consumer<List<Point>> writer) {
    return (WriteApiBlocking)
        Proxy.newProxyInstance(
            WriteApiBlocking.class.getClassLoader(),
            new Class<?>[] {WriteApiBlocking.class},
            (proxy, method, args) -> {
              assertEquals("writePoints", method.getName());
              assertEquals(3, args.length);
              assertEquals("bucket-id", args[0]);
              assertEquals("org-id", args[1]);
              writer.accept((List<Point>) args[2]);
              return null;
            });
  }
}
