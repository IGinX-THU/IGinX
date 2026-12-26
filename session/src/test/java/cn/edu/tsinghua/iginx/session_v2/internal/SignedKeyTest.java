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
package cn.edu.tsinghua.iginx.session_v2.internal;

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.session.Session;
import cn.edu.tsinghua.iginx.session_v2.internal.QueryClientImpl.QueryRange;
import cn.edu.tsinghua.iginx.session_v2.query.AggregateQuery;
import cn.edu.tsinghua.iginx.session_v2.query.DownsampleQuery;
import cn.edu.tsinghua.iginx.session_v2.query.LastQuery;
import cn.edu.tsinghua.iginx.session_v2.query.SimpleQuery;
import cn.edu.tsinghua.iginx.session_v2.write.Point;
import cn.edu.tsinghua.iginx.session_v2.write.Record;
import cn.edu.tsinghua.iginx.session_v2.write.Table;
import cn.edu.tsinghua.iginx.thrift.AggregateType;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.thrift.DeleteDataInColumnsReq;
import cn.edu.tsinghua.iginx.thrift.IService;
import cn.edu.tsinghua.iginx.thrift.InsertColumnRecordsReq;
import cn.edu.tsinghua.iginx.thrift.InsertNonAlignedColumnRecordsReq;
import cn.edu.tsinghua.iginx.thrift.Status;
import cn.edu.tsinghua.iginx.thrift.TimePrecision;
import cn.edu.tsinghua.iginx.utils.ByteUtils;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.Test;

public class SignedKeyTest {
  private static final long MIN = Long.MIN_VALUE + 1;
  private static final long END = Long.MAX_VALUE;

  private static Session recordingSession(List<Object> requests)
      throws ReflectiveOperationException {
    Session session = new Session("localhost", 0);
    Field client = Session.class.getDeclaredField("client");
    client.setAccessible(true);
    client.set(
        session,
        Proxy.newProxyInstance(
            IService.Iface.class.getClassLoader(),
            new Class<?>[] {IService.Iface.class},
            (proxy, method, args) -> {
              requests.add(args[0]);
              return new Status(200);
            }));
    return session;
  }

  @Test
  public void retryKeepsSignedKeysPairedWithOriginalColumns() throws Exception {
    List<Object> requests = new ArrayList<>();
    Session session = recordingSession(requests);
    List<String> paths = Arrays.asList("t.key", "t.KEY");
    List<DataType> types = Arrays.asList(DataType.INTEGER, DataType.LONG);
    long[] keys = {1, -1, 0};
    Object[][] columns = {{11, 9, 10}, {21L, 19L, null}};
    for (int attempt = 0; attempt < 2; attempt++) {
      session.insertColumnRecords(paths, keys, columns, types);
    }
    for (int attempt = 0; attempt < 2; attempt++) {
      session.insertNonAlignedColumnRecords(paths, keys, columns, types);
    }
    assertArrayEquals(new long[] {1, -1, 0}, keys);
    assertArrayEquals(new Object[] {11, 9, 10}, columns[0]);
    assertArrayEquals(new Object[] {21L, 19L, null}, columns[1]);
    assertEquals(requests.get(0), requests.get(1));
    assertEquals(requests.get(2), requests.get(3));
    InsertColumnRecordsReq aligned = (InsertColumnRecordsReq) requests.get(0);
    InsertNonAlignedColumnRecordsReq sparse = (InsertNonAlignedColumnRecordsReq) requests.get(2);
    assertArrayEquals(
        new long[] {-1, 0, 1}, ByteUtils.getLongArrayFromByteArray(aligned.getKeys()));
    assertEquals(Arrays.asList("t.KEY", "t.key"), aligned.getPaths());
    assertEquals(Arrays.asList(DataType.LONG, DataType.INTEGER), aligned.getDataTypeList());
    assertEquals(5, aligned.getBitmapList().get(0).get(0));
    assertEquals(19L, aligned.getValuesList().get(0).getLong(0));
    assertEquals(21L, aligned.getValuesList().get(0).getLong(8));
    assertArrayEquals(aligned.getKeys(), sparse.getKeys());
    assertEquals(aligned.getPaths(), sparse.getPaths());
    assertEquals(aligned.getDataTypeList(), sparse.getDataTypeList());
    assertEquals(aligned.getBitmapList(), sparse.getBitmapList());
    assertEquals(aligned.getValuesList(), sparse.getValuesList());
  }

  @Test
  public void defaultDeleteUsesRawKeysButExplicitPrecisionIsPreserved() throws Exception {
    List<Object> requests = new ArrayList<>();
    Session session = recordingSession(requests);
    session.deleteDataInColumn("t.key", -1, 1);
    session.deleteDataInColumn("t.key", -1, 1, TimePrecision.MS);
    session.deleteDataInColumn("t.key", -1, 1, null);
    TimePrecision[] expected = {TimePrecision.NS, TimePrecision.MS, null};
    assertEquals(expected.length, requests.size());
    for (int i = 0; i < expected.length; i++) {
      DeleteDataInColumnsReq req = (DeleteDataInColumnsReq) requests.get(i);
      assertEquals(expected[i], req.getTimePrecision());
      assertEquals(-1L, req.getStartKey());
      assertEquals(1L, req.getEndKey());
    }
  }

  @Test
  public void negativeAndZeroKeysAreNeverGeneratedOrDropped() {
    for (long key : new long[] {MIN, -2, -1, 0, END - 1}) {
      assertEquals(key, Point.builder().measurement("a.v").intValue(1).key(key).build().getKey());
      assertEquals(key, Record.builder().addIntField("v", 1).key(key).build().getKey());
    }
    Table.Builder rows = Table.builder().addField("v", DataType.INTEGER);
    rows.key(0).intValue("v", 10).next().key(-1).intValue("v", 20);
    assertEquals(Arrays.asList(0L, -1L), rows.build().getKeys());
    assertThrows(IllegalStateException.class, () -> rows.intValue("v", 30).next());
    assertTrue(Point.builder().measurement("a.v").intValue(1).build().getKey() > 0);
    assertTrue(Record.builder().addIntField("v", 1).build().getKey() > 0);
  }

  @Test
  public void reservedKeysAreRejectedButOrdinaryLongsAreUnrestricted() {
    for (long key : new long[] {Long.MIN_VALUE, Long.MAX_VALUE}) {
      assertThrows(
          IllegalArgumentException.class,
          () -> Point.builder().measurement("a.v").intValue(1).key(key).build());
      assertThrows(
          IllegalArgumentException.class,
          () -> Record.builder().addIntField("v", 1).key(key).build());
      assertThrows(
          IllegalArgumentException.class,
          () -> Table.builder().addField("v", DataType.LONG).key(key).longValue("v", 1).build());
      assertEquals(
          key, Point.builder().measurement("a.v").longValue(key).key(-1).build().getValue());
    }
  }

  @Test
  public void omittedLowerBoundDiffersFromZero() {
    SimpleQuery.Builder simple = SimpleQuery.builder().addMeasurement("a.v");
    AggregateQuery.Builder count =
        AggregateQuery.builder().addMeasurement("a.v").aggregate(AggregateType.COUNT);
    LastQuery.Builder last = LastQuery.builder().addMeasurement("a.v");
    assertEquals(MIN, simple.build().getStartKey());
    assertEquals(MIN, count.build().getStartKey());
    assertEquals(MIN, last.build().getStartKey());
    assertEquals(0L, simple.startKey(0).build().getStartKey());
    assertEquals(0L, count.startKey(0).build().getStartKey());
    assertEquals(0L, last.startKey(0).build().getStartKey());
    assertEquals(-1L, simple.startKey(-2).endKey(-1).build().getEndKey());
    assertEquals(-1L, count.startKey(-2).endKey(-1).build().getEndKey());
    assertEquals(-1L, last.startKey(-1).build().getStartKey());
    DownsampleQuery window =
        DownsampleQuery.builder()
            .addMeasurement("a.v")
            .aggregate(AggregateType.COUNT)
            .endKey(0)
            .startKey(-1)
            .precision(1)
            .build();
    assertEquals(-1L, window.getStartKey());
    assertEquals(0L, window.getEndKey());
  }

  @Test
  public void normalizeOnlyWhenRequiredAndDoNotWrapExtremeEndpoints() {
    assertNull(new QueryRange(-1, 1, null, 0).unit);
    assertNull(new QueryRange(MIN, 1, null, 0).unit);
    assertEquals(TimePrecision.MS, new QueryRange(-1, 1, "ms", 0).unit);
    QueryRange range = new QueryRange(-1, END, "MS", 2);
    assertEquals(TimePrecision.NS, range.unit);
    assertEquals(-1_000_000L, range.start);
    assertEquals(END, range.end);
    assertEquals(2_000_000L, range.width);
    assertEquals(MIN, new QueryRange(MIN, MIN + 1, "s", 0).end);
    assertEquals(END, new QueryRange(END - 1, END, "us", 0).start);
    assertThrows(ArithmeticException.class, () -> new QueryRange(MIN, END, "ms", END));
  }
}
