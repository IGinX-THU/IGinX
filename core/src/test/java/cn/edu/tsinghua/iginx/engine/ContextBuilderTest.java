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
package cn.edu.tsinghua.iginx.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import cn.edu.tsinghua.iginx.engine.shared.exception.UncheckedExecutionException;
import cn.edu.tsinghua.iginx.sql.statement.InsertStatement;
import cn.edu.tsinghua.iginx.thrift.AggregateType;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.thrift.DownsampleQueryReq;
import cn.edu.tsinghua.iginx.thrift.InsertNonAlignedRowRecordsReq;
import cn.edu.tsinghua.iginx.thrift.TimePrecision;
import cn.edu.tsinghua.iginx.utils.ByteUtils;
import cn.edu.tsinghua.iginx.utils.SnowFlakeUtils;
import java.nio.ByteBuffer;
import java.util.Collections;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class ContextBuilderTest {
  @BeforeAll
  public static void initializeIds() {
    SnowFlakeUtils.init(0);
  }

  private static InsertStatement insert(long key, TimePrecision precision) {
    InsertNonAlignedRowRecordsReq request =
        new InsertNonAlignedRowRecordsReq(
                0,
                Collections.singletonList("a.v"),
                ByteUtils.getByteBufferFromLongArray(new Long[] {key}),
                Collections.singletonList((ByteBuffer) ByteBuffer.allocate(8).putLong(5).flip()),
                Collections.singletonList(ByteBuffer.wrap(new byte[] {1})),
                Collections.singletonList(DataType.LONG))
            .setTimePrecision(precision);
    return (InsertStatement) ContextBuilder.getInstance().build(request).getStatement();
  }

  private static void rejected(String message, long key, TimePrecision precision) {
    UncheckedExecutionException failure =
        assertThrows(UncheckedExecutionException.class, () -> insert(key, precision));
    assertEquals(message, failure.getMessage());
  }

  @Test
  public void anInsertRequestNamesTheRowKeyItCannotStore() {
    for (long key : new long[] {Long.MIN_VALUE + 1, -1, 0, Long.MAX_VALUE - 1}) {
      assertEquals(Collections.singletonList(key), insert(key, TimePrecision.NS).getKeys());
    }
    assertEquals(Collections.singletonList(-2_000_000L), insert(-2, TimePrecision.MS).getKeys());
    rejected("Reserved row key: 9223372036854775807", Long.MAX_VALUE, TimePrecision.NS);
    rejected("Reserved row key: -9223372036854775808", Long.MIN_VALUE, TimePrecision.NS);
    rejected(
        "Row key 9223372036855 is out of range in nanoseconds.", 9223372036855L, TimePrecision.MS);
  }

  @Test
  public void aDownsampleRequestNamesTheWidthItCannotUse() {
    DownsampleQueryReq request =
        new DownsampleQueryReq(0, Collections.singletonList("a.v"), 0, 10, AggregateType.SUM, 0)
            .setTimePrecision(TimePrecision.S);
    assertEquals(
        "Downsample precision must be positive.",
        assertThrows(
                UncheckedExecutionException.class,
                () -> ContextBuilder.getInstance().build(request))
            .getMessage());
    request.setPrecision(Long.MAX_VALUE);
    assertEquals(
        "Downsample precision 9223372036854775807 is out of range in nanoseconds.",
        assertThrows(
                UncheckedExecutionException.class,
                () -> ContextBuilder.getInstance().build(request))
            .getMessage());
  }
}
