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
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import cn.edu.tsinghua.iginx.session.SessionExecuteSqlResult;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.thrift.ExecuteSqlResp;
import cn.edu.tsinghua.iginx.thrift.QueryDataSet;
import cn.edu.tsinghua.iginx.thrift.SqlType;
import cn.edu.tsinghua.iginx.utils.FormatUtils;
import cn.edu.tsinghua.iginx.utils.TimeUtils;
import java.nio.ByteBuffer;
import java.text.SimpleDateFormat;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.TimeZone;
import org.junit.Test;

public class ResultFormatTest {

  @Test
  public void ordinaryQueryHidesOnlyNullRowsWithoutChangingRawValues() {
    SessionExecuteSqlResult result =
        new SessionExecuteSqlResult(
            SqlType.Query,
            null,
            Arrays.asList("b.key", "b.y"),
            Arrays.asList(
                Arrays.asList(1L, "ok"), Arrays.asList(null, null), Arrays.asList(null, "NULL")),
            Arrays.asList(DataType.LONG, DataType.BINARY));

    List<List<String>> rows = result.getResultInList(false, "", "");
    assertEquals(3, result.getValues().size());
    assertEquals(3, rows.size());
    assertEquals(Arrays.asList("null", "NULL"), rows.get(2));
    assertTrue(result.getResultInString(false, "").contains("Total line number = 2"));
  }

  @Test
  public void nullRowRenderingDependsOnJoinFlagNotKeyPresence() {
    for (boolean hasKey : Arrays.asList(true, false)) {
      for (boolean join : Arrays.asList(true, false)) {
        ExecuteSqlResp resp = new ExecuteSqlResp();
        resp.setType(SqlType.Query);
        resp.setPaths(Collections.singletonList("b.y"));
        resp.setDataTypeList(Collections.singletonList(DataType.LONG));
        if (hasKey) {
          resp.setKeys(ByteBuffer.allocate(Long.BYTES).putLong(0, 800L));
        }
        if (join) {
          resp.setRetainAllNullRows(true);
        }
        resp.setQueryDataSet(
            new QueryDataSet(
                ByteBuffer.allocate(0),
                Collections.singletonList(ByteBuffer.allocate(0)),
                Collections.singletonList(ByteBuffer.allocate(1))));
        SessionExecuteSqlResult result = new SessionExecuteSqlResult(resp);
        assertEquals(1, result.getValues().size());
        List<List<String>> rows = result.getResultInList(false, "", "");
        assertEquals(join ? 2 : 1, rows.size());
        if (join) {
          assertEquals(
              hasKey ? Arrays.asList("800", "null") : Collections.singletonList("null"),
              rows.get(1));
          assertTrue(result.getResultInString(false, "").contains("Total line number = 1"));
        }
      }
    }
  }

  @Test
  public void onlyExactLowercaseOrdinaryKeyIsQuoted() {
    List<String> paths = Arrays.asList("a.key", "key", "Key", "KEY", "key{tag=value}");
    SessionExecuteSqlResult result =
        new SessionExecuteSqlResult(
            SqlType.Query,
            new long[0],
            paths,
            Collections.emptyList(),
            Collections.nCopies(paths.size(), DataType.LONG));
    List<String> labels = Arrays.asList("a.key", "`key`", "Key", "KEY", "key{tag=value}");
    List<String> header = result.getResultInList(false, "", "").get(0);
    assertEquals("key", header.get(0));
    assertEquals(labels, header.subList(1, header.size()));
    assertEquals("key", result.getPaths().get(1));

    result.setKeys(null);
    assertEquals(labels, result.getResultInList(false, "", "").get(0));
  }

  @Test
  public void SessionExecuteSqlResultFormatTest() {
    SqlType sqlType = SqlType.Query;
    long[] keys =
        new long[] {
          1679389046000L, 1679389047000L, 1679389048000L, 1679389049000L, 1679389050000L,
        };
    List<String> paths = Arrays.asList("cpu.usage", "cpu.info");
    List<List<Object>> data =
        Arrays.asList(
            Arrays.asList(0.32, "LOW"),
            Arrays.asList(0.12, "LOW"),
            Arrays.asList(0.67, "HIGH"),
            Arrays.asList(0.83, "HIGH"),
            Arrays.asList(0.55, "HIGH"));
    List<DataType> types = Arrays.asList(DataType.DOUBLE, DataType.BINARY);
    SessionExecuteSqlResult result = new SessionExecuteSqlResult(sqlType, keys, paths, data, types);

    List<String> timePrecisionList = Arrays.asList("ns", "us", "ms", "s");
    for (String timePrecision : timePrecisionList) {
      List<List<String>> cacheResult =
          result.getResultInList(true, FormatUtils.DEFAULT_TIME_FORMAT, timePrecision);

      SimpleDateFormat simpleDateFormat = new SimpleDateFormat(FormatUtils.DEFAULT_TIME_FORMAT);
      simpleDateFormat.setTimeZone(TimeZone.getDefault()); // 设置为系统当前时区

      for (int i = 0; i < keys.length; i++) {
        long timestamp =
            TimeUtils.getTimeInNs(keys[i], TimeUtils.strToTimePrecision(timePrecision));
        assertEquals(simpleDateFormat.format(timestamp), cacheResult.get(i + 1).get(0));
      }
    }
  }
}
