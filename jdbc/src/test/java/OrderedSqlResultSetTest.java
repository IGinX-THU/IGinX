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
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.*;
import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.jdbc.IginXResultSet;
import cn.edu.tsinghua.iginx.session.SessionExecuteSqlResult;
import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.utils.RpcUtils;
import java.nio.ByteBuffer;
import java.sql.ResultSet;
import java.sql.Types;
import java.util.Arrays;
import java.util.Collections;
import org.junit.Test;

public class OrderedSqlResultSetTest {
  @Test
  public void sessionAndJdbcShareDisplayOrderWithoutMutatingSplitValues() throws Exception {
    long key = Long.MAX_VALUE - 1;
    ByteBuffer keys = ByteBuffer.allocate(8).putLong(0, key);
    ByteBuffer value = ByteBuffer.wrap(new byte[] {0, 0, 0, 4, 'N', 'U', 'L', 'L'});
    ExecuteSqlResp resp =
        new ExecuteSqlResp(RpcUtils.SUCCESS, SqlType.Query)
            .setHasRowKey(true)
            .setColumnRoles(Arrays.asList(VALUE, ROW_KEY, VALUE, ROW_KEY))
            .setPaths(Arrays.asList("`key`", "`key`"))
            .setDataTypeList(Arrays.asList(DataType.BINARY, DataType.BINARY))
            .setKeys(keys)
            .setQueryDataSet(
                new QueryDataSet(
                    keys,
                    Collections.singletonList(value),
                    Collections.singletonList(ByteBuffer.wrap(new byte[] {1}))));
    SessionExecuteSqlResult session = new SessionExecuteSqlResult(resp);
    assertEquals(
        Arrays.asList("NULL", String.valueOf(key), "null", String.valueOf(key)),
        session.getResultInList(false, "", "").get(1));
    try (ResultSet rows = new IginXResultSet(null, session)) {
      assertEquals(4, rows.getMetaData().getColumnCount());
      assertEquals(Types.VARCHAR, rows.getMetaData().getColumnType(1));
      assertEquals(Types.TIMESTAMP, rows.getMetaData().getColumnType(2));
      assertEquals(Types.TIMESTAMP, rows.getMetaData().getColumnType(4));
      assertEquals(1, rows.findColumn("`key`"));
      assertEquals(2, rows.findColumn("key"));
      assertTrue(rows.next());
      assertEquals("NULL", rows.getString(1));
      assertEquals(key, rows.getLong(2));
      assertNull(rows.getObject(3));
      assertTrue(rows.wasNull());
      assertEquals(key, rows.getLong(4));
      assertFalse(rows.next());
    }
    assertEquals(2, session.getPaths().size());
    assertEquals(2, session.getValues().get(0).size());
  }

  @Test
  public void exactLabelsWinOverEarlierCaseVariantsAndDuplicatesUseFirstMatch() throws Exception {
    SessionExecuteSqlResult result =
        new SessionExecuteSqlResult(
            SqlType.Query,
            new long[] {1L},
            Arrays.asList("a.`key`", "a.`KEY`", "a.`KeY`", "a.`KEY`", "a.v"),
            Collections.singletonList(Arrays.asList(4L, 41L, 401L, 42L, 10L)),
            Collections.nCopies(5, DataType.LONG));
    try (ResultSet rows = new IginXResultSet(null, result)) {
      assertTrue(rows.next());
      assertEquals(1L, rows.getLong("key"));
      assertEquals(4L, rows.getLong("a.`key`"));
      assertEquals(41L, rows.getLong("a.`KEY`"));
      assertEquals(401L, rows.getLong("a.`KeY`"));
      assertEquals(3, rows.findColumn("a.`KEY`"));
      assertEquals(42L, rows.getLong(5));
      assertEquals(10L, rows.getLong("A.V"));
    }
  }

  @Test
  public void legacyKeyOnlyRowsStillHaveOneRowPerEmptyBuffer() {
    ByteBuffer keys = ByteBuffer.allocate(16).putLong(0, 1).putLong(8, 2);
    ExecuteSqlResp legacy =
        new ExecuteSqlResp(RpcUtils.SUCCESS, SqlType.Query)
            .setKeys(keys)
            .setPaths(Collections.emptyList())
            .setQueryDataSet(
                new QueryDataSet(
                    keys,
                    Collections.nCopies(2, ByteBuffer.allocate(0)),
                    Collections.nCopies(2, ByteBuffer.allocate(0))));
    SessionExecuteSqlResult result = new SessionExecuteSqlResult(legacy);
    assertEquals(Collections.singletonList("key"), result.getColumnList());
    assertEquals(Collections.singletonList(1L), result.getDisplayRow(0));
    assertEquals(Collections.singletonList(2L), result.getDisplayRow(1));
  }
}
