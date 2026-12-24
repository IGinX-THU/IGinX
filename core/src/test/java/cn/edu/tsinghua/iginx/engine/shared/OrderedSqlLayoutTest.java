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
package cn.edu.tsinghua.iginx.engine.shared;

import static cn.edu.tsinghua.iginx.thrift.ColumnRole.*;
import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.session.SessionExecuteSqlResult;
import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.utils.ByteUtils;
import cn.edu.tsinghua.iginx.utils.RpcUtils;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.Test;

public class OrderedSqlLayoutTest {
  private final Header header =
      new Header(
          Field.KEY,
          Arrays.asList(new Field("a.KeY", DataType.INTEGER), new Field("a.key", DataType.LONG)),
          Arrays.asList(VALUE, ROW_KEY, SOURCE_KEY, ROW_KEY),
          true);

  @Test
  public void repeatedKeyAndNullableSourceRetainPositionsAcrossPages() {
    Result result = new Result(RpcUtils.SUCCESS);
    result.setSqlType(SqlType.Query);
    result.setResultStream(
        new Table(
            header,
            Arrays.asList(
                new Row(header, 2, new Object[] {3, null}),
                new Row(header, 7, new Object[] {null, 5L}))));
    ExecuteStatementResp first = result.getExecuteStatementResp(1);
    assertEquals(Arrays.asList("a.KeY", "key", "a.key", "key"), first.getColumns());
    assertEquals(header.getColumnRoles(), first.getColumnRoles());
    assertTrue(first.isHasRowKey());
    assertTrue(first.isRetainAllNullRows());
    assertEquals(4, first.getTagsListSize());
    assertEquals(4, first.getDataTypeListSize());
    assertEquals(0b1011, first.queryDataSet.bitmapList.get(0).get());
    ByteBuffer values = first.queryDataSet.valuesList.get(0);
    assertEquals(3, values.getInt());
    assertEquals(2, values.getLong());
    assertEquals(2, values.getLong());
    assertFalse(values.hasRemaining());

    FetchResultsResp last = result.fetch(1);
    assertFalse(last.isHasMoreResults());
    assertEquals(0b1110, last.queryDataSet.bitmapList.get(0).get());
    values = last.queryDataSet.valuesList.get(0);
    assertEquals(7, values.getLong());
    assertEquals(5, values.getLong());
    assertEquals(7, values.getLong());
    assertFalse(values.hasRemaining());
  }

  @Test
  public void emptySqlResponseKeepsLayoutWithoutEscapingPathApi() {
    Result result = new Result(RpcUtils.SUCCESS);
    result.setSqlType(SqlType.Query);
    result.setQueryHeader(header);
    result.setKeys(new Long[0]);
    result.setValuesList(Collections.emptyList());
    result.setBitmapList(Collections.emptyList());
    ExecuteSqlResp sql = result.getExecuteSqlResp();
    assertEquals(Arrays.asList("a.KeY", "a.key"), sql.getPaths());
    assertEquals(header.getColumnRoles(), sql.getColumnRoles());
    assertTrue(sql.isHasRowKey());
    assertEquals(0, sql.getKeys().length);
    assertEquals(2, sql.getTagsListSize());
    assertEquals(2, sql.getDataTypeListSize());
    assertEquals(Arrays.asList("a.KeY", "a.key"), result.getQueryDataResp().getPaths());

    result.setSupportsOrderedProjection(false);
    assertFalse(result.getExecuteSqlResp().isSetQueryDataSet());
    result.setResultStream(new Table(header, Collections.emptyList()));
    ExecuteStatementResp refused = result.getExecuteStatementResp(1);
    assertFalse(refused.isSetQueryDataSet());
    assertTrue(refused.getStatus().getMessage().contains("Upgrade"));
  }

  @Test
  public void sessionKeepsRawPathsSeparateFromOrderedSqlLabels() {
    Field ordinary = new Field("transform.key", DataType.LONG);
    Header columns =
        new Header(
            Field.KEY,
            Arrays.asList(
                ordinary,
                Field.sourceKey("transform"),
                new Field("KEY", DataType.LONG),
                new Field("a.KeY", DataType.LONG, Collections.singletonMap("site", "a.b")),
                ordinary,
                new Field("avg(a.`key`)", DataType.LONG)),
            Arrays.asList(VALUE, ROW_KEY, SOURCE_KEY, VALUE, VALUE, ROW_KEY, VALUE, VALUE));
    Result result = new Result(RpcUtils.SUCCESS);
    result.setSqlType(SqlType.Query);
    result.setQueryHeader(columns);
    result.setKeys(new Long[] {7L});
    result.setValuesList(
        Collections.singletonList(
            ByteUtils.getRowByteBuffer(
                new Object[] {1L, 2L, 3L, 4L, 5L, 6L}, result.getDataTypes())));
    result.setBitmapList(Collections.singletonList(ByteBuffer.wrap(new byte[] {0b111111})));

    ExecuteSqlResp sql = result.getExecuteSqlResp();
    SessionExecuteSqlResult session = new SessionExecuteSqlResult(sql);
    assertEquals(result.getQueryDataResp().getPaths(), session.getPaths());
    assertEquals(0, session.getPaths().indexOf("transform.key"));
    assertEquals(Arrays.asList(1L, 2L, 3L, 4L, 5L, 6L), session.getValues().get(0));
    List<String> labels =
        Arrays.asList(
            "transform.key",
            "key",
            "transform.key",
            "`KEY`",
            "a.KeY{site=a.b}",
            "key",
            "transform.key",
            "avg(a.`key`)");
    assertEquals(labels, session.getColumnList());
    assertEquals(labels, session.getResultInList(false, "", "").get(0));
    assertTrue(session.getResultInString(false, "").contains("|" + String.join("|", labels) + "|"));
    assertEquals(Arrays.asList(1L, 7L, 2L, 3L, 4L, 7L, 5L, 6L), session.getDisplayRow(0));
    assertEquals("transform.key", sql.getPaths().get(0));
  }

  @Test
  public void sessionHidesOnlyUnretainedAllNullFieldsWhenFormatting() {
    for (Field key : new Field[] {null, Field.KEY}) {
      for (boolean retain : new boolean[] {false, true}) {
        Result result = new Result(RpcUtils.SUCCESS);
        result.setSqlType(SqlType.Query);
        result.setQueryHeader(
            new Header(
                key, Collections.singletonList(new Field("m", DataType.BINARY)), null, retain));
        if (key != null) {
          result.setKeys(new Long[] {1L, 2L});
        }
        result.setValuesList(
            Arrays.asList(
                ByteBuffer.allocate(0),
                ByteBuffer.wrap(new byte[] {0, 0, 0, 4, 'N', 'U', 'L', 'L'})));
        result.setBitmapList(
            Arrays.asList(ByteBuffer.wrap(new byte[] {0}), ByteBuffer.wrap(new byte[] {1})));

        SessionExecuteSqlResult session = new SessionExecuteSqlResult(result.getExecuteSqlResp());
        List<List<String>> shown = session.getResultInList(false, "", "");
        assertEquals(retain ? 3 : 2, shown.size());
        assertEquals(
            key == null ? Collections.singletonList("NULL") : Arrays.asList("2", "NULL"),
            shown.get(shown.size() - 1));
        assertTrue(
            session
                .getResultInString(false, "")
                .endsWith("Total line number = " + (retain ? 2 : 1) + "\n"));
        assertEquals(2, session.getValues().size());
        assertNull(session.getValues().get(0).get(0));
      }
    }
  }

  @Test
  public void legacyKeyOnlyRowsRemainVisibleWithoutRetentionFlag() {
    ByteBuffer keys = ByteBuffer.allocate(8).putLong(0, 9L);
    ExecuteSqlResp sql =
        new ExecuteSqlResp(RpcUtils.SUCCESS, SqlType.Query)
            .setKeys(keys)
            .setPaths(Collections.emptyList())
            .setQueryDataSet(
                new QueryDataSet(
                    keys,
                    Collections.singletonList(ByteBuffer.allocate(0)),
                    Collections.singletonList(ByteBuffer.allocate(0))));
    assertEquals(
        Arrays.asList(Collections.singletonList("key"), Collections.singletonList("9")),
        new SessionExecuteSqlResult(sql).getResultInList(false, "", ""));
  }

  @Test
  public void legacyMaterializedJoinCanRepresentRetainedRowsContainingValues() {
    Header nullable =
        new Header(null, Collections.singletonList(new Field("t.n", DataType.LONG)), null, true);
    Result result = new Result(RpcUtils.SUCCESS);
    result.setSqlType(SqlType.Query);
    result.setSupportsOrderedProjection(false);
    result.setQueryHeader(nullable);
    result.setValuesList(Collections.singletonList(ByteBuffer.allocate(8).putLong(0, 0)));
    result.setBitmapList(Collections.singletonList(ByteBuffer.wrap(new byte[] {1})));
    ExecuteSqlResp response = result.getExecuteSqlResp();
    assertEquals(RpcUtils.SUCCESS, response.getStatus());
    assertFalse(response.isHasRowKey());
    assertEquals(1, response.getQueryDataSet().getValuesListSize());
  }

  @Test
  public void legacyClientCannotPreserveAllNullFieldsEvenIfOnlyALaterPageContainsOne() {
    for (Field key : new Field[] {null, Field.KEY}) {
      Header nullable =
          new Header(key, Collections.singletonList(new Field("m", DataType.LONG)), null, true);
      Result result = new Result(RpcUtils.SUCCESS);
      result.setSqlType(SqlType.Query);
      result.setSupportsOrderedProjection(false);
      result.setQueryHeader(nullable);
      if (key != null) {
        result.setKeys(new Long[] {1L, 2L});
      }
      result.setValuesList(
          Arrays.asList(ByteBuffer.allocate(8).putLong(0, 7), ByteBuffer.allocate(0)));
      result.setBitmapList(
          Arrays.asList(ByteBuffer.wrap(new byte[] {1}), ByteBuffer.wrap(new byte[] {0})));
      ExecuteSqlResp split = result.getExecuteSqlResp();
      assertFalse(split.isSetQueryDataSet());
      assertTrue(split.getStatus().getMessage().contains("Upgrade"));

      long firstKey = key == null ? Row.NON_EXISTED_KEY : 1L;
      long lastKey = key == null ? Row.NON_EXISTED_KEY : 2L;
      result.setResultStream(
          new Table(
              nullable,
              Arrays.asList(
                  new Row(nullable, firstKey, new Object[] {7L}),
                  new Row(nullable, lastKey, new Object[] {null}))));
      ExecuteStatementResp first = result.getExecuteStatementResp(1);
      assertFalse(first.isSetQueryDataSet());
      assertTrue(first.getStatus().getMessage().contains("Upgrade"));
    }
  }

  @Test
  public void keylessByteStreamRequiresOptInButOrdinaryKeylessQueriesDoNot() {
    Header values = new Header(Collections.singletonList(new Field("v", DataType.LONG)));
    Result result = new Result(RpcUtils.SUCCESS);
    result.setSupportsOrderedProjection(false);
    result.setQueryHeader(values);
    assertEquals(RpcUtils.SUCCESS, result.getExecuteSqlResp().getStatus());
    result.setExportByteStreamDir("unused");
    result.setResultStream(new Table(new Row(values, new Object[] {42L})));
    ExecuteStatementResp refused = result.getExecuteStatementResp(1);
    assertTrue(refused.getStatus().getMessage().contains("Upgrade"));
    assertFalse(refused.isSetQueryDataSet());

    Result modern = new Result(RpcUtils.SUCCESS);
    modern.setExportByteStreamDir("unused");
    modern.setResultStream(new Table(new Row(values, new Object[] {42L})));
    ExecuteStatementResp allowed = modern.getExecuteStatementResp(1);
    assertEquals(Collections.singletonList(VALUE), allowed.getColumnRoles());
    assertEquals(42L, allowed.queryDataSet.valuesList.get(0).getLong());
  }

  @Test
  public void omittedFetchSizeAdvancesBothPagesAndExplicitInvalidSizesConsumeNothing() {
    ExecuteStatementReq execute = new ExecuteStatementReq(1L, "SELECT KEY FROM a");
    FetchResultsReq fetch = new FetchResultsReq(1L, 2L);
    int pageSize = Result.resolveFetchSize(execute.isSetFetchSize(), execute.getFetchSize());
    assertTrue(pageSize > 0);
    Header keys = Header.EMPTY_HEADER_WITH_KEY;
    Result result = new Result(RpcUtils.SUCCESS);
    result.setResultStream(
        new Table(keys, Collections.nCopies(pageSize + 1, new Row(keys, 3, new Object[0]))));
    for (int invalid : new int[] {0, -1}) {
      execute.setFetchSize(invalid);
      ExecuteStatementResp rejected =
          result.getExecuteStatementResp(
              Result.resolveFetchSize(execute.isSetFetchSize(), execute.getFetchSize()));
      assertFalse(rejected.isSetQueryId());
      assertFalse(rejected.isSetQueryDataSet());
      assertTrue(rejected.getStatus().getMessage().contains("fetchSize"));
    }
    ExecuteStatementResp first = result.getExecuteStatementResp(pageSize);
    assertEquals(pageSize, first.queryDataSet.valuesList.size());
    for (int invalid : new int[] {0, -1}) {
      fetch.setFetchSize(invalid);
      FetchResultsResp rejected =
          result.fetch(Result.resolveFetchSize(fetch.isSetFetchSize(), fetch.getFetchSize()));
      assertFalse(rejected.isHasMoreResults());
      assertFalse(rejected.isSetQueryDataSet());
      assertTrue(rejected.getStatus().getMessage().contains("fetchSize"));
    }
    fetch.unsetFetchSize();
    FetchResultsResp last =
        result.fetch(Result.resolveFetchSize(fetch.isSetFetchSize(), fetch.getFetchSize()));
    assertFalse(last.isHasMoreResults());
    assertEquals(1, last.queryDataSet.valuesList.size());
    assertEquals(3L, last.queryDataSet.valuesList.get(0).getLong());
  }

  @Test
  public void keyOnlyPageAndStreamExportAreDistinct() {
    for (boolean ordered : new boolean[] {false, true}) {
      Result result = new Result(RpcUtils.SUCCESS);
      result.setSupportsOrderedProjection(ordered);
      result.setResultStream(new Table(new Row(Header.EMPTY_HEADER_WITH_KEY, 3, new Object[0])));
      ExecuteStatementResp sql = result.getExecuteStatementResp(1);
      assertEquals(Collections.singletonList(ROW_KEY), sql.getColumnRoles());
      assertEquals(3, sql.queryDataSet.valuesList.get(0).getLong());
      assertEquals(1, sql.queryDataSet.bitmapList.get(0).get());
      result.setExportByteStreamDir("unused");
      assertFalse(result.getExecuteStatementResp(1).isSetQueryDataSet());
    }
  }
}
