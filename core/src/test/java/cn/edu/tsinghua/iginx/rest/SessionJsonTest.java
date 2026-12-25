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
package cn.edu.tsinghua.iginx.rest;

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.utils.ByteUtils;
import cn.edu.tsinghua.iginx.utils.JobFromYAML;
import cn.edu.tsinghua.iginx.utils.RpcUtils;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.junit.Test;

public class SessionJsonTest {

  private static InputStream body(String json) {
    return new ByteArrayInputStream(json.replace('\'', '"').getBytes(StandardCharsets.UTF_8));
  }

  private static Object[][] values(String json) throws IOException {
    return SessionPayloads.parse(body(json), SessionPayloads.Records.class).toValues();
  }

  private static String typed(String type, String value) {
    return "{'paths':['a.b'],'dataTypes':['" + type + "'],'keys':[1],'values':[[" + value + "]]}";
  }

  private static void rejects(String message, String json) throws IOException {
    try {
      values(json);
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage(), e.getMessage().contains(message));
      return;
    }
    fail("Accepted " + json);
  }

  @Test
  public void recordsKeepTheDeclaredTypes() throws IOException {
    assertEquals(true, values(typed("boolean", "true"))[0][0]);
    assertEquals(7, values(typed("INTEGER", "7"))[0][0]);
    assertEquals(Long.MAX_VALUE, values(typed("LONG", "9223372036854775807"))[0][0]);
    assertEquals(1.5f, values(typed("FLOAT", "1.5"))[0][0]);
    assertEquals(2.0, values(typed("DOUBLE", "2"))[0][0]);
    assertEquals(Double.NaN, values(typed("DOUBLE", "'NaN'"))[0][0]);
    assertEquals(Float.NEGATIVE_INFINITY, values(typed("FLOAT", "'-Infinity'"))[0][0]);
    assertArrayEquals(
        "中文".getBytes(StandardCharsets.UTF_8), (byte[]) values(typed("BINARY", "'中文'"))[0][0]);
    assertNull(values(typed("DOUBLE", "null"))[0][0]);
  }

  @Test
  public void recordsRejectLossyConversions() throws IOException {
    rejects("not a valid BOOLEAN", typed("BOOLEAN", "1"));
    rejects("not a valid INTEGER", typed("INTEGER", "2147483648"));
    rejects("not a valid INTEGER", typed("INTEGER", "1.5"));
    rejects("not a valid LONG", typed("LONG", "9223372036854775808"));
    rejects("not a valid DOUBLE", typed("DOUBLE", "'1.0'"));
    rejects("not a valid BINARY", typed("BINARY", "1"));
  }

  @Test
  public void recordsRejectWrongShapes() throws IOException {
    String head = "{'paths':['a.b','a.c'],'dataTypes':['LONG','LONG'],'keys':[1,2,3],";
    assertEquals(3, values(head + "'values':[[1,2],[3,4],[5,6]]}").length);
    assertEquals(2, values(head + "'layout':'column','values':[[1,2,3],[4,5,6]]}").length);
    rejects("must contain 3 arrays", head + "'values':[[1,2,3],[4,5,6]]}");
    rejects("must contain 2 arrays", head + "'layout':'column','values':[[1,2],[3,4],[5,6]]}");
    rejects("values[1] must contain 2", head + "'values':[[1,2],[3],[5,6]]}");
    rejects("tags", head + "'tags':[{}],'values':[[1,2],[3,4],[5,6]]}");
    rejects("aligned", head + "'aligned':true,'values':[[1,2],[3,null],[5,6]]}");
    rejects("two levels", typed("LONG", "1").replace("a.b", "a"));
    rejects("differ in length", typed("LONG','LONG", "1"));
  }

  @Test
  public void malformedBodiesAreJsonErrors() {
    for (String json :
        Arrays.asList(
            "", "{", "{'statement':'a'} x", "{'unknown':1}", "{'fetchSize':null}", "[1]")) {
      try {
        SessionPayloads.parse(body(json), SessionPayloads.Sql.class).validate();
      } catch (IOException e) {
        continue;
      }
      fail("Accepted " + json);
    }
  }

  @Test
  public void transformJobHasTheStructureOfTheYamlFile() throws IOException {
    JobFromYAML job =
        SessionPayloads.parseJob(
            body(
                "{'taskList':[{'taskType':'sql','sqlList':['SHOW COLUMNS;']},"
                    + "{'taskType':'python','dataFlowType':'batch','pyTaskName':'f','timeout':5}],"
                    + "'schedule':'after 1 day','stopOnFailure':false}"));
    CommitTransformJobReq req = job.toCommitTransformJobReq(1);
    assertEquals(ExportType.LOG, req.getExportType());
    assertEquals("after 1 day", req.getSchedule());
    assertFalse(req.isStopOnFailure());
    assertEquals(Collections.singletonList("SHOW COLUMNS;"), req.getTaskList().get(0).getSqlList());
    assertEquals(DataFlowType.BATCH, req.getTaskList().get(1).getDataFlowType());
    for (String json :
        Arrays.asList(
            "{}",
            "{'taskList':[]}",
            "{'taskList':[{'taskType':'sql'}]}",
            "{'taskList':[{'taskType':'python','pyTaskName':'f'}]}",
            "{'exportType':'file','taskList':[{'taskType':'sql','sqlList':['SHOW COLUMNS;']}]}")) {
      try {
        SessionPayloads.parseJob(body(json));
      } catch (IllegalArgumentException e) {
        continue;
      }
      fail("Accepted " + json);
    }
  }

  @Test
  public void queryResultMergesKeysAndDecodesBinary() throws IOException {
    List<DataType> types = Arrays.asList(DataType.BINARY, DataType.DOUBLE);
    ByteBuffer row =
        ByteUtils.getRowByteBuffer(
            new Object[] {"中".getBytes(StandardCharsets.UTF_8), null}, types);
    ExecuteSqlResp resp = new ExecuteSqlResp(RpcUtils.SUCCESS, SqlType.Query);
    resp.setPaths(Arrays.asList("a.b", "a.c"));
    resp.setTagsList(Arrays.asList(Collections.singletonMap("k", "v"), Collections.emptyMap()));
    resp.setDataTypeList(types);
    resp.setKeys(ByteUtils.getByteBufferFromLongArray(new Long[] {5L}));
    resp.setQueryDataSet(
        new QueryDataSet(
            ByteBuffer.allocate(0),
            Collections.singletonList(row),
            Collections.singletonList(ByteBuffer.wrap(new byte[] {1}))));
    JsonNode json =
        SessionPayloads.MAPPER.readTree(
            SessionPayloads.MAPPER.writeValueAsBytes(SessionViews.sql(resp)));
    assertEquals(
        SessionPayloads.MAPPER.readTree(
            body(
                "{'type':'Query','columns':['key','a.b','a.c'],'types':['LONG','BINARY','DOUBLE'],"
                    + "'tags':[{},{'k':'v'},{}],'values':[[5,'中',null]]}")),
        json);
  }

  @Test
  public void statementsLeftToTheClientAreNotReportedAsDone() {
    for (SqlType type :
        Arrays.asList(
            SqlType.LoadCsv, SqlType.CommitTransformJob, SqlType.ExportCsv, SqlType.ExportStream)) {
      try {
        SessionViews.sql(new ExecuteSqlResp(RpcUtils.SUCCESS, type));
      } catch (IllegalArgumentException e) {
        continue;
      }
      fail("Reported success for " + type);
    }
    try {
      SessionViews.sql(
          new ExecuteSqlResp(RpcUtils.SUCCESS, SqlType.RegisterTask).setUDFModulePath("a.py"));
      fail("Reported success for a relative module path");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains("/api/v1/functions"));
    }
  }

  @Test
  public void generatedIdsAreStrings() {
    long id = Long.MAX_VALUE - 1;
    assertEquals(
        "{\"JOB_IDLE\":[\"" + id + "\"]}",
        SessionPayloads.MAPPER
            .valueToTree(
                SessionViews.jobs(
                    Collections.singletonMap(JobState.JOB_IDLE, Collections.singletonList(id))))
            .toString());
  }

  @Test
  public void partialSuccessCarriesAWarning() {
    assertTrue(SessionViews.done(RpcUtils.SUCCESS).isEmpty());
    assertEquals(
        RpcUtils.PARTIAL_SUCCESS.getMessage(),
        SessionViews.done(RpcUtils.PARTIAL_SUCCESS).get("warning"));
  }
}
