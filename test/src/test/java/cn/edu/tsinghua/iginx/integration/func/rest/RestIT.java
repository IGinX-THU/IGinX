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
package cn.edu.tsinghua.iginx.integration.func.rest;

import static cn.edu.tsinghua.iginx.integration.controller.Controller.clearAllData;
import static org.junit.jupiter.api.Assertions.assertEquals;

import cn.edu.tsinghua.iginx.exception.SessionException;
import cn.edu.tsinghua.iginx.integration.controller.Controller;
import cn.edu.tsinghua.iginx.integration.func.session.InsertAPIType;
import cn.edu.tsinghua.iginx.integration.tool.ConfLoader;
import cn.edu.tsinghua.iginx.integration.tool.DBConf;
import cn.edu.tsinghua.iginx.session.Session;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.io.*;
import java.util.*;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RestIT {

  private static final Logger LOGGER = LoggerFactory.getLogger(RestIT.class);

  private boolean isAbleToClearData = true;

  private static Session session;

  private boolean isAbleToDelete = true;

  // dummy节点是够已经插入过数据
  private boolean isDummyHasInitialData = false;

  public RestIT() {
    ConfLoader conf = new ConfLoader(Controller.CONFIG_FILE);
    DBConf dbConf = conf.loadDBConf(conf.getStorageType());
    this.isAbleToClearData = dbConf.getEnumValue(DBConf.DBConfType.isAbleToClearData);
    this.isAbleToDelete = dbConf.getEnumValue(DBConf.DBConfType.isAbleToDelete);
  }

  @BeforeAll
  public static void setUp() throws SessionException {
    session = new Session("127.0.0.1", 6888, "root", "root");
    session.openSession();
  }

  @AfterAll
  public static void tearDown() throws SessionException {
    clearAllData(session);
    session.closeSession();
  }

  @BeforeEach
  public void insertData() {
    List<String> pathList = Arrays.asList("archive.file.tracked", "archive.file.search");
    List<DataType> dataTypeList = Arrays.asList(DataType.DOUBLE, DataType.DOUBLE);

    List<List<Long>> keyList =
        Arrays.asList(
            new ArrayList<Long>() {
              {
                add(1359788300000L);
                add(1359788400000L);
                add(1359788410000L);
              }
            },
            new ArrayList<Long>() {
              {
                add(1359786400000L);
              }
            });
    List<List<Object>> valuesList =
        Arrays.asList(
            new ArrayList<Object>() {
              {
                add(13.2);
                add(123.3);
                add(23.1);
              }
            },
            new ArrayList<Object>() {
              {
                add(321.0);
              }
            });
    List<Map<String, String>> tagsList =
        Arrays.asList(
            new HashMap<String, String>() {
              {
                put("dc", "DC1");
                put("host", "server1");
              }
            },
            new HashMap<String, String>() {
              {
                put("host", "server2");
              }
            });
    Controller.writeColumnsData(
        session,
        pathList,
        keyList,
        dataTypeList,
        valuesList,
        tagsList,
        InsertAPIType.Column,
        isDummyHasInitialData);
    isDummyHasInitialData = false;
    Controller.after(session);
  }

  @AfterEach
  public void clearData() {
    Controller.clearData(session);
  }

  public enum TYPE {
    QUERY,
    INSERT,
    DELETE,
    DELETE_METRIC
  }

  public String orderGen(String json, TYPE type) {
    StringBuilder ret = new StringBuilder();
    if (type.equals(TYPE.DELETE_METRIC)) {
      ret.append("curl -XDELETE");
      ret.append(" http://127.0.0.1:7888/api/v1/metric/{");
      ret.append(json);
      ret.append("}");
    } else {
      ret.append("curl -XPOST -H\"Content-Type: application/json\" -d @");
      ret.append(json);
      if (type.equals(TYPE.QUERY)) {
        ret.append(" http://127.0.0.1:7888/api/v1/datapoints/query");
      } else if (type.equals(TYPE.INSERT)) {
        ret.append(" http://127.0.0.1:7888/api/v1/datapoints");
      } else if (type.equals(TYPE.DELETE)) {
        ret.append(" http://127.0.0.1:7888/api/v1/datapoints/delete");
      }
    }
    return ret.toString();
  }

  public String execute(String json, TYPE type) throws Exception {
    StringBuilder ret = new StringBuilder();
    String curlArray = orderGen(json, type);
    Process process = null;
    try {
      ProcessBuilder processBuilder = new ProcessBuilder(curlArray.split(" "));
      String restUser = System.getenv("IGINX_TEST_REST_USER");
      String restPassword = System.getenv("IGINX_TEST_REST_PASSWORD");
      if (restUser != null && restPassword != null) {
        processBuilder.command().add(1, "--user");
        processBuilder.command().add(2, restUser + ":" + restPassword);
      }
      processBuilder.directory(new File("./src/test/resources/restIT"));
      // 执行 url 命令
      process = processBuilder.start();

      // 输出子进程信息
      InputStreamReader inputStreamReaderINFO = new InputStreamReader(process.getInputStream());
      BufferedReader bufferedReaderINFO = new BufferedReader(inputStreamReaderINFO);
      String lineStr;
      while ((lineStr = bufferedReaderINFO.readLine()) != null) {
        ret.append(lineStr);
      }
      // 等待子进程结束
      process.waitFor();

      return ret.toString();
    } catch (InterruptedException e) {
      // 强制关闭子进程（如果打开程序，需要额外关闭）
      process.destroyForcibly();
      return null;
    }
  }

  private void executeAndCompare(String json, String output) {
    String result = "";
    try {
      result = execute(json, TYPE.QUERY);
    } catch (Exception e) {
      //            if (e.toString().equals())
      LOGGER.error("executeAndCompare fail. Caused by: {}.", e.toString());
    }
    assertEquals(output, result);
  }

  // 合并没有额外写入操作的测试减少重复写入
  @Test
  public void runNormalTest() {
    testQueryWithoutTags();
    testQueryWithTags();
    testQueryWrongTags();
    testQueryOneTagWrong();
    testQueryWrongName();
    testQueryWrongTime();
    testQueryAvg();
    testQueryCount();
    testQueryFirst();
    testQueryLast();
    testQueryMax();
    testQueryMin();
    testQuerySum();
    testQueryDev();
    testQueryDiff();
    testQueryDiv();
    testQueryFilter();
    testQueryRate();
    testQuerySampler();
    testQueryPercentile();
    testQueryAggregatorsWithoutData();
  }

  private void testQueryWithoutTags() {
    String json = "testQueryWithoutTags.json";
    String result =
        "{\"queries\":[{\"sample_size\": 3,\"results\": [{ \"name\": \"archive.file.tracked\",\"group_by\": [{\"name\": \"type\",\"type\": \"number\"}], \"tags\": {\"dc\": [\"DC1\"],\"host\": [\"server1\"]}, \"values\": [[1359788300000,13.2],[1359788400000,123.3],[1359788410000,23.1]]}]},{\"sample_size\": 1,\"results\": [{ \"name\": \"archive.file.search\",\"group_by\": [{\"name\": \"type\",\"type\": \"number\"}], \"tags\": {\"host\": [\"server2\"]}, \"values\": [[1359786400000,321.0]]}]}]}";
    executeAndCompare(json, result);
  }

  private void testQueryWithTags() {
    String json = "testQueryWithTags.json";
    String result =
        "{\"queries\":[{\"sample_size\": 3,\"results\": [{ \"name\": \"archive.file.tracked\",\"group_by\": [{\"name\": \"type\",\"type\": \"number\"}], \"tags\": {\"dc\": [\"DC1\"],\"host\": [\"server1\"]}, \"values\": [[1359788300000,13.2],[1359788400000,123.3],[1359788410000,23.1]]}]}]}";
    executeAndCompare(json, result);
  }

  private void testQueryWrongTags() {
    String json = "testQueryWrongTags.json";
    String result =
        "{\"queries\":[{\"sample_size\": 0,\"results\": [{ \"name\": \"archive.file.tracked\",\"group_by\": [{\"name\": \"type\",\"type\": \"number\"}], \"tags\": {}, \"values\": []}]}]}";
    executeAndCompare(json, result);
  }

  private void testQueryOneTagWrong() {
    String json = "testQueryOneTagWrong.json";
    String result =
        "{\"queries\":[{\"sample_size\": 0,\"results\": [{ \"name\": \"archive.file.tracked\",\"group_by\": [{\"name\": \"type\",\"type\": \"number\"}], \"tags\": {}, \"values\": []}]}]}";
    executeAndCompare(json, result);
  }

  private void testQueryWrongName() {
    String json = "testQueryWrongName.json";
    String result =
        "{\"queries\":[{\"sample_size\": 0,\"results\": [{ \"name\": \"archive_.a.b.c\",\"group_by\": [{\"name\": \"type\",\"type\": \"number\"}], \"tags\": {}, \"values\": []}]}]}";
    executeAndCompare(json, result);
  }

  private void testQueryWrongTime() {
    String json = "testQueryWrongTime.json";
    String result =
        "{\"queries\":[{\"sample_size\": 0,\"results\": [{ \"name\": \"archive.file.tracked\",\"group_by\": [{\"name\": \"type\",\"type\": \"number\"}], \"tags\": {}, \"values\": []}]}]}";
    executeAndCompare(json, result);
  }

  private void testQueryAvg() {
    String json = "testQueryAvg.json";
    String result =
        "{\"queries\":[{\"sample_size\": 9,\"results\": [{ \"names\": [\"window_start\", \"window_end\", \"archive.file.tracked\"],\"group_by\": [{\"name\": \"type\",\"type\": \"number\"}], \"tags\": {\"dc\": [\"DC1\"],\"host\": [\"server1\"]}, \"values\": [[1359788298001,1359788298001],[1359788398001,1359788398001],[1359788408001,1359788408001],[1359788298001,1359788300000],[1359788398001,1359788400000],[1359788408001,1359788410000],[1359788298001,13.2],[1359788398001,123.3],[1359788408001,23.1]]}]}]}";
    executeAndCompare(json, result);
  }

  private void testQueryCount() {
    String json = "testQueryCount.json";
    String result =
        "{\"queries\":[{\"sample_size\": 3,\"results\": [{ \"names\": [\"window_start\", \"window_end\", \"archive.file.tracked\"],\"group_by\": [{\"name\": \"type\",\"type\": \"number\"}], \"tags\": {\"dc\": [\"DC1\"],\"host\": [\"server1\"]}, \"values\": [[1359763200001,1359763200001],[1359763200001,1359849600000],[1359763200001,3]]}]}]}";
    executeAndCompare(json, result);
  }

  private void testQueryFirst() {
    String json = "testQueryFirst.json";
    String result =
        "{\"queries\":[{\"sample_size\": 3,\"results\": [{ \"names\": [\"window_start\", \"window_end\", \"archive.file.tracked\"],\"group_by\": [{\"name\": \"type\",\"type\": \"number\"}], \"tags\": {\"dc\": [\"DC1\"],\"host\": [\"server1\"]}, \"values\": [[1359763200001,1359763200001],[1359763200001,1359936000000],[1359763200001,13.2]]}]}]}";
    executeAndCompare(json, result);
  }

  private void testQueryLast() {
    String json = "testQueryLast.json";
    String result =
        "{\"queries\":[{\"sample_size\": 3,\"results\": [{ \"names\": [\"window_start\", \"window_end\", \"archive.file.tracked\"],\"group_by\": [{\"name\": \"type\",\"type\": \"number\"}], \"tags\": {\"dc\": [\"DC1\"],\"host\": [\"server1\"]}, \"values\": [[1359763200001,1359763200001],[1359763200001,1359936000000],[1359763200001,23.1]]}]}]}";
    executeAndCompare(json, result);
  }

  private void testQueryMax() {
    String json = "testQueryMax.json";
    String result =
        "{\"queries\":[{\"sample_size\": 3,\"results\": [{ \"names\": [\"window_start\", \"window_end\", \"archive.file.tracked\"],\"group_by\": [{\"name\": \"type\",\"type\": \"number\"}], \"tags\": {\"dc\": [\"DC1\"],\"host\": [\"server1\"]}, \"values\": [[1359763200001,1359763200001],[1359763200001,1359936000000],[1359763200001,123.3]]}]}]}";
    executeAndCompare(json, result);
  }

  private void testQueryMin() {
    String json = "testQueryMin.json";
    String result =
        "{\"queries\":[{\"sample_size\": 3,\"results\": [{ \"names\": [\"window_start\", \"window_end\", \"archive.file.tracked\"],\"group_by\": [{\"name\": \"type\",\"type\": \"number\"}], \"tags\": {\"dc\": [\"DC1\"],\"host\": [\"server1\"]}, \"values\": [[1359763200001,1359763200001],[1359763200001,1359936000000],[1359763200001,13.2]]}]}]}";
    executeAndCompare(json, result);
  }

  private void testQuerySum() {
    String json = "testQuerySum.json";
    String result =
        "{\"queries\":[{\"sample_size\": 3,\"results\": [{ \"names\": [\"window_start\", \"window_end\", \"archive.file.tracked\"],\"group_by\": [{\"name\": \"type\",\"type\": \"number\"}], \"tags\": {\"dc\": [\"DC1\"],\"host\": [\"server1\"]}, \"values\": [[1359763200001,1359763200001],[1359763200001,1359936000000],[1359763200001,159.6]]}]}]}";
    executeAndCompare(json, result);
  }

  private static final String TRACKED_TAGS = "\"dc\": [\"DC1\"],\"host\": [\"server1\"]";

  private static String queriesOf(String... results) {
    return "{\"queries\":[" + String.join(",", results) + "]}";
  }

  // 没有窗口列的结果，values中每个数据点为[timestamp,value]
  private static String resultOf(int sampleSize, String name, String tags, String values) {
    return String.format(
        "{\"sample_size\": %d,\"results\": [{ \"name\": \"%s\",\"group_by\": [{\"name\": \"type\",\"type\": \"number\"}], \"tags\": {%s}, \"values\": [%s]}]}",
        sampleSize, name, tags, values);
  }

  private void testQueryDev() {
    String json = "testQueryDev.json";
    String result =
        resultOf(
            3,
            "archive.file.tracked",
            TRACKED_TAGS,
            "[1359788280001,3030.5024999999996],[1359788400001,0.0]");
    executeAndCompare(json, queriesOf(result));
  }

  private void testQueryDiff() {
    String json = "testQueryDiff.json";
    String result =
        resultOf(
            3,
            "archive.file.tracked",
            TRACKED_TAGS,
            "[1359788400000,110.1],[1359788410000,-100.19999999999999]");
    executeAndCompare(json, queriesOf(result));
  }

  private void testQueryDiv() {
    String json = "testQueryDiv.json";
    String result =
        resultOf(
            3,
            "archive.file.tracked",
            TRACKED_TAGS,
            "[1359788300000,6.6],[1359788400000,61.65],[1359788410000,11.55]");
    executeAndCompare(json, queriesOf(result));
  }

  private void testQueryFilter() {
    String json = "testQueryFilter.json";
    String result =
        resultOf(
            3, "archive.file.tracked", TRACKED_TAGS, "[1359788300000,13.2],[1359788410000,23.1]");
    executeAndCompare(json, queriesOf(result));
  }

  private void testQueryRate() {
    String json = "testQueryRate.json";
    String result =
        resultOf(
            3,
            "archive.file.tracked",
            TRACKED_TAGS,
            "[1359788400000,1.101],[1359788410000,-10.019999999999998]");
    executeAndCompare(json, queriesOf(result));
  }

  private void testQuerySampler() {
    String json = "testQuerySampler.json";
    String result =
        resultOf(
            3, "archive.file.tracked", TRACKED_TAGS, "[1359788400000,73.98],[1359788410000,138.6]");
    executeAndCompare(json, queriesOf(result));
  }

  private void testQueryPercentile() {
    String json = "testQueryPercentile.json";
    String result =
        resultOf(
            3, "archive.file.tracked", TRACKED_TAGS, "[1359788280001,13.2],[1359788400001,23.1]");
    executeAndCompare(json, queriesOf(result));
  }

  private void testQueryAggregatorsWithoutData() {
    String[] results = new String[7];
    Arrays.fill(results, resultOf(0, "archive_.a.b.c", "", ""));
    executeAndCompare("testQueryAggregatorsWithoutData.json", queriesOf(results));
  }

  // dev, diff, div, filter, rate, sampler, percentile
  @Test
  public void testQueryAggregatorsOnLong() throws Exception {
    assertEquals("", execute("insertLong.json", TYPE.INSERT));

    String[] values = {
      "[1359788280001,225.0],[1359788400001,0.0]",
      "[1359788400000,30],[1359788410000,-15]",
      "[1359788300000,5.0],[1359788400000,20.0],[1359788410000,12.5]",
      "[1359788300000,10]",
      "[1359788400000,0.3],[1359788410000,-1.5]",
      "[1359788400000,24.0],[1359788410000,150.0]",
      "[1359788280001,10],[1359788400001,25]"
    };
    String[] results =
        Arrays.stream(values)
            .map(value -> resultOf(3, "archive.file.count", "\"host\": [\"server1\"]", value))
            .toArray(String[]::new);
    executeAndCompare("testQueryAggregatorsOnLong.json", queriesOf(results));
  }

  @Test
  public void testDelete() throws Exception {
    if (!isAbleToDelete) {
      return;
    }
    String json = "testDelete.json";
    execute(json, TYPE.DELETE);

    String result =
        "{\"queries\":[{\"sample_size\": 2,\"results\": [{ \"name\": \"archive.file.tracked\",\"group_by\": [{\"name\": \"type\",\"type\": \"number\"}], \"tags\": {\"dc\": [\"DC1\"],\"host\": [\"server1\"]}, \"values\": [[1359788300000,13.2],[1359788410000,23.1]]}]}]}";
    json = "testQueryWithTags.json";
    executeAndCompare(json, result);
  }

  // 与查询一致，只删除同时满足所有tag的序列
  @Test
  public void testDeleteMultiTags() throws Exception {
    if (!isAbleToDelete) {
      return;
    }
    assertEquals("", execute("insertMultiTags.json", TYPE.INSERT));
    assertEquals("", execute("testDeleteMultiTags.json", TYPE.DELETE));

    String name = "archive.file.multitag";
    String result =
        queriesOf(
            resultOf(0, name, "", ""),
            resultOf(1, name, "\"dc\": [\"DC2\"],\"host\": [\"server1\"]", "[1359788400000,2]"),
            resultOf(1, name, "\"dc\": [\"DC1\"],\"host\": [\"server2\"]", "[1359788400000,3]"));
    executeAndCompare("testQueryMultiTags.json", result);
  }

  @Test
  public void testDeleteMultiMetrics() throws Exception {
    if (!isAbleToDelete) {
      return;
    }
    assertEquals("", execute("testDeleteMultiMetrics.json", TYPE.DELETE));

    String result =
        queriesOf(
            resultOf(0, "archive.file.tracked", "", ""),
            resultOf(0, "archive.file.search", "", ""));
    executeAndCompare("testQueryWithoutTags.json", result);
  }

  @Test
  public void testDeleteMetric() throws Exception {
    if (!isAbleToDelete) {
      return;
    }
    String json = "archive.file.tracked";
    execute(json, TYPE.DELETE_METRIC);

    String result =
        "{\"queries\":[{\"sample_size\": 0,\"results\": [{ \"name\": \"archive.file.tracked\",\"group_by\": [{\"name\": \"type\",\"type\": \"number\"}], \"tags\": {}, \"values\": []}]}]}";
    json = "testQueryWithTags.json";
    executeAndCompare(json, result);
  }

  @Test
  @Disabled
  // TODO this test makes no sense
  public void pathValidTest() {
    try {
      String res = execute("pathValidTest.json", TYPE.INSERT);
      LOGGER.warn("insertData fail. Caused by: {}.", res);
    } catch (Exception e) {
      LOGGER.error("insertData fail. Caused by: {}.", e.toString());
    }
  }
}
