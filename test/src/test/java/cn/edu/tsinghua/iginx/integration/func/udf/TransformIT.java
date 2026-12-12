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

import static cn.edu.tsinghua.iginx.integration.controller.Controller.SUPPORT_KEY;
import static cn.edu.tsinghua.iginx.integration.controller.Controller.clearAllData;
import static cn.edu.tsinghua.iginx.integration.tool.TestUtils.downloadFile;
import static cn.edu.tsinghua.iginx.utils.FileUtils.appendFile;
import static cn.edu.tsinghua.iginx.utils.FileUtils.deleteFileOrDir;
import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.constant.GlobalConstant;
import cn.edu.tsinghua.iginx.exception.SessionException;
import cn.edu.tsinghua.iginx.integration.controller.Controller;
import cn.edu.tsinghua.iginx.integration.func.session.InsertAPIType;
import cn.edu.tsinghua.iginx.integration.tool.ConfLoader;
import cn.edu.tsinghua.iginx.integration.tool.PostgresQueryLock;
import cn.edu.tsinghua.iginx.session.Session;
import cn.edu.tsinghua.iginx.session.SessionExecuteSqlResult;
import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.utils.*;
import com.icegreen.greenmail.junit4.GreenMailRule;
import com.icegreen.greenmail.util.ServerSetup;
import com.icegreen.greenmail.util.ServerSetupTest;
import java.io.*;
import java.io.FileReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import javax.mail.MessagingException;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TransformIT {

  private static final Logger LOGGER = LoggerFactory.getLogger(TransformIT.class);

  private static Session session;

  private static final String OUTPUT_DIR_PREFIX =
      System.getProperty("user.dir")
          + File.separator
          + "src"
          + File.separator
          + "test"
          + File.separator
          + "resources"
          + File.separator
          + "transform";

  private static final String DOWNLOAD_DIR =
      System.getProperty("user.dir")
          + File.separator
          + "src"
          + File.separator
          + "test"
          + File.separator
          + "resources"
          + File.separator
          + "downloads";

  private static final long START_TIMESTAMP = 0L;

  private static final long END_TIMESTAMP = 15000L;

  private static final String SHOW_REGISTER_TASK_SQL = "SHOW FUNCTIONS;";

  private static final String DROP_SQL_FORMATTER = "DROP FUNCTION \"%s\";";

  private static final String CREATE_SQL_FORMATTER =
      "CREATE FUNCTION TRANSFORM \"%s\" FROM \"%s\" IN \"%s\";";

  private static final String COMMIT_SQL_FORMATTER = "COMMIT TRANSFORM JOB \"%s\";";

  private static final String SHOW_TIME_SERIES_SQL = "SHOW COLUMNS;";

  private static final String QUERY_SQL_1 = "SELECT s2 FROM us.d1 WHERE key >= 14800;";

  private static final String QUERY_SQL_2 = "SELECT s1, s2 FROM us.d1 WHERE key < 200;";

  private static final String QUERY_SQL_3 = "SELECT s1, s2 FROM us.d1 WHERE key < 10;";

  // Empty results are passed on as header-only batches: every receiver is still invoked and the
  // job finishes. batchSize is 50, so EMPTY_RESULT_MANY_ROWS_SQL is read as three batches.
  private static final String EMPTY_RESULT_NO_ROW_SQL =
      "SELECT s1 FROM us.d1 WHERE key >= 100000000;";

  private static final String EMPTY_RESULT_MANY_ROWS_SQL = "SELECT s1 FROM us.d1 WHERE key < 120;";

  private static final String EMPTY_RESULT_THREE_ROWS_SQL = "SELECT s1 FROM us.d1 WHERE key < 3;";

  private static final String S1_COLUMNS = GlobalConstant.KEY_NAME + " us.d1.s1";

  private static final Map<String, String> TASK_MAP = new HashMap<>();

  private static boolean dummyNoData = true;

  private static boolean needCompareResult = true;

  static {
    TASK_MAP.put(
        "RowSumTransformer", OUTPUT_DIR_PREFIX + File.separator + "transformer_row_sum.py");
    TASK_MAP.put(
        "AddOneTransformer", OUTPUT_DIR_PREFIX + File.separator + "transformer_add_one.py");
    TASK_MAP.put("SumTransformer", OUTPUT_DIR_PREFIX + File.separator + "transformer_sum.py");
    TASK_MAP.put("SleepTransformer", OUTPUT_DIR_PREFIX + File.separator + "transformer_sleep.py");
    TASK_MAP.put(
        "ToBytesTransformer", OUTPUT_DIR_PREFIX + File.separator + "transformer_to_bytes.py");
    TASK_MAP.put(
        "SumTransformerNoKey", OUTPUT_DIR_PREFIX + File.separator + "transformer_sum_no_key.py");
    TASK_MAP.put(
        "DropAllTransformer", OUTPUT_DIR_PREFIX + File.separator + "transformer_drop_all.py");
    TASK_MAP.put("CountTransformer", OUTPUT_DIR_PREFIX + File.separator + "transformer_count.py");
    TASK_MAP.put(
        "FillDefaultTransformer",
        OUTPUT_DIR_PREFIX + File.separator + "transformer_fill_default.py");
    TASK_MAP.put(
        "PositiveFilterTransformer",
        OUTPUT_DIR_PREFIX + File.separator + "transformer_positive_filter.py");
    TASK_MAP.put(
        "MarkEmptyTransformer", OUTPUT_DIR_PREFIX + File.separator + "transformer_mark_empty.py");
    TASK_MAP.put(
        "InvalidOutputTransformer",
        OUTPUT_DIR_PREFIX + File.separator + "transformer_invalid_output.py");
  }

  @BeforeClass
  public static void setUp() throws SessionException {
    ConfLoader conf = new ConfLoader(Controller.CONFIG_FILE);
    if (!SUPPORT_KEY.get(conf.getStorageType()) && conf.isScaling()) {
      needCompareResult = false;
    }
    session = new Session("127.0.0.1", 6888, "root", "root");
    session.openSession();
  }

  @AfterClass
  public static void tearDown() throws SessionException {
    dropAllTask();
    clearAllData(session);
    session.closeSession();
  }

  @Before
  public void insertData() {
    List<String> pathList =
        new ArrayList<String>() {
          {
            add("us.d1.s1");
            add("us.d1.s2");
            add("us.d1.s3");
            add("us.d1.s4");
          }
        };
    List<DataType> dataTypeList =
        new ArrayList<DataType>() {
          {
            add(DataType.LONG);
            add(DataType.LONG);
            add(DataType.BINARY);
            add(DataType.DOUBLE);
          }
        };
    List<Long> keyList = new ArrayList<>();
    List<List<Object>> valuesList = new ArrayList<>();
    int size = (int) (END_TIMESTAMP - START_TIMESTAMP);
    for (int i = 0; i < size; i++) {
      keyList.add(START_TIMESTAMP + i);
      valuesList.add(
          Arrays.asList(
              (long) i,
              (long) i + 1,
              ("\"" + RandomStringUtils.randomAlphanumeric(10) + "\"").getBytes(),
              (i + 0.1d)));
    }
    Controller.writeRowsData(
        session,
        pathList,
        keyList,
        dataTypeList,
        valuesList,
        new ArrayList<>(),
        InsertAPIType.Row,
        dummyNoData);
    dummyNoData = false;
    Controller.after(session);
  }

  @After
  public void clearData() {
    Controller.clearData(session);
  }

  private static void dropAllTask() throws SessionException {
    for (String task : TASK_MAP.keySet()) {
      dropTask(task);
    }
  }

  private static void dropTask(String task) throws SessionException {
    SessionExecuteSqlResult result = session.executeSql(SHOW_REGISTER_TASK_SQL);
    for (RegisterTaskInfo info : result.getRegisterTaskInfos()) {
      if (info.getName().equals(task)) {
        session.executeSql(String.format(DROP_SQL_FORMATTER, task));
      }
    }
  }

  private void registerTask(String task) throws SessionException {
    dropTask(task);
    session.executeSql(String.format(CREATE_SQL_FORMATTER, task, task, TASK_MAP.get(task)));
  }

  private void registerTask(String task, String className, String filename)
      throws SessionException {
    dropTask(task);
    session.executeSql(String.format(CREATE_SQL_FORMATTER, task, className, filename));
  }

  /**
   * verity job state instantly without waiting
   *
   * @param expectedState specified: check whether job is in this state; null: check all status
   */
  private void verifyJobState(long jobId, JobState expectedState) throws SessionException {
    LOGGER.info(
        "Querying job({})'s state(expected:{} )...",
        jobId,
        expectedState == null ? "Any" : expectedState);
    Map<JobState, List<Long>> jobStateListMap = session.showEligibleJob(null);
    for (Map.Entry<JobState, List<Long>> entry : jobStateListMap.entrySet()) {
      if (expectedState != null && entry.getKey() != expectedState) {
        // skip unwanted states
        continue;
      }
      for (Long jobId2 : entry.getValue()) {
        if (jobId == jobId2) {
          LOGGER.info("Query succeeded.");
          return;
        }
      }
    }
    JobState state = session.queryTransformJobStatus(jobId);
    // not found
    LOGGER.error(
        "Job({}) is not found in list of \"{}\" state. Current state: {}",
        jobId,
        expectedState == null ? "Any" : expectedState,
        state);
    fail();
  }

  /** will wait until job finishes/failed/closed and check whether finished */
  private void verifyJobFinishedBlocked(long jobId) throws SessionException, InterruptedException {
    JobState jobState = waitForJobEnd(jobId);

    if (!needCompareResult) {
      return;
    }
    assertEquals(JobState.JOB_FINISHED, jobState);

    List<Long> finishedJobIds =
        session.showEligibleJob(JobState.JOB_FINISHED).get(JobState.JOB_FINISHED);
    assertTrue(finishedJobIds.contains(jobId));
  }

  private JobState waitForJobEnd(long jobId) throws SessionException, InterruptedException {
    LOGGER.info("job is {}", jobId);
    JobState jobState = JobState.JOB_CREATED;
    int timeout = 60000; // 60s
    while (!jobState.equals(JobState.JOB_CLOSED)
        && !jobState.equals(JobState.JOB_FAILED)
        && !jobState.equals(JobState.JOB_FINISHED)
        && timeout > 0) {
      Thread.sleep(500);
      timeout -= 500;
      jobState = session.queryTransformJobStatus(jobId);
    }
    LOGGER.info("job {} state is {}", jobId, jobState.toString());
    if (timeout <= 0) {
      LOGGER.error("job is stuck, check IGinX server log...");
      fail();
    }
    return jobState;
  }

  private void cancelJob(long jobID) {
    try {
      JobState jobState;
      session.cancelTransformJob(jobID);
      jobState = session.queryTransformJobStatus(jobID);
      LOGGER.info("After cancellation, job {} state is {}", jobID, jobState.toString());
      assertEquals(JobState.JOB_CLOSED, jobState);

      List<Long> closedJobIds =
          session.showEligibleJob(JobState.JOB_CLOSED).get(JobState.JOB_CLOSED);
      assertTrue(closedJobIds.contains(jobID));
    } catch (SessionException e) {
      LOGGER.error("Failed to cancel job: {}", jobID, e);
      fail();
    }
  }

  @Test
  public void exportFileWithoutPermissionTest() {
    LOGGER.info("exportFileWithoutPermissionTest");

    List<String> sqlList = new ArrayList<>();
    sqlList.add(QUERY_SQL_2);

    TaskInfo sqlTask = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
    sqlTask.setSqlList(sqlList);

    List<TaskInfo> taskInfoList = new ArrayList<>();
    taskInfoList.add(sqlTask);

    try {
      String outputFileName = OUTPUT_DIR_PREFIX + File.separator + "output.denied";
      session.commitTransformJob(taskInfoList, ExportType.FILE, outputFileName);
      fail("Export file without permission should fail.");
    } catch (SessionException e) {
      assertEquals(RpcUtils.ACCESS_DENY.message, e.getMessage());
    }
  }

  @Test
  public void commitSingleSqlStatementTest() {
    LOGGER.info("commitSingleSqlStatementTest");
    List<TaskInfo> taskInfoList = new ArrayList<>();

    TaskInfo sqlTask = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
    sqlTask.setSqlList(Collections.singletonList(SHOW_TIME_SERIES_SQL));
    taskInfoList.add(sqlTask);

    try {
      long jobId = session.commitTransformJob(taskInfoList, ExportType.LOG, "");

      verifyJobFinishedBlocked(jobId);

      // additional test: cancel finished job
      redundantCancellationTest(jobId);
    } catch (SessionException | InterruptedException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    }
  }

  @Test
  public void commitSingleSqlStatementByYamlTest() {
    LOGGER.info("commitSingleSqlStatementByYamlTest");
    try {
      String yamlFileName = OUTPUT_DIR_PREFIX + File.separator + "TransformSingleSqlStatement.yaml";
      long jobId = session.commitTransformJob(String.format(COMMIT_SQL_FORMATTER, yamlFileName));
      verifyJobFinishedBlocked(jobId);
    } catch (SessionException | InterruptedException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    }
  }

  @Test
  public void commitScheduledYamlTestAfter10s() {
    LOGGER.info("commitScheduledYamlTest(after 10s)");
    String outputFileName = OUTPUT_DIR_PREFIX + File.separator + "export_file_after_10_s.txt";
    try {
      String yamlFileName = OUTPUT_DIR_PREFIX + File.separator + "TransformScheduledAfter10s.yaml";
      long jobId = session.commitTransformJob(String.format(COMMIT_SQL_FORMATTER, yamlFileName));

      Thread.sleep(3000L); // sleep 3s to delay insertion
      String insertSQL = "insert into scheduleData(key, %s) values(1, 2);";
      // add col0
      session.executeSql(String.format(insertSQL, "col0"));

      // job can be queried in all/idle jobs
      verifyJobState(jobId, null);
      verifyJobState(jobId, JobState.JOB_IDLE);

      verifyJobFinishedBlocked(jobId);
      // job will finish after 10 seconds

      // check whether new column is in job result
      fileResultContains(outputFileName, "col0");
    } catch (SessionException | InterruptedException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    } finally {
      try {
        assertTrue(Files.deleteIfExists(Paths.get(outputFileName)));
      } catch (IOException e) {
        LOGGER.error("Fail to delete result file: {}", outputFileName, e);
        fail();
      }
    }
  }

  @Test
  public void commitScheduledYamlTestEvery10sAndCancel() {
    LOGGER.info("commitScheduledYamlTest(every 10s) and cancel");
    String outputFileName = OUTPUT_DIR_PREFIX + File.separator + "export_file_every_10_s.txt";
    try {
      String insertSQL = "insert into scheduleData(key, %s) values(1, 2);";
      String yamlFileName = OUTPUT_DIR_PREFIX + File.separator + "TransformScheduledEvery10s.yaml";
      // add col0
      session.executeSql(String.format(insertSQL, "col0"));
      long jobId = session.commitTransformJob(String.format(COMMIT_SQL_FORMATTER, yamlFileName));
      try {

        Thread.sleep(3000L); // sleep 3s to make sure first try is triggered.
        LOGGER.info("Verifying 0th try...");
        fileResultContains(outputFileName, "col0");

        // add col1, col2 and verify res are changed
        for (int i = 1; i < 3; i++) {
          session.executeSql(String.format(insertSQL, "col" + i));
          // job can be queried in all/idle jobs
          verifyJobState(jobId, null);
          verifyJobState(jobId, JobState.JOB_IDLE);
          Thread.sleep(10000L); // sleep 10s to make sure next try is triggered.
          LOGGER.info("Verifying " + i + "th try...");
          fileResultContains(outputFileName, "col" + i);
        }
      } finally {
        cancelJob(jobId);
        assertTrue(Files.deleteIfExists(Paths.get(outputFileName)));

        // additional test: cancel closed job
        redundantCancellationTest(jobId);
      }
    } catch (SessionException | InterruptedException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    } catch (IOException e) {
      LOGGER.error("Fail to delete result file: {}", outputFileName, e);
      fail();
    }
  }

  @Test
  public void commitScheduledBatchTransformTest() {
    verifyScheduledTransformResults(
        "scheduled_stream_to_batch",
        Arrays.asList(
            sqlTransformTask(QUERY_SQL_3),
            pythonTransformTask("AddOneTransformer", DataFlowType.STREAM),
            pythonTransformTask("SumTransformer", DataFlowType.BATCH)),
        "55,55,65",
        false);
  }

  @Test
  public void commitScheduledBatchWriterResetTest() {
    // Unlike SumTransformer, applying AddOneTransformer again changes the result.
    // Reusing the previous PemjaWriter would produce 2,2,3 on the second execution.
    verifyScheduledTransformResults(
        "scheduled_batch_writer_reset",
        Arrays.asList(
            sqlTransformTask("SELECT s1, s2 FROM us.d1 WHERE key < 1;"),
            pythonTransformTask("AddOneTransformer", DataFlowType.BATCH)),
        "1,1,2",
        false);
  }

  @Test
  public void commitScheduledConsecutiveBatchTransformTest() {
    // The second batch must clear the CollectionWriter owned by the first batch.
    verifyScheduledTransformResults(
        "scheduled_batch_to_batch",
        Arrays.asList(
            sqlTransformTask(QUERY_SQL_3),
            pythonTransformTask("SumTransformer", DataFlowType.BATCH),
            pythonTransformTask("AddOneTransformer", DataFlowType.BATCH)),
        "46,46,56",
        false);
  }

  @Test
  public void commitScheduledBatchToStreamTransformTest() {
    verifyScheduledTransformResults(
        "scheduled_batch_to_stream",
        Arrays.asList(
            sqlTransformTask(QUERY_SQL_3),
            pythonTransformTask("SumTransformer", DataFlowType.BATCH),
            pythonTransformTask("AddOneTransformer", DataFlowType.STREAM)),
        "46,46,56",
        false);
  }

  @Test
  public void commitScheduledStreamTransformTest() {
    verifyScheduledTransformResults(
        "scheduled_stream_to_stream",
        Arrays.asList(
            sqlTransformTask("SELECT s1, s2 FROM us.d1 WHERE key < 1;"),
            pythonTransformTask("AddOneTransformer", DataFlowType.STREAM),
            pythonTransformTask("AddOneTransformer", DataFlowType.STREAM)),
        "2,2,3",
        false);
  }

  @Test
  public void commitScheduledBatchTemporaryTableTransformTest() {
    TaskInfo sumTask = pythonTransformTask("SumTransformer", DataFlowType.BATCH);
    sumTask.setOutputPrefix("scheduledbatchsum");
    verifyScheduledTransformResults(
        "scheduled_batch_to_sql",
        Arrays.asList(
            sqlTransformTask(QUERY_SQL_3),
            pythonTransformTask("AddOneTransformer", DataFlowType.STREAM),
            sumTask,
            sqlTransformTask("SELECT * FROM scheduledbatchsum;")),
        "55,55,65",
        true);
  }

  @Test
  public void commitBatchTransformWithTemporaryTableTest() {
    LOGGER.info("commitBatchTransformWithTemporaryTableTest");
    String outputFileName =
        OUTPUT_DIR_PREFIX
            + File.separator
            + "export_file_batch_python_job_with_temporary_table.txt";
    try {
      registerTask("AddOneTransformer");
      registerTask("SumTransformer");

      TaskInfo sqlTask = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
      sqlTask.setSqlList(Collections.singletonList(QUERY_SQL_3));
      TaskInfo addOneTask = new TaskInfo(TaskType.PYTHON, DataFlowType.STREAM);
      addOneTask.setPyTaskName("AddOneTransformer");
      TaskInfo sumTask = new TaskInfo(TaskType.PYTHON, DataFlowType.BATCH);
      sumTask.setPyTaskName("SumTransformer");
      sumTask.setOutputPrefix("batchsum");
      TaskInfo temporaryTableSqlTask = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
      temporaryTableSqlTask.setSqlList(Collections.singletonList("SELECT * FROM batchsum;"));

      long jobId =
          session.commitTransformJob(
              Arrays.asList(sqlTask, addOneTask, sumTask, temporaryTableSqlTask),
              ExportType.FILE,
              outputFileName);
      verifyJobFinishedBlocked(jobId);
      if (needCompareResult) {
        List<String> lines = Files.readAllLines(Paths.get(outputFileName));
        assertEquals(2, lines.size());
        String[] values = lines.get(1).split(",", -1);
        assertEquals(4, values.length);
        Long.parseLong(values[0]);
        assertEquals("55", values[1]);
        assertEquals("55", values[2]);
        assertEquals("65", values[3]);
      }
    } catch (SessionException | InterruptedException | IOException e) {
      LOGGER.error("Transform: execute fail. Caused by:", e);
      fail();
    } finally {
      try {
        Files.deleteIfExists(Paths.get(outputFileName));
      } catch (IOException e) {
        LOGGER.warn("Fail to delete result file: {}", outputFileName, e);
      }
    }
  }

  @Test
  public void emptySqlResultToBatchTest() {
    List<String> lines =
        runEmptyResultTransform(
            "sql_to_batch",
            sqlTransformTask(EMPTY_RESULT_NO_ROW_SQL),
            pythonTransformTask("CountTransformer", DataFlowType.BATCH));
    assertEquals(countLines(S1_COLUMNS, 1), lines);
  }

  @Test
  public void emptySqlResultToStreamTest() {
    List<String> lines =
        runEmptyResultTransform(
            "sql_to_stream",
            sqlTransformTask(EMPTY_RESULT_NO_ROW_SQL),
            pythonTransformTask("CountTransformer", DataFlowType.STREAM));
    assertEquals(countLines(S1_COLUMNS, 1), lines);
  }

  @Test
  public void emptyBatchResultToSqlTest() {
    TaskInfo dropAll = pythonTransformTask("DropAllTransformer", DataFlowType.BATCH);
    dropAll.setOutputPrefix("emptybatchout");
    TaskInfo sqlTask = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
    sqlTask.setSqlList(Collections.singletonList("SELECT * FROM emptybatchout;"));
    List<String> lines =
        runEmptyResultTransform(
            "batch_to_sql",
            sqlTransformTask(EMPTY_RESULT_THREE_ROWS_SQL),
            dropAll,
            sqlTask,
            pythonTransformTask("CountTransformer", DataFlowType.STREAM));
    // no row is written to the temporary path, so the query only returns an empty key column
    assertEquals(countLines(GlobalConstant.KEY_NAME, 1), lines);
  }

  @Test
  public void emptyBatchResultToBatchTest() {
    List<String> lines =
        runEmptyResultTransform(
            "batch_to_batch",
            sqlTransformTask(EMPTY_RESULT_MANY_ROWS_SQL),
            pythonTransformTask("DropAllTransformer", DataFlowType.BATCH),
            pythonTransformTask("CountTransformer", DataFlowType.BATCH));
    assertEquals(countLines(S1_COLUMNS, 1), lines);
  }

  @Test
  public void emptyBatchResultToStreamTest() {
    List<String> lines =
        runEmptyResultTransform(
            "batch_to_stream",
            sqlTransformTask(EMPTY_RESULT_MANY_ROWS_SQL),
            pythonTransformTask("DropAllTransformer", DataFlowType.BATCH),
            pythonTransformTask("CountTransformer", DataFlowType.STREAM));
    assertEquals(countLines(S1_COLUMNS, 1), lines);
  }

  @Test
  public void emptyStreamResultToSqlTest() {
    TaskInfo dropAll = pythonTransformTask("DropAllTransformer", DataFlowType.STREAM);
    dropAll.setOutputPrefix("emptystreamout");
    TaskInfo sqlTask = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
    sqlTask.setSqlList(Collections.singletonList("SELECT * FROM emptystreamout;"));
    List<String> lines =
        runEmptyResultTransform(
            "stream_to_sql",
            sqlTransformTask(EMPTY_RESULT_MANY_ROWS_SQL),
            dropAll,
            sqlTask,
            pythonTransformTask("CountTransformer", DataFlowType.STREAM));
    // no row is written to the temporary path, so the query only returns an empty key column
    assertEquals(countLines(GlobalConstant.KEY_NAME, 1), lines);
  }

  @Test
  public void emptyStreamResultToBatchTest() {
    // three empty outputs are merged into one empty table, so the batch task runs once
    List<String> lines =
        runEmptyResultTransform(
            "stream_to_batch",
            sqlTransformTask(EMPTY_RESULT_MANY_ROWS_SQL),
            pythonTransformTask("DropAllTransformer", DataFlowType.STREAM),
            pythonTransformTask("CountTransformer", DataFlowType.BATCH));
    assertEquals(countLines(S1_COLUMNS, 1), lines);
  }

  @Test
  public void emptyStreamResultToStreamTest() {
    // each of the three empty outputs triggers one call of the downstream stream task
    List<String> lines =
        runEmptyResultTransform(
            "stream_to_stream",
            sqlTransformTask(EMPTY_RESULT_MANY_ROWS_SQL),
            pythonTransformTask("DropAllTransformer", DataFlowType.STREAM),
            pythonTransformTask("CountTransformer", DataFlowType.STREAM));
    assertEquals(countLines(S1_COLUMNS, 3), lines);
  }

  @Test
  public void emptyAggregateResultTest() {
    // an aggregation over no data has no column at all and is passed on as an empty key-only table
    List<String> lines =
        runEmptyResultTransform(
            "aggregate",
            sqlTransformTask("SELECT avg(s1) FROM us.d1 WHERE key >= 100000000;"),
            pythonTransformTask("CountTransformer", DataFlowType.STREAM));
    assertEquals(countLines(GlobalConstant.KEY_NAME, 1), lines);
  }

  @Test
  public void emptyResultThroughAllTransitionsTest() {
    // Every legal transition is entered with empty input:
    //   SQL -> BATCH -> STREAM -> SQL -> BATCH -> SQL -> STREAM -> STREAM -> BATCH -> BATCH(fill)
    //   -> STREAM(filter)
    // MarkEmptyTransformer fails on non-empty input and appends a numbered column to the header.
    // An empty result writes nothing to the temporary path, so the SQL task after it only gets an
    // empty key column and only the marks of the last segment remain.
    // The tail is the example of the design: the batch fills a default row, the stream filters it.
    TaskInfo streamToSql = pythonTransformTask("MarkEmptyTransformer", DataFlowType.STREAM);
    streamToSql.setOutputPrefix("allstreamout");
    TaskInfo batchToSql = pythonTransformTask("MarkEmptyTransformer", DataFlowType.BATCH);
    batchToSql.setOutputPrefix("allbatchout");
    TaskInfo lastSql = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
    lastSql.setSqlList(Collections.singletonList("SELECT * FROM allbatchout;"));
    List<String> lines =
        runEmptyResultTransform(
            "all_transitions",
            sqlTransformTask(EMPTY_RESULT_NO_ROW_SQL),
            pythonTransformTask("MarkEmptyTransformer", DataFlowType.BATCH),
            streamToSql,
            sqlTransformTask("SELECT * FROM allstreamout;"),
            batchToSql,
            lastSql,
            pythonTransformTask("MarkEmptyTransformer", DataFlowType.STREAM),
            pythonTransformTask("MarkEmptyTransformer", DataFlowType.STREAM),
            pythonTransformTask("MarkEmptyTransformer", DataFlowType.BATCH),
            pythonTransformTask("FillDefaultTransformer", DataFlowType.BATCH),
            pythonTransformTask("PositiveFilterTransformer", DataFlowType.STREAM));
    assertEquals(Collections.singletonList(GlobalConstant.KEY_NAME + ",mark0,mark1,mark2"), lines);
  }

  @Test
  public void invalidPythonOutputFailsJobTest() {
    // the transformer returns [], which has no header
    try {
      registerTask("InvalidOutputTransformer");
      long jobId =
          session.commitTransformJob(
              Arrays.asList(
                  sqlTransformTask(EMPTY_RESULT_THREE_ROWS_SQL),
                  pythonTransformTask("InvalidOutputTransformer", DataFlowType.STREAM)),
              ExportType.LOG,
              "");
      assertEquals(JobState.JOB_FAILED, waitForJobEnd(jobId));
    } catch (SessionException | InterruptedException e) {
      LOGGER.error("Invalid python output test failed", e);
      fail(e.toString());
    }
  }

  @Test
  public void emptySqlResultToFinalOutputTest() {
    verifyEmptyFinalOutputs("sql_to_final", sqlTransformTask(EMPTY_RESULT_NO_ROW_SQL));
  }

  @Test
  public void emptyBatchResultToFinalOutputTest() {
    verifyEmptyFinalOutputs(
        "batch_to_final",
        sqlTransformTask(EMPTY_RESULT_THREE_ROWS_SQL),
        pythonTransformTask("DropAllTransformer", DataFlowType.BATCH));
  }

  @Test
  public void emptyStreamResultToFinalOutputTest() {
    // three empty outputs still leave a single header in the file
    verifyEmptyFinalOutputs(
        "stream_to_final",
        sqlTransformTask(EMPTY_RESULT_MANY_ROWS_SQL),
        pythonTransformTask("DropAllTransformer", DataFlowType.STREAM));
  }

  /** Lines exported by CountTransformer: the row count and the columns it received, per call. */
  private static List<String> countLines(String columns, int calls) {
    List<String> lines = new ArrayList<>();
    lines.add("count,columns");
    for (int i = 0; i < calls; i++) {
      lines.add("0," + columns);
    }
    return lines;
  }

  /** The file keeps only the header, the log export finishes, IGinX receives no row. */
  private void verifyEmptyFinalOutputs(String name, TaskInfo... tasks) {
    List<String> lines = runEmptyResultTransform(name, ExportType.FILE, tasks);
    assertEquals(Collections.singletonList(GlobalConstant.KEY_NAME + ",us.d1.s1"), lines);

    runEmptyResultTransform(name, ExportType.LOG, tasks);

    runEmptyResultTransform(name, ExportType.IGINX, tasks);
    try {
      SessionExecuteSqlResult result = session.executeSql("SELECT * FROM transform;");
      assertTrue("IGinX export should insert no row", result.getValues().isEmpty());
    } catch (SessionException e) {
      LOGGER.error("Fail to query exported result: {}", name, e);
      fail(e.toString());
    }
  }

  private List<String> runEmptyResultTransform(String name, TaskInfo... tasks) {
    return runEmptyResultTransform(name, ExportType.FILE, tasks);
  }

  /** Runs the job once and returns all lines of the exported file, or nothing for other exports. */
  private List<String> runEmptyResultTransform(
      String name, ExportType exportType, TaskInfo... tasks) {
    Assume.assumeTrue(
        "This storage configuration does not support deterministic key comparisons",
        needCompareResult);
    Path outputFile = Paths.get(OUTPUT_DIR_PREFIX, "export_file_empty_" + name + ".txt");
    try {
      Files.deleteIfExists(outputFile);
      for (String task :
          Arrays.asList(
              "DropAllTransformer",
              "CountTransformer",
              "MarkEmptyTransformer",
              "FillDefaultTransformer",
              "PositiveFilterTransformer")) {
        registerTask(task);
      }
      long jobId =
          session.commitTransformJob(
              Arrays.asList(tasks),
              exportType,
              exportType == ExportType.FILE ? outputFile.toString() : "");
      verifyJobFinishedBlocked(jobId);
      return exportType == ExportType.FILE
          ? Files.readAllLines(outputFile)
          : Collections.emptyList();
    } catch (SessionException | InterruptedException | IOException e) {
      LOGGER.error("Empty result transform failed: {} ({})", name, exportType, e);
      fail(e.toString());
      return Collections.emptyList();
    } finally {
      try {
        Files.deleteIfExists(outputFile);
      } catch (IOException e) {
        LOGGER.warn("Fail to delete result file: {}", outputFile, e);
      }
    }
  }

  @Test
  public void commitStopOnFailureTest() {
    LOGGER.info("commitStopOnFailureTest");
    try {
      dropAllTask();
      List<TaskInfo> taskInfoList = new ArrayList<>();

      TaskInfo sqlTask = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
      sqlTask.setSqlList(Collections.singletonList("SELECT s1, s2 FROM us.d1 WHERE key < 10;"));

      TaskInfo pyTask = new TaskInfo(TaskType.PYTHON, DataFlowType.STREAM);
      pyTask.setPyTaskName("RowSumTransformer"); // not registered, job should fail

      taskInfoList.add(sqlTask);
      taskInfoList.add(pyTask);

      String schedule = "every 10 second";
      long jobId = session.commitTransformJob(taskInfoList, ExportType.LOG, "", schedule);

      Thread.sleep(5000); // triggered
      verifyJobState(jobId, JobState.JOB_FAILED); // verify failed
    } catch (SessionException | InterruptedException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
    }
  }

  @Test
  public void commitContinueOnFailureTest() {
    LOGGER.info("commitContinueOnFailureTest");
    try {
      dropAllTask();
      List<TaskInfo> taskInfoList = new ArrayList<>();

      TaskInfo sqlTask = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
      sqlTask.setSqlList(Collections.singletonList("SELECT s1, s2 FROM us.d1 WHERE key < 10;"));

      TaskInfo pyTask = new TaskInfo(TaskType.PYTHON, DataFlowType.STREAM);
      pyTask.setPyTaskName("RowSumTransformer"); // at 1st try, udf is not registered.

      taskInfoList.add(sqlTask);
      taskInfoList.add(pyTask);

      String schedule = "every 20 second";

      String outputFileName =
          OUTPUT_DIR_PREFIX + File.separator + "export_file_continue_on_failure.txt";
      long jobId =
          session.commitTransformJob(
              taskInfoList, ExportType.FILE, outputFileName, schedule, false);

      try {
        testContinueOnFailure(jobId, outputFileName);
      } finally {
        cancelJob(jobId);
      }
    } catch (SessionException | InterruptedException | IOException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    }
  }

  @Test
  public void commitContinueOnFailureByYamlTest() {
    // same step as commitContinueOnFailureTest but by yaml
    LOGGER.info("commitContinueOnFailureByYamlTest");
    try {
      dropAllTask();
      String yamlFileName =
          OUTPUT_DIR_PREFIX + File.separator + "TransformScheduledEvery10sWrong.yaml";
      long jobId = session.commitTransformJob(String.format(COMMIT_SQL_FORMATTER, yamlFileName));
      String outputFileName =
          OUTPUT_DIR_PREFIX + File.separator + "export_file_continue_on_failure.txt";
      try {
        testContinueOnFailure(jobId, outputFileName);
      } finally {
        cancelJob(jobId);
      }
    } catch (SessionException | InterruptedException | IOException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    }
  }

  private void testContinueOnFailure(long jobId, String outputFileName)
      throws InterruptedException, SessionException, IOException {
    Thread.sleep(13000L); // wait for 1st try to fail
    verifyJobState(jobId, null);
    verifyJobState(jobId, JobState.JOB_PARTIALLY_FAILED);

    // register udf before 2nd try
    String task = "RowSumTransformer";
    registerTask(task);

    Thread.sleep(20000L);
    verifySinglePythonJob(outputFileName, 10); // verify 2nd try result
  }

  @Ignore // this test takes too much time(> 1 minute) because the smallest time unit in cron is
  // minute. This test has been tested locally before committed
  @Test
  public void commitScheduledYamlTestByCronAndCancel() {
    LOGGER.info("commitScheduledYamlTest(every 1 minute by cron) and cancel");
    String outputFileName =
        OUTPUT_DIR_PREFIX + File.separator + "export_file_every_1_minute_cron.txt";
    try {
      String insertSQL = "insert into scheduleData(key, %s) values(1, 2);";
      String yamlFileName = OUTPUT_DIR_PREFIX + File.separator + "TransformScheduledCron.yaml";
      long jobId = session.commitTransformJob(String.format(COMMIT_SQL_FORMATTER, yamlFileName));
      try {
        // add col0
        session.executeSql(String.format(insertSQL, "col0"));
        Thread.sleep(62000L); // sleep 62s to make sure next try is triggered.
        LOGGER.info("Verifying 0th try...");
        fileResultContains(outputFileName, "col0");
      } finally {
        cancelJob(jobId);
        assertTrue(Files.deleteIfExists(Paths.get(outputFileName)));
      }
    } catch (SessionException | InterruptedException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    } catch (IOException e) {
      LOGGER.error("Fail to delete result file: {}", outputFileName, e);
      fail();
    }
  }

  @Test
  public void cancelOneScheduledJobDoesNotStopOtherScheduledJobsTest() {
    LOGGER.info("cancelOneScheduledJobDoesNotStopOtherScheduledJobsTest");
    String firstOutput =
        OUTPUT_DIR_PREFIX + File.separator + "export_file_cancel_isolation_first.txt";
    String secondOutput =
        OUTPUT_DIR_PREFIX + File.separator + "export_file_cancel_isolation_second.txt";
    long firstJobId = -1;
    long secondJobId = -1;
    boolean firstJobCancelled = false;
    boolean testPassed = false;
    try {
      Files.deleteIfExists(Paths.get(firstOutput));
      Files.deleteIfExists(Paths.get(secondOutput));

      List<TaskInfo> taskInfoList = new ArrayList<>();
      TaskInfo sqlTask = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
      // VectorDB cannot push down "key = 0"
      sqlTask.setSqlList(Collections.singletonList("SELECT s1 FROM us.d1 WHERE key < 1;"));
      taskInfoList.add(sqlTask);

      firstJobId =
          session.commitTransformJob(taskInfoList, ExportType.FILE, firstOutput, "every 3 second");
      secondJobId =
          session.commitTransformJob(taskInfoList, ExportType.FILE, secondOutput, "every 3 second");

      // header + at least one data row
      waitForFileLineCountAtLeast(firstOutput, 2, 30000L);
      waitForFileLineCountAtLeast(secondOutput, 2, 30000L);

      // An execution fired while the job is being cancelled overwrites the CLOSED state, so
      // cancel right after an execution has written its output, far from the next trigger.
      waitForFileLineCountAtLeast(firstOutput, countFileLines(firstOutput) + 1, 30000L);
      cancelJob(firstJobId);
      firstJobCancelled = true;

      long firstJobLineCount = countFileLines(firstOutput);
      long secondJobLineCount = countFileLines(secondOutput);
      // let the remaining job run several more times before checking the cancelled one
      waitForFileLineCountAtLeast(secondOutput, secondJobLineCount + 3, 30000L);
      assertEquals(firstJobLineCount, countFileLines(firstOutput));
      testPassed = true;
    } catch (SessionException | IOException | InterruptedException e) {
      LOGGER.error("Transform: execute fail. Caused by:", e);
      fail();
    } finally {
      if (firstJobId > 0 && !firstJobCancelled) {
        cancelJob(firstJobId);
      }
      if (secondJobId > 0) {
        cancelJob(secondJobId);
      }
      // keep the output files of a failed run for investigation
      if (testPassed) {
        for (String output : Arrays.asList(firstOutput, secondOutput)) {
          try {
            Files.deleteIfExists(Paths.get(output));
          } catch (IOException e) {
            LOGGER.warn("Fail to delete result file: {}", output, e);
          }
        }
      }
    }
  }

  private long countFileLines(String filename) throws IOException {
    Path path = Paths.get(filename);
    if (!Files.exists(path)) {
      return 0;
    }
    try (Stream<String> lines = Files.lines(path)) {
      return lines.count();
    }
  }

  private void waitForFileLineCountAtLeast(String filename, long minLineCount, long timeoutMs)
      throws IOException, InterruptedException {
    long deadline = System.currentTimeMillis() + timeoutMs;
    long lineCount = countFileLines(filename);
    while (lineCount < minLineCount && System.currentTimeMillis() < deadline) {
      Thread.sleep(200L);
      lineCount = countFileLines(filename);
    }
    assertTrue(
        String.format(
            "Expected at least %d lines in %s, got %d.", minLineCount, filename, lineCount),
        lineCount >= minLineCount);
  }

  @Ignore // the time system on github action is somehow bugged, thus it cannot be tested in action
  // It has passed local test
  @Test
  public void commitScheduledYamlTestAt10sFromNow() {
    LOGGER.info("commitScheduledYamlTest(at 10s from now)");
    String outputFileName = OUTPUT_DIR_PREFIX + File.separator + "export_file_at_10_s.txt";
    try {
      String insertSQL = "insert into scheduleData(key, %s) values(1, 2);";
      String yamlFileName =
          OUTPUT_DIR_PREFIX + File.separator + "TransformScheduledAt10sFromNow.yaml";

      LocalDateTime tenSecondsLater = LocalDateTime.now().plusSeconds(10);
      String formattedDateTime =
          tenSecondsLater.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
      appendFile(new File(yamlFileName), "\nschedule: \"at '" + formattedDateTime + "'\"");

      long jobId = session.commitTransformJob(String.format(COMMIT_SQL_FORMATTER, yamlFileName));
      Thread.sleep(2000L); // add new data after 2s, before job is triggered.
      // add col0
      session.executeSql(String.format(insertSQL, "col0"));

      Thread.sleep(8000L); // verify result after 10s
      fileResultContains(outputFileName, "col0");

      verifyJobFinishedBlocked(jobId);
    } catch (SessionException | InterruptedException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    } catch (IOException e) {
      LOGGER.error("Fail to add schedule line in yaml", e);
      fail();
    }
  }

  @Test
  public void commitMultipleSqlStatementsTest() {
    LOGGER.info("commitMultipleSqlStatementsTest");
    List<TaskInfo> taskInfoList = new ArrayList<>();

    TaskInfo sqlTask = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
    List<String> sqlList = new ArrayList<>();
    String insertStrPrefix = "INSERT INTO us.d1 (key, s2) values ";
    StringBuilder builder = new StringBuilder(insertStrPrefix);
    for (int i = 0; i < 100; i++) {
      builder.append("(");
      builder.append(END_TIMESTAMP + i).append(", ");
      builder.append(END_TIMESTAMP + i + 1);
      builder.append(")");
    }
    builder.append(";");
    sqlList.add(builder.toString());
    sqlList.add(QUERY_SQL_1);
    sqlTask.setSqlList(sqlList);
    taskInfoList.add(sqlTask);

    try {
      String outputFileName =
          OUTPUT_DIR_PREFIX + File.separator + "export_file_multiple_sql_statements.txt";
      long jobId = session.commitTransformJob(taskInfoList, ExportType.FILE, outputFileName);

      verifyJobFinishedBlocked(jobId);
      verifyMultipleSqlStatements(outputFileName);
    } catch (SessionException | InterruptedException | IOException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    }
  }

  @Test
  public void commitMultipleSqlStatementsByYamlTest() {
    LOGGER.info("commitMultipleSqlStatementsByYamlTest");
    try {
      String yamlFileName =
          OUTPUT_DIR_PREFIX + File.separator + "TransformMultipleSqlStatements.yaml";
      String outputFileName =
          OUTPUT_DIR_PREFIX + File.separator + "export_file_multiple_sql_statements_by_yaml.txt";
      long jobId = session.commitTransformJob(String.format(COMMIT_SQL_FORMATTER, yamlFileName));

      verifyJobFinishedBlocked(jobId);
      verifyMultipleSqlStatements(outputFileName);
    } catch (SessionException | InterruptedException | IOException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    }
  }

  private void verifyMultipleSqlStatements(String outputFileName) throws IOException {
    try {
      BufferedReader reader = new BufferedReader(new FileReader(outputFileName));
      String line = reader.readLine();
      String[] parts = line.split(",");

      if (!needCompareResult) {
        return;
      }
      assertEquals(GlobalConstant.KEY_NAME, parts[0]);
      assertEquals("us.d1.s2", parts[1]);

      int index = 0;
      while ((line = reader.readLine()) != null) {
        parts = line.split(",");
        assertEquals(14800 + index, Long.parseLong(parts[0]));
        assertEquals(14800 + index + 1, Long.parseLong(parts[1]));
        index++;
      }
      reader.close();

      assertEquals(300, index);
      assertTrue(Files.deleteIfExists(Paths.get(outputFileName)));
    } catch (IOException e) {
      throw e;
    } catch (Exception e) {
      final Path path = Paths.get(outputFileName);
      String content = new String(Files.readAllBytes(path));
      LOGGER.error("verifyMultipleSqlStatements failed, file content: \n{}\n", content, e);
      throw e;
    }
  }

  @Test
  public void commitSinglePythonJobTest() {
    LOGGER.info("commitSinglePythonJobTest");
    try {
      String task = "RowSumTransformer";
      registerTask(task);

      List<TaskInfo> taskInfoList = new ArrayList<>();

      TaskInfo sqlTask = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
      sqlTask.setSqlList(Collections.singletonList(QUERY_SQL_2));

      TaskInfo pyTask = new TaskInfo(TaskType.PYTHON, DataFlowType.STREAM);
      pyTask.setPyTaskName("RowSumTransformer");

      taskInfoList.add(sqlTask);
      taskInfoList.add(pyTask);

      String outputFileName =
          OUTPUT_DIR_PREFIX + File.separator + "export_file_single_python_job.txt";
      long jobId = session.commitTransformJob(taskInfoList, ExportType.FILE, outputFileName);

      verifyJobFinishedBlocked(jobId);
      verifySinglePythonJob(outputFileName, 200);
    } catch (SessionException | InterruptedException | IOException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    }
  }

  @Test
  public void commitAndUpdateUDFTest() {
    LOGGER.info("commitAndUpdateUDFTest");
    try {
      dropAllTask();
      // at first, increase() will add 1
      String task = "increase",
          className = "AddOneTransformer",
          filename = OUTPUT_DIR_PREFIX + File.separator + "transformer_add_one.py";
      registerTask(task, className, filename);

      List<TaskInfo> taskInfoList = new ArrayList<>();

      TaskInfo sqlTask = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
      sqlTask.setSqlList(Collections.singletonList(QUERY_SQL_3));

      TaskInfo pyTask = new TaskInfo(TaskType.PYTHON, DataFlowType.STREAM);
      pyTask.setPyTaskName("increase");

      taskInfoList.add(sqlTask);
      taskInfoList.add(pyTask);

      String schedule = "every 20 second";

      long jobId = session.commitTransformJob(taskInfoList, ExportType.IGINX, "", schedule);
      // make the script add 2 now
      alterPythonScriptWithReplace(filename, "+ 1", "+ 2");
      try {
        Thread.sleep(13000); // sleep 13s for 1st execution to complete.
        SessionExecuteSqlResult queryResult1 = session.executeSql("SELECT * FROM transform;");

        // then, increase() will add 2
        registerTask(task, className, filename);

        Thread.sleep(20000); // sleep 20s for 2nd execution to complete.
        SessionExecuteSqlResult queryResult2 = session.executeSql("SELECT * FROM transform;");
        // 2nd result will be appended from 11th line

        verifyIncreaseResult(queryResult1, 1, 0, 10);
        verifyIncreaseResult(queryResult2, 2, 10, 10);
      } finally {
        session.cancelTransformJob(jobId);
        alterPythonScriptWithReplace(filename, "+ 2", "+ 1");
        dropTask("increase");
      }
    } catch (SessionException | InterruptedException | IOException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    }
  }

  private void verifyIncreaseResult(
      SessionExecuteSqlResult queryResult, int increment, int offset, int lineCount) {
    queryResult.print(false, "");
    int timeIndex = queryResult.getPaths().indexOf("transform.key");
    int s1Index = queryResult.getPaths().indexOf("transform.us.d1.s1");
    int s2Index = queryResult.getPaths().indexOf("transform.us.d1.s2");
    if (needCompareResult) {
      assertNotEquals(-1, timeIndex);
      assertNotEquals(-1, s1Index);
      assertNotEquals(-1, s2Index);
    }
    long index = 0;
    for (int i = offset; i < queryResult.getValues().size(); i++) {
      List<Object> row = queryResult.getValues().get(i);
      assertEquals(index + increment, row.get(timeIndex));
      assertEquals(index + increment, row.get(s1Index));
      assertEquals(index + increment + 1, row.get(s2Index));
      index++;
    }
    assertEquals(lineCount, index);
  }

  // have to modify file content because UDF script name is usually not allowed to change
  private void alterPythonScriptWithReplace(String filePath, String oldStr, String newStr)
      throws IOException {
    final Path path = Paths.get(filePath);
    String content = new String(Files.readAllBytes(path));
    content = content.replace(oldStr, newStr);
    Files.write(path, content.getBytes());
  }

  @Test
  public void commitSinglePythonJobByYamlTest() {
    LOGGER.info("commitSinglePythonJobByYamlTest");
    try {
      String task = "RowSumTransformer";
      registerTask(task);

      String yamlFileName = OUTPUT_DIR_PREFIX + File.separator + "TransformSinglePythonJob.yaml";
      String outputFileName =
          OUTPUT_DIR_PREFIX + File.separator + "export_file_single_python_job_by_yaml.txt";
      long jobId = session.commitTransformJob(String.format(COMMIT_SQL_FORMATTER, yamlFileName));

      verifyJobFinishedBlocked(jobId);
      verifySinglePythonJob(outputFileName, 200);
    } catch (SessionException | InterruptedException | IOException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    }
  }

  private void verifySinglePythonJob(String outputFileName, int expectedLineCount)
      throws IOException {
    BufferedReader reader = new BufferedReader(new FileReader(outputFileName));
    String line = reader.readLine();
    String[] parts = line.split(",");

    if (!needCompareResult) {
      return;
    }
    assertEquals(GlobalConstant.KEY_NAME, parts[0]);
    assertEquals("sum", parts[1]);

    int index = 0;
    while ((line = reader.readLine()) != null) {
      parts = line.split(",");
      assertEquals(index, Long.parseLong(parts[0]));
      assertEquals(index + index + 1, Long.parseLong(parts[1]));
      index++;
    }
    reader.close();

    assertEquals(expectedLineCount, index);
    assertTrue(Files.deleteIfExists(Paths.get(outputFileName)));
  }

  @Test
  public void commitMultiplePythonJobsTest() {
    LOGGER.info("commitMultiplePythonJobsTest");
    try {
      String[] taskList = {"RowSumTransformer", "AddOneTransformer"};
      for (String task : taskList) {
        registerTask(task);
      }

      List<TaskInfo> taskInfoList = new ArrayList<>();

      TaskInfo sqlTask = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
      sqlTask.setSqlList(Collections.singletonList(QUERY_SQL_2));

      TaskInfo addOnePyTask = new TaskInfo(TaskType.PYTHON, DataFlowType.STREAM);
      addOnePyTask.setPyTaskName("AddOneTransformer");

      TaskInfo rowSumPyTask = new TaskInfo(TaskType.PYTHON, DataFlowType.STREAM);
      rowSumPyTask.setPyTaskName("RowSumTransformer");

      taskInfoList.add(sqlTask);
      taskInfoList.add(addOnePyTask);
      taskInfoList.add(rowSumPyTask);

      String outputFileName =
          OUTPUT_DIR_PREFIX + File.separator + "export_file_multiple_python_jobs.txt";
      long jobId = session.commitTransformJob(taskInfoList, ExportType.FILE, outputFileName);

      verifyJobFinishedBlocked(jobId);
      verifyMultiplePythonJobs(outputFileName);
    } catch (SessionException | InterruptedException | IOException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    }
  }

  @Test
  public void commitMultiplePythonJobsByYamlTest() {
    LOGGER.info("commitMultiplePythonJobsByYamlTest");
    try {
      String[] taskList = {"RowSumTransformer", "AddOneTransformer"};
      for (String task : taskList) {
        registerTask(task);
      }

      String yamlFileName = OUTPUT_DIR_PREFIX + File.separator + "TransformMultiplePythonJobs.yaml";
      String outputFileName =
          OUTPUT_DIR_PREFIX + File.separator + "export_file_multiple_python_jobs_by_yaml.txt";
      long jobId = session.commitTransformJob(String.format(COMMIT_SQL_FORMATTER, yamlFileName));

      verifyJobFinishedBlocked(jobId);
      verifyMultiplePythonJobs(outputFileName);
    } catch (SessionException | InterruptedException | IOException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    }
  }

  @Test
  public void commitMultiplePythonJobsByYamlWithExportToIginxTest() {
    LOGGER.info("commitMultiplePythonJobsByYamlWithExportToIginxTest");
    try {
      String[] taskList = {"RowSumTransformer", "AddOneTransformer"};
      for (String task : taskList) {
        registerTask(task);
      }

      String yamlFileName =
          OUTPUT_DIR_PREFIX + File.separator + "TransformMultiplePythonJobsWithExportToIginx.yaml";
      long jobId = session.commitTransformJob(String.format(COMMIT_SQL_FORMATTER, yamlFileName));

      verifyJobFinishedBlocked(jobId);

      SessionExecuteSqlResult queryResult = session.executeSql("SELECT * FROM transform;");
      int timeIndex = queryResult.getPaths().indexOf("transform.key");
      int sumIndex = queryResult.getPaths().indexOf("transform.sum");
      if (needCompareResult) {
        assertNotEquals(-1, timeIndex);
        assertNotEquals(-1, sumIndex);
      }

      verifyMultiplePythonJobs(queryResult, timeIndex, sumIndex, 200);
    } catch (SessionException | InterruptedException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    }
  }

  /**
   * add picture dummy dir as engine; convert to bytes in transform function and export to iginx;
   * compare result and original pic data
   */
  @Test
  public void commitPythonExportBinaryToIginxTest() {
    LOGGER.info("commitPythonExportBinaryToIginxTest");
    String picDirSuffix = "pics";
    String picDir = DOWNLOAD_DIR + File.separator + picDirSuffix;
    try {
      String[] taskList = {"ToBytesTransformer"};
      for (String task : taskList) {
        registerTask(task);
      }
      downloadFile(
          "https://raw.githubusercontent.com/IGinX-THU/IGinX-resources/main/iginx-python-example/image/small.png",
          picDir + File.separator + "small.png");
      Map<String, String> params = new HashMap<>();
      params.put("iginx_port", "6888");
      params.put("dummy_dir", "test/src/test/resources/downloads/pics");
      params.put("is_read_only", "true");
      params.put("has_data", "true");
      session.addStorageEngine("127.0.0.1", 6660, StorageEngineType.filesystem, params);

      String yamlFileName =
          OUTPUT_DIR_PREFIX + File.separator + "TransformBinaryExportToIginx.yaml";
      long jobId = session.commitTransformJob(String.format(COMMIT_SQL_FORMATTER, yamlFileName));

      verifyJobFinishedBlocked(jobId);

      SessionExecuteSqlResult queryResult = session.executeSql("SELECT * FROM transform;");
      SessionExecuteSqlResult oriResult = session.executeSql("select * from pics;");
      assertEquals("transform.key", queryResult.getPaths().get(0));
      assertEquals(oriResult.getPaths().size() + 1, queryResult.getPaths().size());
      assertEquals(
          oriResult.getDataTypeList(),
          queryResult.getDataTypeList().subList(1, queryResult.getDataTypeList().size()));
      assertEquals(oriResult.getValues().size(), queryResult.getValues().size());

      for (int rowIndex = 0; rowIndex < oriResult.getValues().size(); rowIndex++) {
        List<Object> oriRow = oriResult.getValues().get(rowIndex);
        List<Object> transformedRow = queryResult.getValues().get(rowIndex);
        assertEquals(oriRow.size() + 1, transformedRow.size());

        for (int columnIndex = 0; columnIndex < oriRow.size(); columnIndex++) {
          Object expected = oriRow.get(columnIndex);
          Object actual = transformedRow.get(columnIndex + 1);
          String message =
              String.format("binary content differs at row %d, column %d", rowIndex, columnIndex);
          assertTrue(message + ": original value is not byte[]", expected instanceof byte[]);
          assertTrue(message + ": transformed value is not byte[]", actual instanceof byte[]);
          assertArrayEquals(message, (byte[]) expected, (byte[]) actual);
        }
      }
    } catch (SessionException | InterruptedException | IOException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    } finally {
      try {
        deleteFileOrDir(Paths.get(picDir).toFile());
      } catch (IOException e) {
        LOGGER.error("Remove test resource dir failed:", e);
      }
      try {
        session.removeStorageEngine(
            Collections.singletonList(new RemovedStorageEngineInfo("127.0.0.1", 6660, "", "")),
            true);
      } catch (SessionException e) {
        LOGGER.error("Remove read-only dummy engine failed:", e);
      }
    }
  }

  // no need to write query result into txt file then read file and compare.
  private void verifyMultiplePythonJobs(
      SessionExecuteSqlResult queryResult, int timeIndex, int sumIndex, int lineCount) {
    long index = 0;
    for (List<Object> row : queryResult.getValues()) {
      assertEquals(index + 1, row.get(timeIndex));
      assertEquals(index + 1 + index + 1 + 1, row.get(sumIndex));
      index++;
    }
    assertEquals(lineCount, index);
  }

  private void verifyMultiplePythonJobs(String outputFileName) throws IOException {
    BufferedReader reader = new BufferedReader(new FileReader(outputFileName));
    String line = reader.readLine();
    String[] parts = line.split(",");

    if (!needCompareResult) {
      return;
    }
    assertEquals(GlobalConstant.KEY_NAME, parts[0]);
    assertEquals("sum", parts[1]);

    int index = 0;
    while ((line = reader.readLine()) != null) {
      parts = line.split(",");
      assertEquals(index + 1, Long.parseLong(parts[0]));
      assertEquals(index + 1 + index + 1 + 1, Long.parseLong(parts[1]));
      index++;
    }
    reader.close();

    assertEquals(200, index);
    assertTrue(Files.deleteIfExists(Paths.get(outputFileName)));
  }

  @Test
  public void commitMixedPythonJobsTest() {
    LOGGER.info("commitMixedPythonJobsTest");
    try {
      String[] taskList = {"RowSumTransformer", "AddOneTransformer", "SumTransformer"};
      for (String task : taskList) {
        registerTask(task);
      }

      List<TaskInfo> taskInfoList = new ArrayList<>();

      TaskInfo sqlTask = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
      sqlTask.setSqlList(Collections.singletonList(QUERY_SQL_2));

      TaskInfo addOnePyTask = new TaskInfo(TaskType.PYTHON, DataFlowType.STREAM);
      addOnePyTask.setPyTaskName("AddOneTransformer");

      TaskInfo sumPyTask = new TaskInfo(TaskType.PYTHON, DataFlowType.BATCH);
      sumPyTask.setPyTaskName("SumTransformer");

      TaskInfo rowSumPyTask = new TaskInfo(TaskType.PYTHON, DataFlowType.STREAM);
      rowSumPyTask.setPyTaskName("RowSumTransformer");

      taskInfoList.add(sqlTask);
      taskInfoList.add(addOnePyTask);
      taskInfoList.add(sumPyTask);
      taskInfoList.add(rowSumPyTask);

      String outputFileName =
          OUTPUT_DIR_PREFIX + File.separator + "export_file_mixed_python_jobs.txt";
      long jobId = session.commitTransformJob(taskInfoList, ExportType.FILE, outputFileName);

      verifyJobFinishedBlocked(jobId);
      verifyMixedPythonJobs(outputFileName);
    } catch (SessionException | InterruptedException | IOException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    }
  }

  @Test
  public void commitMixedPythonJobsByYamlTest() {
    LOGGER.info("commitMixedPythonJobsByYamlTest");
    String[] taskList = {"RowSumTransformer", "AddOneTransformer", "SumTransformer"};
    testMixJobs(
        taskList, "TransformMixedPythonJobs.yaml", "export_file_mixed_python_jobs_by_yaml.txt");
  }

  @Test
  public void commitMixedPythonAndSQLTest() {
    LOGGER.info("commitMixedPythonAndSQLTest");
    String[] taskList = {"RowSumTransformer", "AddOneTransformer", "SumTransformerNoKey"};
    testMixJobs(
        taskList, "TransformMixedPythonAndSQL.yaml", "export_file_mixed_python_And_SQL.txt");
  }

  private void testMixJobs(String[] taskList, String jobFile, String outputFile) {
    try {
      for (String task : taskList) {
        registerTask(task);
      }

      String yamlFileName = OUTPUT_DIR_PREFIX + File.separator + jobFile;
      String outputFileName = OUTPUT_DIR_PREFIX + File.separator + outputFile;
      long jobId = session.commitTransformJob(String.format(COMMIT_SQL_FORMATTER, yamlFileName));

      verifyJobFinishedBlocked(jobId);
      verifyMixedPythonJobs(outputFileName);
    } catch (SessionException | InterruptedException | IOException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    }
  }

  @Test
  public void commitMixedPythonJobsByYamlWithRegisterTest() {
    LOGGER.info("commitMixedPythonJobsByYamlWithRegisterTest");
    try {
      String[] taskList = {"RowSumTransformer", "AddOneTransformer", "SumTransformer"};
      for (String task : taskList) {
        dropTask(task);
      }

      String yamlFileName =
          OUTPUT_DIR_PREFIX + File.separator + "TransformMixedPythonJobsWithRegister.yaml";
      String outputFileName =
          OUTPUT_DIR_PREFIX
              + File.separator
              + "export_file_mixed_python_jobs_with_register_by_yaml.txt";
      YAMLReader reader = new YAMLReader(yamlFileName);
      JobFromYAML job = reader.getJobFromYAML();
      replaceRelativePythonPathToAbsolute(job);
      YAMLWriter writer = new YAMLWriter();
      writer.writeJobIntoYAML(new File(yamlFileName), job);

      long jobId = session.commitTransformJob(String.format(COMMIT_SQL_FORMATTER, yamlFileName));

      verifyJobFinishedBlocked(jobId);
      verifyMixedPythonJobs(outputFileName);
    } catch (SessionException | InterruptedException | IOException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    }
  }

  @Test
  public void noOutputPrefixTest() {
    // yaml is illegal
    LOGGER.info("noOutputPrefixTest");
    try {
      String yamlFileName =
          OUTPUT_DIR_PREFIX + File.separator + "TransformMixedPythonAndSQLNoOutputPrefix.yaml";
      long jobId = session.commitTransformJob(String.format(COMMIT_SQL_FORMATTER, yamlFileName));

      fail(); // not rejected
    } catch (SessionException e) {
      if (!e.getMessage().contains("unexpected error")) {
        LOGGER.info("unexpected error received:", e);
        // not rejected
        fail();
      }
    }
  }

  @Test
  public void OutputPrefixInSQLTest() {
    // yaml has redundant params(ignored)
    LOGGER.info("OutputPrefixInSQLTest");
    String[] taskList = {"RowSumTransformer", "AddOneTransformer", "SumTransformerNoKey"};
    testMixJobs(
        taskList,
        "TransformMixedPythonAndSQLWrongOutputPrefix.yaml",
        "export_file_mixed_python_And_SQL_OutputPrefixInSQL.txt");
  }

  public void redundantCancellationTest(long jobId) {
    // On cancelling finished/closed/failed jobs, user should be notified of jobs' states.
    LOGGER.info("redundantCancellationTest");
    try {
      JobState state = session.queryTransformJobStatus(jobId);
      LOGGER.info("job({}) is in state:{}. Trying to cancel it...", jobId, state);
      String info = "null";
      switch (state) {
        case JOB_FINISHED:
          info = "has finished";
          break;
        case JOB_FAILED:
          info = "has failed";
          break;
        case JOB_CLOSED:
          info = "has closed";
          break;
        default:
          LOGGER.error("expecting finished/closed/failed state, got:{}", state);
          fail();
      }
      try {
        session.cancelTransformJob(jobId);
        fail(); // should throw exception.
      } catch (SessionException e) {
        String msg = e.getMessage();
        if (msg != null && msg.contains(info)) {
          LOGGER.info("successfully passed cancellation error message");
        } else {
          fail();
        }
      }
    } catch (SessionException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    }
  }

  // replace relative python filepath in sql with absolute paths for UDF registration.
  private void replaceRelativePythonPathToAbsolute(JobFromYAML job) {
    // match string between two double quotes
    Pattern pattern = Pattern.compile("\"([^\"]*)\"");
    job.getTaskList()
        .forEach(
            task -> {
              if (task.getSqlList() == null) {
                return;
              }
              List<String> newSqlList = new ArrayList<>();
              task.getSqlList()
                  .forEach(
                      sql -> {
                        String oriPath;
                        Matcher matcher = pattern.matcher(sql);
                        while (matcher.find()) {
                          oriPath = matcher.group(1);
                          if (!oriPath.endsWith(".py")) {
                            continue;
                          }
                          File filePath = new File(oriPath);
                          if (!filePath.isAbsolute()) {
                            sql = sql.replace(oriPath, filePath.getAbsolutePath());
                          }
                        }
                        newSqlList.add(sql);
                      });
              task.setSqlList(newSqlList);
            });
  }

  private void verifyMixedPythonJobs(String outputFileName) throws IOException {
    BufferedReader reader = new BufferedReader(new FileReader(outputFileName));
    String line = reader.readLine();
    String[] parts = line.split(",");

    if (!needCompareResult) {
      return;
    }
    assertEquals(GlobalConstant.KEY_NAME, parts[0]);
    assertEquals("sum", parts[1]);

    line = reader.readLine();
    parts = line.split(",");
    reader.close();

    assertEquals(20100, Long.parseLong(parts[0]));
    assertEquals(40400, Long.parseLong(parts[1]));
    assertTrue(Files.deleteIfExists(Paths.get(outputFileName)));
  }

  //    @Test
  public void cancelJobTest() {
    LOGGER.info("cancelJobTest");
    try {
      String task = "SleepTransformer";
      registerTask(task);

      List<TaskInfo> taskInfoList = new ArrayList<>();

      TaskInfo sqlTask = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
      sqlTask.setSqlList(Collections.singletonList(QUERY_SQL_2));

      TaskInfo sleepPyTask = new TaskInfo(TaskType.PYTHON, DataFlowType.STREAM);
      sleepPyTask.setPyTaskName("SleepTransformer");

      taskInfoList.add(sqlTask);
      taskInfoList.add(sleepPyTask);

      long jobId = session.commitTransformJob(taskInfoList, ExportType.LOG, "");
      LOGGER.info("job is {}", jobId);
      JobState jobState = session.queryTransformJobStatus(jobId);
      LOGGER.info("job {} state is {}", jobId, jobState.toString());

      session.cancelTransformJob(jobId);
      jobState = session.queryTransformJobStatus(jobId);
      LOGGER.info("After cancellation, job {} state is {}", jobId, jobState.toString());
      assertEquals(JobState.JOB_CLOSED, jobState);

      List<Long> closedJobIds =
          session.showEligibleJob(JobState.JOB_CLOSED).get(JobState.JOB_CLOSED);
      assertTrue(closedJobIds.contains(jobId));
    } catch (SessionException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    }
  }

  // file <filename> contains <content>
  private void fileResultContains(String filename, String content) {
    boolean contains = false;
    try (BufferedReader reader = new BufferedReader(new FileReader(filename))) {
      String line = reader.readLine();
      while (line != null) {
        if (line.contains(content)) {
          contains = true;
          break;
        }
        line = reader.readLine();
      }
    } catch (IOException e) {
      LOGGER.error("Verify file export result failed.", e);
      fail();
    }
    assertTrue(contains);
  }

  private TaskInfo sqlTransformTask(String sql) {
    TaskInfo task = new TaskInfo(TaskType.SQL, DataFlowType.STREAM);
    task.setSqlList(Collections.singletonList(sql));
    return task;
  }

  private TaskInfo pythonTransformTask(String name, DataFlowType dataFlowType) {
    TaskInfo task = new TaskInfo(TaskType.PYTHON, dataFlowType);
    task.setPyTaskName(name);
    return task;
  }

  private void verifyScheduledTransformResults(
      String name, List<TaskInfo> tasks, String expectedRow, boolean temporaryTable) {
    Assume.assumeTrue(
        "This storage configuration does not support deterministic key comparisons",
        needCompareResult);
    Path outputFile = Paths.get(OUTPUT_DIR_PREFIX, "export_file_" + name + ".txt");
    try {
      // FileAppendWriter appends; stale output must never satisfy a new test run.
      Files.deleteIfExists(outputFile);
      registerTask("AddOneTransformer");
      registerTask("SumTransformer");
      long jobId =
          session.commitTransformJob(
              tasks, ExportType.FILE, outputFile.toString(), "every 10 second");
      try {
        for (int execution = 1; execution <= 3; execution++) {
          waitForScheduledFileResults(jobId, outputFile, execution, temporaryTable, 30000L);
          waitForJobState(jobId, JobState.JOB_IDLE, 30000L);
          // Check all rows after the execution finishes, including unexpected extra rows.
          assertEquals(
              name + ": unexpected output after execution " + execution,
              Collections.nCopies(execution, expectedRow),
              readScheduledFileResults(outputFile, temporaryTable));
        }
      } finally {
        cancelJob(jobId);
      }
    } catch (SessionException | InterruptedException | IOException e) {
      LOGGER.error("Scheduled transform verification failed: {}", name, e);
      fail(e.toString());
    } finally {
      try {
        Files.deleteIfExists(outputFile);
      } catch (IOException e) {
        LOGGER.warn("Fail to delete result file: {}", outputFile, e);
      }
    }
  }

  private List<String> readScheduledFileResults(Path outputFile, boolean temporaryTable)
      throws IOException {
    List<String> rows = new ArrayList<>();
    if (!Files.exists(outputFile)) {
      return rows;
    }
    String content = new String(Files.readAllBytes(outputFile), StandardCharsets.UTF_8);
    // The writer may currently be appending a row. Only inspect complete lines.
    int lastNewline = content.lastIndexOf('\n');
    if (lastNewline < 0) {
      return rows;
    }
    for (String line : content.substring(0, lastNewline).split("\\r?\\n")) {
      if (line.isEmpty() || line.startsWith(GlobalConstant.KEY_NAME + ",")) {
        continue;
      }
      if (temporaryTable) {
        // A temporary table adds a generated key before the Python output columns.
        int firstComma = line.indexOf(',');
        assertTrue("Missing temporary-table key: " + line, firstComma > 0);
        Long.parseLong(line.substring(0, firstComma));
        line = line.substring(firstComma + 1);
      }
      rows.add(line);
    }
    return rows;
  }

  private void waitForScheduledFileResults(
      long jobId, Path outputFile, int expectedCount, boolean temporaryTable, long timeoutMs)
      throws SessionException, InterruptedException, IOException {
    long deadline = System.currentTimeMillis() + timeoutMs;
    List<String> rows = readScheduledFileResults(outputFile, temporaryTable);
    while (rows.size() < expectedCount && System.currentTimeMillis() < deadline) {
      assertNotEquals(
          "Scheduled transform failed",
          JobState.JOB_FAILED,
          session.queryTransformJobStatus(jobId));
      Thread.sleep(50L);
      rows = readScheduledFileResults(outputFile, temporaryTable);
    }
    assertTrue(
        "Timed out waiting for execution " + expectedCount + "; output: " + rows,
        rows.size() >= expectedCount);
  }

  private void waitForJobState(long jobId, JobState expectedState, long timeoutMs)
      throws SessionException, InterruptedException {
    long deadline = System.currentTimeMillis() + timeoutMs;
    JobState state = session.queryTransformJobStatus(jobId);
    while (state != expectedState && System.currentTimeMillis() < deadline) {
      Thread.sleep(50L);
      state = session.queryTransformJobStatus(jobId);
    }
    assertEquals(expectedState, state);
  }

  // The default 2s startup limit is too short on busy CI runners (seen on Windows).
  @Rule public final GreenMailRule greenMail = new GreenMailRule(smtpsWithLongerStartup());

  private static ServerSetup smtpsWithLongerStartup() {
    ServerSetup setup = ServerSetupTest.SMTPS.createCopy();
    setup.setServerStartupTimeout(30_000);
    return setup;
  }

  @Test
  public void commitSingleSqlStatementByYamlWithEmailTest() throws MessagingException {
    LOGGER.info("commitSingleSqlStatementByYamlWithSingleEmailNotificationTest");
    try {
      greenMail.setUser("from@localhost", "password");
      String yamlFileName =
          OUTPUT_DIR_PREFIX + File.separator + "TransformSingleSqlStatementWithEmail.yaml";
      long jobId = session.commitTransformJob(String.format(COMMIT_SQL_FORMATTER, yamlFileName));

      verifyJobFinishedBlocked(jobId);

      Assert.assertTrue(greenMail.waitForIncomingEmail(20 * 1000, 2));

      assertEquals(2, greenMail.getReceivedMessages().length);
      assertEquals("Job " + jobId + " is created", greenMail.getReceivedMessages()[0].getSubject());
      assertEquals(
          "Job " + jobId + " is finished", greenMail.getReceivedMessages()[1].getSubject());
    } catch (SessionException | InterruptedException e) {
      LOGGER.error("Transform:  execute fail. Caused by:", e);
      fail();
    }
  }

  private static void waitForMarker(Path marker, long timeoutMillis) throws Exception {
    long started = System.nanoTime();
    while (!Files.exists(marker)) {
      if (TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) >= timeoutMillis) {
        fail("Missing execution marker: " + marker);
      }
      Thread.sleep(25);
    }
  }

  private static String pythonPath(Path path) {
    return "'" + path.toAbsolutePath().toString().replace("\\", "\\\\").replace("'", "\\'") + "'";
  }

  private static void assertNoExport(Path output) throws IOException {
    assertTrue(
        "Cancelled/timed-out execution exported data",
        !Files.exists(output) || Files.size(output) == 0);
  }

  private Future<Void> cancelFromAnotherSession(long jobId, ExecutorService executor) {
    return executor.submit(
        () -> {
          Session other = new Session("127.0.0.1", 6888, "root", "root");
          other.openSession();
          try {
            other.cancelTransformJob(jobId);
            return null;
          } finally {
            other.closeSession();
          }
        });
  }

  private final class ManagedProbe implements AutoCloseable {
    final String name = "ManagedProbe" + UUID.randomUUID().toString().replace("-", "");
    final Path directory;
    final Path entered;
    final Path release;
    final Path exited;
    final Path output;
    long jobId = -1;

    ManagedProbe() throws Exception {
      Path root = Paths.get("target", "pr716-transform");
      Files.createDirectories(root);
      directory = Files.createTempDirectory(root, "probe-").toAbsolutePath();
      entered = directory.resolve("entered");
      release = directory.resolve("release");
      exited = directory.resolve("exited");
      output = directory.resolve("output.txt");
      Path script = directory.resolve(name + ".py");
      String source =
          "import pathlib, time\nclass ManagedProbe:\n"
              + "    def transform(self, rows):\n"
              + "        pathlib.Path("
              + pythonPath(entered)
              + ").write_text('entered')\n"
              + "        try:\n"
              + "            while not pathlib.Path("
              + pythonPath(release)
              + ").exists():\n"
              + "                time.sleep(0.02)\n"
              + "            return rows\n"
              + "        finally:\n"
              + "            pathlib.Path("
              + pythonPath(exited)
              + ").write_text('exited')\n";
      Files.write(script, source.getBytes(StandardCharsets.UTF_8));
      registerTask(name, "ManagedProbe", script.toString());
    }

    long start(long pythonTimeout) throws Exception {
      return start(0, pythonTimeout);
    }

    long start(long sqlTimeout, long pythonTimeout) throws Exception {
      TaskInfo sql = sqlTransformTask(EMPTY_RESULT_THREE_ROWS_SQL);
      sql.setTimeout(sqlTimeout);
      TaskInfo python = pythonTransformTask(name, DataFlowType.STREAM);
      python.setTimeout(pythonTimeout);
      jobId =
          session.commitTransformJob(
              Arrays.asList(sql, python), ExportType.FILE, output.toString());
      waitForMarker(entered, 15000);
      return jobId;
    }

    void release() throws Exception {
      Files.write(release, new byte[] {1});
    }

    @Override
    public void close() throws Exception {
      release();
      try {
        if (jobId >= 0) {
          JobState state = session.queryTransformJobStatus(jobId);
          if (state != JobState.JOB_CLOSED
              && state != JobState.JOB_FINISHED
              && state != JobState.JOB_FAILED) {
            try {
              session.cancelTransformJob(jobId);
            } catch (SessionException error) {
              state = session.queryTransformJobStatus(jobId);
              if (state != JobState.JOB_CLOSED
                  && state != JobState.JOB_FINISHED
                  && state != JobState.JOB_FAILED) throw error;
            }
          }
        }
      } finally {
        dropTask(name);
      }
    }
  }

  @Test(timeout = 45000)
  public void mixedStageKeepsFinitePythonBudget() throws Exception {
    try (ManagedProbe probe = new ManagedProbe()) {
      long jobId = probe.start(500);
      Thread.sleep(800);
      assertEquals(
          "Pending Python must retain the execution slot",
          JobState.JOB_RUNNING,
          session.queryTransformJobStatus(jobId));
      assertFalse(Files.exists(probe.exited));
      probe.release();
      waitForJobState(jobId, JobState.JOB_FAILED, 10000);
      waitForMarker(probe.exited, 5000);
      assertNoExport(probe.output);
    }
  }

  @Test(timeout = 60000)
  public void manualCancelWaitsForPythonExit() throws Exception {
    ExecutorService cancellation = Executors.newSingleThreadExecutor();
    try (ManagedProbe probe = new ManagedProbe()) {
      long jobId = probe.start(0);
      Future<Void> cancelled = cancelFromAnotherSession(jobId, cancellation);
      waitForJobState(jobId, JobState.JOB_CLOSING, 5000);
      assertFalse(Files.exists(probe.exited));
      assertNoExport(probe.output);
      try {
        cancelled.get(15, TimeUnit.SECONDS);
        fail("Cancel must report still-closing while the Python worker is held");
      } catch (ExecutionException expected) {
        assertTrue(
            String.valueOf(expected.getCause()),
            String.valueOf(expected.getCause()).contains("still closing"));
      }
      assertEquals(JobState.JOB_CLOSING, session.queryTransformJobStatus(jobId));
      assertFalse(Files.exists(probe.exited));
      probe.release();
      waitForMarker(probe.exited, 5000);
      session.cancelTransformJob(jobId);
      assertEquals(JobState.JOB_CLOSED, session.queryTransformJobStatus(jobId));
      assertNoExport(probe.output);
    } finally {
      cancellation.shutdownNow();
      assertTrue(cancellation.awaitTermination(15, TimeUnit.SECONDS));
    }
  }

  @Test(timeout = 60000)
  public void blockedSqlCancelsBeforeLockRelease() throws Exception {
    Assume.assumeTrue(
        "Requires PostgreSQL lock observation",
        "PostgreSQL".equals(new ConfLoader(Controller.CONFIG_FILE).getStorageType()));
    Path output =
        Paths.get("target", "pr716-transform", "blocked-sql-" + UUID.randomUUID() + ".txt")
            .toAbsolutePath();
    Files.createDirectories(output.getParent());
    ExecutorService cancellation = Executors.newSingleThreadExecutor();
    long jobId = -1;
    try (PostgresQueryLock lock = new PostgresQueryLock()) {
      TaskInfo sql = sqlTransformTask(EMPTY_RESULT_THREE_ROWS_SQL);
      sql.setTimeout(0);
      jobId =
          session.commitTransformJob(
              Collections.singletonList(sql), ExportType.FILE, output.toString());
      int backend = lock.awaitBlockedQuery(15000);
      Future<Void> cancelled = cancelFromAnotherSession(jobId, cancellation);
      cancelled.get(10, TimeUnit.SECONDS);
      assertFalse(
          "Physical query must be cancelled while the lock is still held", lock.isActive(backend));
      assertNoExport(output);
      assertEquals(JobState.JOB_CLOSED, session.queryTransformJobStatus(jobId));
      assertFalse(lock.isBlocked(backend));
      assertNoExport(output);
      assertEquals(RpcUtils.SUCCESS.code, rawQuery("SELECT 1;", null, 10).getStatus().code);
      lock.release();
      assertEquals(
          RpcUtils.SUCCESS.code, rawQuery(EMPTY_RESULT_THREE_ROWS_SQL, null, 10).getStatus().code);
    } finally {
      if (jobId >= 0 && session.queryTransformJobStatus(jobId) == JobState.JOB_CLOSING)
        session.cancelTransformJob(jobId);
      cancellation.shutdownNow();
      assertTrue(cancellation.awaitTermination(15, TimeUnit.SECONDS));
    }
  }

  private static ExecuteStatementResp rawQuery(String sql, Long timeout, int fetchSize)
      throws Exception {
    try (org.apache.thrift.transport.TSocket socket =
        new org.apache.thrift.transport.TSocket("127.0.0.1", 6888)) {
      socket.setTimeout(20000);
      socket.open();
      IService.Client client =
          new IService.Client(new org.apache.thrift.protocol.TBinaryProtocol(socket));
      OpenSessionResp opened =
          client.openSession(new OpenSessionReq().setUsername("root").setPassword("root"));
      assertEquals(RpcUtils.SUCCESS.code, opened.getStatus().code);
      try {
        ExecuteStatementReq request =
            new ExecuteStatementReq(opened.getSessionId(), sql).setFetchSize(fetchSize);
        if (timeout != null) request.setTimeout(timeout);
        return client.executeStatement(request);
      } finally {
        client.closeSession(new CloseSessionReq(opened.getSessionId()));
      }
    }
  }

  @Test(timeout = 60000)
  public void sqlRequestDeadlineCancelsBlockedBackendWhileLockRemainsHeld() throws Exception {
    Assume.assumeTrue(
        "Requires PostgreSQL lock observation",
        "PostgreSQL".equals(new ConfLoader(Controller.CONFIG_FILE).getStorageType()));
    ExecutorService queries = Executors.newSingleThreadExecutor();
    try (PostgresQueryLock lock = new PostgresQueryLock()) {
      Future<ExecuteStatementResp> query =
          queries.submit(() -> rawQuery(EMPTY_RESULT_THREE_ROWS_SQL, 2000L, 10));
      int backend = lock.awaitBlockedQuery(15000);
      ExecuteStatementResp response = query.get(8, TimeUnit.SECONDS);
      assertNotEquals(RpcUtils.SUCCESS.code, response.getStatus().code);
      assertTrue(
          String.valueOf(response.getStatus()),
          response.getStatus().getMessage().toLowerCase().contains("timed out"));
      long stop = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (lock.isActive(backend) && System.nanoTime() < stop) Thread.sleep(25);
      assertFalse("Timeout must stop actual PostgreSQL work before unlock", lock.isActive(backend));
      assertEquals(RpcUtils.SUCCESS.code, rawQuery("SELECT 1;", null, 10).getStatus().code);
      lock.release();
      assertEquals(
          RpcUtils.SUCCESS.code, rawQuery(EMPTY_RESULT_THREE_ROWS_SQL, null, 10).getStatus().code);
    } finally {
      queries.shutdownNow();
      assertTrue(queries.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  @Test(timeout = 60000)
  public void omittedSqlTimeoutRemainsUnlimitedUntilTheLockIsReleased() throws Exception {
    Assume.assumeTrue(
        "Requires PostgreSQL lock observation",
        "PostgreSQL".equals(new ConfLoader(Controller.CONFIG_FILE).getStorageType()));
    ExecutorService queries = Executors.newSingleThreadExecutor();
    try (PostgresQueryLock lock = new PostgresQueryLock()) {
      Future<ExecuteStatementResp> query =
          queries.submit(() -> rawQuery(EMPTY_RESULT_THREE_ROWS_SQL, null, 10));
      int backend = lock.awaitBlockedQuery(15000);
      Thread.sleep(2200);
      assertFalse("No timeout was configured", query.isDone());
      assertTrue(lock.isBlocked(backend));
      lock.release();
      assertEquals(RpcUtils.SUCCESS.code, query.get(8, TimeUnit.SECONDS).getStatus().code);
    } finally {
      queries.shutdownNow();
      assertTrue(queries.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  @Test(timeout = 60000)
  public void transformSqlDeadlineStopsBlockedQueryBeforePublishingFailure() throws Exception {
    Assume.assumeTrue(
        "Requires PostgreSQL lock observation",
        "PostgreSQL".equals(new ConfLoader(Controller.CONFIG_FILE).getStorageType()));
    Path output =
        Paths.get("target", "pr716-transform", "deadline-sql-" + UUID.randomUUID() + ".txt")
            .toAbsolutePath();
    Files.createDirectories(output.getParent());
    long jobId = -1;
    try (PostgresQueryLock lock = new PostgresQueryLock()) {
      TaskInfo sql = sqlTransformTask(EMPTY_RESULT_THREE_ROWS_SQL);
      sql.setTimeout(2000);
      jobId =
          session.commitTransformJob(
              Collections.singletonList(sql), ExportType.FILE, output.toString());
      int backend = lock.awaitBlockedQuery(15000);
      waitForJobState(jobId, JobState.JOB_FAILED, 10000);
      assertFalse("Terminal job state requires physical cleanup", lock.isActive(backend));
      assertNoExport(output);
    } finally {
      if (jobId >= 0 && session.queryTransformJobStatus(jobId) == JobState.JOB_RUNNING)
        session.cancelTransformJob(jobId);
    }
  }

  @Test(timeout = 45000)
  public void sqlDeadlineDuringPythonCallDiscardsItsLateOutput() throws Exception {
    try (ManagedProbe probe = new ManagedProbe()) {
      long jobId = probe.start(2000, 0);
      Thread.sleep(2300);
      assertEquals(
          "Pending Python still owns the stage",
          JobState.JOB_RUNNING,
          session.queryTransformJobStatus(jobId));
      assertFalse(Files.exists(probe.exited));
      probe.release();
      waitForJobState(jobId, JobState.JOB_FAILED, 10000);
      assertNoExport(probe.output);
    }
  }
}
