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
package cn.edu.tsinghua.iginx.integration.datasource;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.fail;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.storage.IStorage;
import cn.edu.tsinghua.iginx.engine.physical.storage.domain.DataArea;
import cn.edu.tsinghua.iginx.engine.physical.task.TaskExecuteResult;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionCall;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionParams;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Count;
import cn.edu.tsinghua.iginx.engine.shared.operator.Delete;
import cn.edu.tsinghua.iginx.engine.shared.operator.Insert;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.SetTransform;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.integration.controller.Controller;
import cn.edu.tsinghua.iginx.integration.tool.ConfLoader;
import cn.edu.tsinghua.iginx.integration.tool.DBConf;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.shared.MockClassGenerator;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.util.*;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DataSourceIT {
  protected static final Logger LOGGER = LoggerFactory.getLogger(DataSourceIT.class);

  private IStorage storage = null;

  private final ConfLoader conf = new ConfLoader(Controller.CONFIG_FILE);
  private final DBConf dbConf = conf.loadDBConf(conf.getStorageType());

  private final boolean isAbleToDelete = dbConf.getEnumValue(DBConf.DBConfType.isAbleToDelete);

  private IStorage getCurrentStorage() {
    String instance = dbConf.getClassName();
    try {
      Class<?> clazz = Class.forName(instance); // 获取类对象
      Constructor<?> constructor = clazz.getDeclaredConstructor(StorageEngineMeta.class);
      return (IStorage)
          constructor.newInstance(
              MockClassGenerator.genStorageEngineMetaFromConf(dbConf.getStorageEngineMockConf()));
    } catch (InstantiationException
        | IllegalAccessException
        | ClassNotFoundException
        | InvocationTargetException
        | NoSuchMethodException e) {
      LOGGER.error("get current storage failed, caused by: ", e);
      throw new RuntimeException(e);
    }
  }

  @BeforeEach
  public void setUp() {
    open();
  }

  @AfterEach
  public void tearDown() throws PhysicalException {
    clear();
    close();
  }

  private void open() {
    assertNull(storage);
    storage = getCurrentStorage();
  }

  private void close() throws PhysicalException {
    storage.release();
    storage = null;
  }

  private static void checkResult(TaskExecuteResult result) {
    if (result.getException() != null) {
      LOGGER.error("execute task failed, caused by: ", result.getException());
      fail();
    }
  }

  private static void checkRowCount(RowStream rowStream, int expectedCount)
      throws PhysicalException {
    int count = 0;
    BitSet keys = new BitSet();
    while (rowStream.hasNext()) {
      Row row = rowStream.next();
      Assertions.assertNotNull(row);
      Assertions.assertNotNull(row.getValues());
      for (Object value : row.getValues()) {
        Assertions.assertNotNull(value);
      }
      keys.set((int) row.getKey());
      count++;
    }
    rowStream.close();
    Assertions.assertEquals(expectedCount, count, "Keys read: " + toRanges(keys));
  }

  /** Tells which batches are missing if a storage returns fewer rows than were written. */
  private static String toRanges(BitSet keys) {
    StringJoiner ranges = new StringJoiner(", ");
    for (int start = keys.nextSetBit(0); start >= 0; ) {
      int end = keys.nextClearBit(start);
      ranges.add("[" + start + ", " + end + ")");
      start = keys.nextSetBit(end);
    }
    return ranges.toString();
  }

  private void clear() {
    LOGGER.info("clear data");
    TaskExecuteResult result =
        storage.executeDelete(
            new Delete(
                MockClassGenerator.genFragmentSource(),
                Collections.emptyList(),
                Collections.singletonList("*"),
                null),
            MockClassGenerator.genDataArea());
    checkResult(result);
  }

  private void assumeAbleToDelete() {
    Assumptions.assumeTrue(
        isAbleToDelete, "delete is not supported in datasource: " + dbConf.getClassName());
  }

  @Test
  public void insertEmptyData() {
    DataView EmptyDataView =
        MockClassGenerator.genRowDataViewNoKey(
            0, new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), new Object[0]);
    Insert insert = new Insert(MockClassGenerator.genFragmentSource(), EmptyDataView);
    try {
      storage.executeInsert(insert, MockClassGenerator.genDataArea());
    } catch (Exception e) {
      LOGGER.error("insert empty body fail, caused by: ", e);
      fail();
    }
  }

  private void insertData(long start, int rows, String... paths) {
    List<String> pathList = Arrays.asList(paths);
    List<Map<String, String>> tagsList =
        Arrays.asList(
            Collections.emptyMap(),
            Collections.emptyMap(),
            Collections.emptyMap(),
            Collections.emptyMap());
    List<DataType> dataTypeList =
        Arrays.asList(DataType.LONG, DataType.LONG, DataType.BINARY, DataType.DOUBLE);
    Object[] values = new Object[rows];
    for (int i = 0; i < rows; i++) {
      long key = start + (long) i;
      Object[] row = new Object[paths.length];
      for (int j = 0; j < paths.length; j++) {
        switch (j % 4) {
          case 0:
            row[j] = key;
            break;
          case 1:
            row[j] = key + 1;
            break;
          case 2:
            row[j] = ("\"" + RandomStringUtils.randomAlphabetic(10) + "\"").getBytes();
            break;
          case 3:
            row[j] = Math.random();
            break;
        }
      }
      values[i] = row;
    }

    DataView data =
        MockClassGenerator.genRowDataViewNoKey(start, pathList, tagsList, dataTypeList, values);
    Insert insert = new Insert(MockClassGenerator.genFragmentSource(), data);
    TaskExecuteResult result = storage.executeInsert(insert, MockClassGenerator.genDataArea());

    checkResult(result);
  }

  @Test
  public void insertClearInsert() throws PhysicalException {
    FragmentSource source = MockClassGenerator.genFragmentSource();
    DataArea dataArea = MockClassGenerator.genDataArea();
    Project project = new Project(source, Collections.singletonList("*"), null);

    insertData(0, 10, "us.d1.s1", "us.d1.s2", "us.d1.s3", "us.d1.s4");
    clear();
    insertData(0, 20, "us.d1.s1", "us.d1.s2", "us.d1.s3", "us.d1.s4");
    close();
    open();

    TaskExecuteResult result = storage.executeProject(project, dataArea);
    checkResult(result);
    checkRowCount(result.getRowStream(), 20);
  }

  @Test
  public void deleteClearInsert() throws PhysicalException {
    assumeAbleToDelete();

    FragmentSource source = MockClassGenerator.genFragmentSource();
    DataArea dataArea = MockClassGenerator.genDataArea();

    insertData(0, 10, "us.d1.s1");
    Delete delete =
        new Delete(
            source,
            Collections.singletonList(new KeyRange(5, 10)),
            Collections.singletonList("us.d1.*"),
            null);
    checkResult(storage.executeDelete(delete, dataArea));
    clear();
    close();
    open();
    insertData(0, 500000, "us.d1.s1");
    insertData(0, 500000, "us.d1.s2");

    // Wait for data to be fully persisted and queryable (especially on Windows)
    try {
      Thread.sleep(3000);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }

    Project project = new Project(source, Collections.singletonList("us.d1.s1"), null);
    TaskExecuteResult result = storage.executeProject(project, dataArea);
    checkResult(result);
    checkRowCount(result.getRowStream(), 500000);
  }

  @Test
  public void deleteRowsInMultiPart() throws PhysicalException {
    assumeAbleToDelete();

    FragmentSource source = MockClassGenerator.genFragmentSource();
    DataArea dataArea = MockClassGenerator.genDataArea();

    insertData(0, 500000, "us.d2.s2");
    insertData(0, 500005, "us.d1.s3");

    Delete delete =
        new Delete(
            source,
            Collections.singletonList(new KeyRange(5, 10)),
            Collections.singletonList("us.d1.*"),
            null);
    checkResult(storage.executeDelete(delete, dataArea));

    Project project = new Project(source, Collections.singletonList("us.d1.*"), null);
    TaskExecuteResult result = storage.executeProject(project, dataArea);
    checkResult(result);
    checkRowCount(result.getRowStream(), 500000);
  }

  @Test
  public void frequentCountAndInsertOverlapData() throws PhysicalException {
    FragmentSource source = MockClassGenerator.genFragmentSource();
    DataArea dataArea = MockClassGenerator.genDataArea();

    Project project = new Project(source, Collections.singletonList("*"), null);
    OperatorSource projectSource = new OperatorSource(project);
    FunctionParams countParams =
        new FunctionParams(Collections.singletonList(new BaseExpression("*")));
    FunctionCall countCall = new FunctionCall(Count.getInstance(), countParams);
    SetTransform countOperator =
        new SetTransform(projectSource, Collections.singletonList(countCall));

    Assumptions.assumeTrue(storage.isSupportProjectWithAgg(countOperator, dataArea, false));

    for (int seed = 0; seed < 10; seed++) {
      Random random = new Random(seed);
      HashSet<Long> keys = new HashSet<>();
      for (long key = 0; key < 1000; key += 100) {
        int rows = random.nextInt(150) + 1;
        for (int i = 0; i < rows; i++) {
          keys.add(key + i);
        }
        insertData(key, rows, "us.d1.s1", "us.d1.s2", "us.d1.s3", "us.d1.s4");
        TaskExecuteResult result = storage.executeProjectWithAgg(project, countOperator, dataArea);
        checkResult(result);
        RowStream rowStream = result.getRowStream();
        Assertions.assertTrue(rowStream.hasNext());
        Row row = rowStream.next();
        long count = keys.size();
        Assertions.assertArrayEquals(new Object[] {count, count, count, count}, row.getValues());
        Assertions.assertFalse(rowStream.hasNext());
      }
      clear();
    }
  }
}
