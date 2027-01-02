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
package cn.edu.tsinghua.iginx.vectordb;

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.storage.domain.DataArea;
import cn.edu.tsinghua.iginx.engine.physical.task.TaskExecuteResult;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.write.ColumnDataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawData;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawDataType;
import cn.edu.tsinghua.iginx.engine.shared.operator.Delete;
import cn.edu.tsinghua.iginx.engine.shared.operator.Insert;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import cn.edu.tsinghua.iginx.utils.Bitmap;
import cn.edu.tsinghua.iginx.vectordb.pool.MilvusConnectPool;
import cn.edu.tsinghua.iginx.vectordb.pool.MilvusConnectPoolConfig;
import cn.edu.tsinghua.iginx.vectordb.support.impl.MilvusPathSystem;
import cn.edu.tsinghua.iginx.vectordb.tools.MilvusClientUtils;
import cn.edu.tsinghua.iginx.vectordb.tools.MilvusPoolClient;
import cn.edu.tsinghua.iginx.vectordb.tools.NameUtils;
import io.milvus.v2.client.MilvusClientV2;
import io.milvus.v2.service.collection.request.AddFieldReq;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;

public class MilvusStorageTest {
  @Test
  public void failedCollectionCannotReturnPartialColumns() throws Exception {
    CompletionService<List<String>> tasks = new ExecutorCompletionService<>(Runnable::run);
    tasks.submit(() -> Collections.singletonList("student.s_id"));
    IllegalStateException failure = new IllegalStateException("Cannot load math.s_id");
    tasks.submit(
        () -> {
          throw failure;
        });
    try {
      MilvusStorage.collectColumns(tasks, 2);
      fail("expected the collection failure instead of a partial join schema");
    } catch (ExecutionException e) {
      assertSame(failure, e.getCause());
    }
  }

  private static final int COLUMNS = 30;

  /** 足够 TaskExecutor 的 10 个线程和两个并发操作同时各用一个客户端，测试中没有任务需要等待。 */
  private static final int CLIENTS = 12;

  private static final FragmentSource SOURCE =
      new FragmentSource(new FragmentMeta(null, null, 0, Long.MAX_VALUE, "unit"));

  private static MilvusStorage storage(FakeMilvusServer server) throws Exception {
    Map<String, String> params = new HashMap<>();
    params.put("maxTotal", String.valueOf(CLIENTS));
    params.put("maxIdle", String.valueOf(CLIENTS));
    return new MilvusStorage(
        new StorageEngineMeta(
            0, "127.0.0.1", server.port(), params, StorageEngineType.vectordb, 0));
  }

  private static DataArea area(String database) {
    return new DataArea(database, KeyInterval.getDefaultKeyInterval());
  }

  private static void succeed(TaskExecuteResult result) throws Exception {
    if (result.getException() != null) throw result.getException();
  }

  /** 向库中的每一列写入主键为 key 的一行。一半的列是 BINARY，值不是合法的字符串。 */
  private static void insert(MilvusStorage storage, String database, long key) throws Exception {
    List<String> paths = new ArrayList<>();
    List<Map<String, String>> tags = new ArrayList<>();
    List<DataType> types = new ArrayList<>();
    List<Bitmap> bitmaps = new ArrayList<>();
    Object[] values = new Object[COLUMNS];
    for (int i = 0; i < COLUMNS; i++) {
      paths.add("wide.c" + i);
      tags.add(new HashMap<>());
      types.add(i % 2 == 0 ? DataType.LONG : DataType.BINARY);
      bitmaps.add(new Bitmap(1));
      bitmaps.get(i).mark(0);
      values[i] = new Object[] {i % 2 == 0 ? (Object) key : new byte[] {(byte) 0xff, 0}};
    }
    RawData data =
        new RawData(
            paths,
            tags,
            Collections.singletonList(key),
            values,
            types,
            bitmaps,
            RawDataType.NonAlignedColumn);
    Insert insert = new Insert(SOURCE, new ColumnDataView(data, 0, COLUMNS, 0, 1));
    succeed(storage.executeInsert(insert, area(database)));
  }

  private static void assertEveryColumnHas(
      FakeMilvusServer server, String database, Long... expected) {
    List<TreeSet<Long>> columns = server.keys(database);
    assertEquals(COLUMNS, columns.size());
    for (TreeSet<Long> keys : columns) {
      assertEquals(new TreeSet<>(Arrays.asList(expected)), keys);
    }
  }

  /** 读取整个库，每一列都要在结果中。 */
  private static void assertEveryColumnIsReadable(MilvusStorage storage, String database)
      throws Exception {
    Project project = new Project(SOURCE, Collections.singletonList("*"), null);
    TaskExecuteResult result = storage.executeProject(project, area(database));
    succeed(result);
    Set<String> names = new HashSet<>();
    result.getRowStream().getHeader().getFields().forEach(field -> names.add(field.getName()));
    Set<String> expected = new HashSet<>();
    for (int i = 0; i < COLUMNS; i++) expected.add("wide.c" + i);
    assertEquals(expected, names);
  }

  /** 每个任务在自己的线程上同时执行，返回前等它们全部成功。 */
  private static void runTogether(List<Callable<Void>> tasks) throws Exception {
    ExecutorService threads = Executors.newFixedThreadPool(tasks.size());
    try {
      for (Future<Void> result : threads.invokeAll(tasks, 60, TimeUnit.SECONDS)) result.get();
    } finally {
      threads.shutdownNow();
    }
  }

  @Test
  public void newColumnsAreCreatedInParallelAndReadableAtOnce() throws Exception {
    try (FakeMilvusServer server = new FakeMilvusServer()) {
      server.setCreateMillis(20);
      MilvusStorage storage = storage(server);
      try {
        insert(storage, "unit0", 1);
        assertEveryColumnHas(server, "unit0", 1L);
        assertEveryColumnIsReadable(storage, "unit0");
        assertTrue(server.maxCreating() > 1);
        // The client of the insert itself and a quarter of the pool.
        assertTrue(server.maxCreating() <= 1 + CLIENTS / 4);
      } finally {
        storage.release();
      }
    }
  }

  @Test
  public void insertsShareTheClientsThatCreateColumns() throws Exception {
    try (FakeMilvusServer server = new FakeMilvusServer()) {
      server.setCreateMillis(20);
      MilvusStorage storage = storage(server);
      try {
        List<Callable<Void>> inserts = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
          String database = "unit" + i;
          inserts.add(
              () -> {
                insert(storage, database, 1);
                return null;
              });
        }
        runTogether(inserts);
        for (int i = 0; i < 2; i++) {
          assertEveryColumnHas(server, "unit" + i, 1L);
          assertEveryColumnIsReadable(storage, "unit" + i);
        }
        assertTrue(server.maxCreating() <= 2 + CLIENTS / 4);
      } finally {
        storage.release();
      }
    }
  }

  @Test
  public void concurrentInsertsCanCreateTheSameColumns() throws Exception {
    try (FakeMilvusServer server = new FakeMilvusServer()) {
      server.setCreateMillis(20);
      server.addDatabase("unit0");
      MilvusStorage storage = storage(server);
      try {
        List<Callable<Void>> inserts = new ArrayList<>();
        for (long key = 1; key <= 2; key++) {
          long k = key;
          inserts.add(
              () -> {
                insert(storage, "unit0", k);
                return null;
              });
        }
        runTogether(inserts);
        assertEveryColumnHas(server, "unit0", 1L, 2L);
        assertEveryColumnIsReadable(storage, "unit0");
      } finally {
        storage.release();
      }
    }
  }

  @Test
  public void failedCreationFailsTheInsertAndCanBeRepeated() throws Exception {
    try (FakeMilvusServer server = new FakeMilvusServer()) {
      server.setCreateMillis(20);
      server.failCreating(NameUtils.escape("wide.c6[[LONG]]"));
      MilvusStorage storage = storage(server);
      try {
        assertThrows(PhysicalException.class, () -> insert(storage, "unit0", 1));
        // Nothing is left running, not every other column was created, and nothing was written.
        assertEquals(0, server.creating());
        int created = server.keys("unit0").size();
        assertTrue(created > 0 && created < COLUMNS - 1);
        for (TreeSet<Long> keys : server.keys("unit0")) assertTrue(keys.isEmpty());

        server.failCreating(null);
        insert(storage, "unit0", 2);
        assertEveryColumnHas(server, "unit0", 2L);
        // Includes the columns that the failed insert had already created.
        assertEveryColumnIsReadable(storage, "unit0");
      } finally {
        storage.release();
      }
    }
  }

  @Test
  public void concurrentInsertsCanCreateTheSameDatabase() throws Exception {
    try (FakeMilvusServer server = new FakeMilvusServer()) {
      MilvusStorage storage = storage(server);
      try {
        server.awaitDatabaseRequests(4);
        List<Callable<Void>> inserts = new ArrayList<>();
        for (long key = 1; key <= 4; key++) {
          long k = key;
          inserts.add(
              () -> {
                insert(storage, "unit0", k);
                return null;
              });
        }
        runTogether(inserts);
        assertEveryColumnHas(server, "unit0", 1L, 2L, 3L, 4L);
        assertEveryColumnIsReadable(storage, "unit0");
      } finally {
        storage.release();
      }
    }
  }

  @Test
  public void otherErrorsOfCreatingADatabaseFailTheInsert() throws Exception {
    try (FakeMilvusServer server = new FakeMilvusServer()) {
      MilvusStorage storage = storage(server);
      try {
        // Even if the database exists afterwards: only "already exist" counts as success.
        server.failAfterCreatingDatabase("no quota");
        PhysicalException e =
            assertThrows(PhysicalException.class, () -> insert(storage, "unit0", 1));
        assertEquals("no quota", e.getCause().getMessage());
        assertEquals(0, server.keys("unit0").size());

        server.failAfterCreatingDatabase(null);
        insert(storage, "unit0", 2);
        assertEveryColumnHas(server, "unit0", 2L);
      } finally {
        storage.release();
      }
    }
  }

  @Test
  public void columnWithoutIndexIsReadableAfterARepeatedInsert() throws Exception {
    try (FakeMilvusServer server = new FakeMilvusServer()) {
      server.failIndexing(NameUtils.escape("wide.c6[[LONG]]"));
      MilvusStorage storage = storage(server);
      MilvusStorage restarted = storage(server);
      try {
        assertThrows(PhysicalException.class, () -> insert(storage, "unit0", 1));
        server.failIndexing(null);
        insert(storage, "unit0", 2);
        assertEveryColumnHas(server, "unit0", 2L);
        assertEquals(COLUMNS - 1, server.indexed("unit0"));

        // Another node, or this one after a restart, knows nothing about the failed insert.
        assertEveryColumnIsReadable(restarted, "unit0");
        assertEveryColumnIsReadable(storage, "unit0");
        assertEquals(COLUMNS, server.indexed("unit0"));
      } finally {
        storage.release();
        restarted.release();
      }
    }
  }

  @Test
  public void columnWithALostCreationReplyIsReadableAfterARepeatedInsert() throws Exception {
    try (FakeMilvusServer server = new FakeMilvusServer()) {
      server.failAfterCreating(NameUtils.escape("wide.c6[[LONG]]"));
      MilvusStorage storage = storage(server);
      try {
        assertThrows(PhysicalException.class, () -> insert(storage, "unit0", 1));
        insert(storage, "unit0", 2);
        assertEveryColumnHas(server, "unit0", 2L);
        assertEveryColumnIsReadable(storage, "unit0");
      } finally {
        storage.release();
      }
    }
  }

  @Test
  public void readingAUserDatabaseNeverCreatesAnIndex() throws Exception {
    try (FakeMilvusServer server = new FakeMilvusServer()) {
      server.addDatabase("math");
      MilvusConnectPool pool =
          new MilvusConnectPoolConfig("127.0.0.1", server.port(), "grpc", null, null, 1, 0, 1)
              .milvusConnectPool();
      try (MilvusPoolClient pooled = new MilvusPoolClient(pool)) {
        CreateCollectionReq.CollectionSchema schema =
            CreateCollectionReq.CollectionSchema.builder().build();
        schema.addField(
            AddFieldReq.builder()
                .fieldName("id")
                .isPrimaryKey(true)
                .dataType(io.milvus.v2.common.DataType.Int64)
                .build());
        MilvusClientV2 client = pooled.getClient();
        MilvusClientUtils.switchDatabase(client, "math");
        client.createCollection(
            CreateCollectionReq.builder()
                .collectionName("scores")
                .collectionSchema(schema)
                .build());
        RuntimeException e =
            assertThrows(
                IllegalStateException.class,
                () ->
                    MilvusClientUtils.query(
                        client,
                        "math",
                        "scores",
                        Collections.singletonList("id"),
                        null,
                        null,
                        new MilvusPathSystem(""),
                        1));
        assertTrue(e.getMessage().contains("index not found"));
        assertEquals(0, server.indexed("math"));
      } finally {
        pool.close();
      }
    }
  }

  @Test
  public void pathSystemAcceptsParallelAdds() throws Exception {
    MilvusPathSystem paths = new MilvusPathSystem("unit0");
    int threads = 8;
    int each = 2000;
    List<Callable<Void>> tasks = new ArrayList<>();
    for (int i = 0; i < threads; i++) {
      int first = i * each;
      tasks.add(
          () -> {
            for (int c = first; c < first + each; c++) {
              paths.addPath("wide.c" + c + "[[LONG]]", false, DataType.LONG);
              if (c % 500 == 0) paths.findPaths("wide", null);
            }
            return null;
          });
    }
    runTogether(tasks);
    assertEquals(threads * each, paths.findPaths("wide", null).size());
  }

  @Test
  public void columnsOfOneDatabaseShareTheConnections() throws Exception {
    try (FakeMilvusServer server = new FakeMilvusServer()) {
      MilvusStorage storage = storage(server);
      try {
        insert(storage, "unit0", 1);
        insert(storage, "unit0", 2);
        assertEveryColumnHas(server, "unit0", 1L, 2L);
        Project project = new Project(SOURCE, Collections.singletonList("*"), null);
        succeed(storage.executeProject(project, area("unit0")));
        Delete delete =
            new Delete(
                SOURCE,
                Arrays.asList(new KeyRange(0, 10), new KeyRange(20, 30)),
                Collections.singletonList("wide.*"),
                null);
        succeed(storage.executeDelete(delete, area("unit0")));
        assertEveryColumnHas(server, "unit0");

        // A client connects when it is created and when it first selects unit0. Both inserts, the
        // delete and the first look at the collections of unit0 also check that unit0 exists.
        assertTrue(server.connects() <= 2 * CLIENTS + 4);
      } finally {
        storage.release();
      }
    }
  }

  @Test
  public void concurrentWritesThroughOnePoolReachTheirOwnDatabase() throws Exception {
    try (FakeMilvusServer server = new FakeMilvusServer()) {
      MilvusStorage storage = storage(server);
      ExecutorService writers = Executors.newFixedThreadPool(2);
      try {
        List<Future<?>> results = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
          String database = "unit" + i;
          long first = i * 100L;
          results.add(
              writers.submit(
                  () -> {
                    for (long key = first; key < first + 5; key++) insert(storage, database, key);
                    return null;
                  }));
        }
        for (Future<?> result : results) result.get(60, TimeUnit.SECONDS);
        assertEveryColumnHas(server, "unit0", 0L, 1L, 2L, 3L, 4L);
        assertEveryColumnHas(server, "unit1", 100L, 101L, 102L, 103L, 104L);
      } finally {
        writers.shutdownNow();
        storage.release();
      }
    }
  }

  @Test
  public void insertRecreatesADroppedDatabase() throws Exception {
    try (FakeMilvusServer server = new FakeMilvusServer()) {
      MilvusStorage storage = storage(server);
      try {
        insert(storage, "unit0", 1);
        Delete clear = new Delete(SOURCE, new ArrayList<>(), Collections.singletonList("*"), null);
        succeed(storage.executeDelete(clear, area("unit0")));
        assertFalse(server.hasDatabase("unit0"));

        // The pooled clients still remember the dropped database.
        insert(storage, "unit0", 2);
        assertEveryColumnHas(server, "unit0", 2L);
      } finally {
        storage.release();
      }
    }
  }

  @Test
  public void failedSwitchIsNotRemembered() throws Exception {
    try (FakeMilvusServer server = new FakeMilvusServer()) {
      MilvusStorage storage = storage(server);
      insert(storage, "unit0", 1);
      storage.release();

      MilvusConnectPool pool =
          new MilvusConnectPoolConfig("127.0.0.1", server.port(), "grpc", null, null, 1, 0, 1)
              .milvusConnectPool();
      try (MilvusPoolClient pooled = new MilvusPoolClient(pool)) {
        MilvusClientUtils.createDatabase(pooled.getClient(), "unit1");
      }
      try {
        assertEquals(COLUMNS, collectionsOf(pool, "unit0"));
        // The SDK has already closed the old connection when it fails to open the next one.
        server.failNextConnect();
        assertThrows(RuntimeException.class, () -> collectionsOf(pool, "unit1"));
        int before = server.connects();
        assertEquals(COLUMNS, collectionsOf(pool, "unit0"));
        assertEquals(1, server.connects() - before);

        assertThrows(IllegalArgumentException.class, () -> collectionsOf(pool, "missing"));
        assertEquals(0, collectionsOf(pool, "unit1"));
        before = server.connects();
        assertEquals(0, collectionsOf(pool, "unit1"));
        assertEquals(0, server.connects() - before);
      } finally {
        pool.close();
      }
    }
  }

  /** 借出连接池中的客户端，切换到该库，返回请求实际到达的库中有多少个 collection。 */
  private static int collectionsOf(MilvusConnectPool pool, String database) throws Exception {
    try (MilvusPoolClient pooled = new MilvusPoolClient(pool)) {
      MilvusClientV2 client = pooled.getClient();
      MilvusClientUtils.switchDatabase(client, database);
      return client.listCollections().getCollectionNames().size();
    }
  }
}
