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
package cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.lsm.buffer;

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.lsm.api.TableMeta;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.lsm.buffer.chunk.Chunk;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.lsm.compact.Flusher;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.lsm.table.TableStorage;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.util.AreaSet;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.util.iterator.Scanner;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.manager.data.ParquetReadWriter;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.Shared;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.StorageProperties;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.exception.StorageRuntimeException;
import com.google.common.collect.ImmutableRangeSet;
import com.google.common.collect.Range;
import java.io.IOException;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.arrow.vector.types.pojo.Field;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class MemTableCheckpointTest {
  @Rule public TemporaryFolder dir = new TemporaryFolder();

  private static final int INTERVAL = 30;

  private static Shared shared() {
    return Shared.of(
        StorageProperties.builder().setWriteBufferTimeout(Duration.ofMillis(INTERVAL)).build());
  }

  private static void insert(MemTableQueue queue, Shared shared, long... keys) throws Exception {
    try (Chunk.Snapshot rows = MemColumnVisibilityTest.rows(shared.getAllocator(), keys)) {
      queue.store(Collections.singletonList(rows));
    }
  }

  private class Writer extends ParquetReadWriter {
    final BlockingQueue<List<Long>> writes = new LinkedBlockingQueue<>();

    Writer(Shared shared) {
      super(shared, dir.getRoot().toPath());
    }

    @Override
    public void flush(String name, TableMeta meta, Scanner<Long, Scanner<String, Object>> scanner)
        throws IOException {
      List<Long> keys = new ArrayList<>();
      try {
        while (scanner.iterate()) {
          keys.add(scanner.key());
        }
      } catch (Exception e) {
        throw new IOException(e);
      }
      writes.add(keys);
    }

    void expect(Long... keys) throws InterruptedException {
      assertEquals(Arrays.asList(keys), writes.poll(5, TimeUnit.SECONDS));
    }

    void expectIdle() throws InterruptedException {
      assertNull(
          "unchanged checkpoint was rewritten", writes.poll(8 * INTERVAL, TimeUnit.MILLISECONDS));
    }
  }

  @Test(timeout = 15000)
  public void noIdleRewritesAfterInsertOrDeleteButExplicitFlushStillWorks() throws Exception {
    try (Shared shared = shared();
        MemTableQueue queue = new MemTableQueue(shared, shared.getAllocator())) {
      Writer writer = new Writer(shared);
      try (Flusher ignored =
          new Flusher(
              "idle", shared, shared.getAllocator(), queue, new TableStorage(shared, writer))) {
        insert(queue, shared, 10, 20, 30);
        writer.expect(10L, 20L, 30L);
        writer.expectIdle();
        AreaSet<Long, Field> areas = new AreaSet<>();
        areas.add(ImmutableRangeSet.of(Range.singleton(20L)));
        queue.delete(areas);
        writer.expect(10L, 30L);
        writer.expectIdle();
        queue.flush();
        writer.expect(10L, 30L);
        writer.expectIdle();
        insert(queue, shared, 20);
        writer.expect(10L, 20L, 30L);
      }
    }
  }

  @Test(timeout = 15000)
  public void failedCheckpointRetriesWithoutAnotherWrite() throws Exception {
    AtomicInteger attempts = new AtomicInteger();
    try (Shared shared = shared();
        MemTableQueue queue = new MemTableQueue(shared, shared.getAllocator())) {
      Writer writer =
          new Writer(shared) {
            @Override
            public void flush(
                String name, TableMeta meta, Scanner<Long, Scanner<String, Object>> scanner)
                throws IOException {
              if (attempts.incrementAndGet() == 1) {
                throw new IOException("injected checkpoint failure");
              }
              super.flush(name, meta, scanner);
            }
          };
      try (Flusher ignored =
          new Flusher(
              "retry", shared, shared.getAllocator(), queue, new TableStorage(shared, writer))) {
        insert(queue, shared, 1, 2);
        writer.expect(1L, 2L);
        writer.expectIdle();
        assertEquals(2, attempts.get());
      }
    }
  }

  @Test(timeout = 15000)
  public void failureRetainsPreviousCheckpointUntilReplacementSucceeds() throws Exception {
    AtomicInteger attempts = new AtomicInteger();
    BlockingQueue<String> discarded = new LinkedBlockingQueue<>();
    try (Shared shared = Shared.of(StorageProperties.builder().build());
        MemTableQueue queue = new MemTableQueue(shared, shared.getAllocator())) {
      Writer writer =
          new Writer(shared) {
            @Override
            public void flush(
                String name, TableMeta meta, Scanner<Long, Scanner<String, Object>> scanner)
                throws IOException {
              if (attempts.incrementAndGet() == 2) {
                throw new IOException("injected replacement failure");
              }
              super.flush(name, meta, scanner);
            }

            @Override
            public void delete(String name) {
              discarded.add(name);
            }
          };
      TableStorage storage = new TableStorage(shared, writer);
      try (Flusher ignored = new Flusher("retain", shared, shared.getAllocator(), queue, storage)) {
        insert(queue, shared, 1);
        queue.checkpoint();
        writer.expect(1L);
        insert(queue, shared, 2);
        assertThrows(StorageRuntimeException.class, queue::checkpoint);
        assertNull(discarded.poll(200, TimeUnit.MILLISECONDS));
        queue.checkpoint();
        writer.expect(1L, 2L);
        assertEquals(storage.getTableName(0, "0"), discarded.poll(5, TimeUnit.SECONDS));
        queue.checkpoint();
        assertEquals(3, attempts.get());
      }
    }
  }

  @Test(timeout = 15000)
  public void archivedFlushFailureWakesCallersAndRetriesWithoutLosingRows() throws Exception {
    AtomicBoolean failWrites = new AtomicBoolean(true);
    CountDownLatch committed = new CountDownLatch(1);
    try (Shared shared = Shared.of(StorageProperties.builder().build());
        MemTableQueue queue = new MemTableQueue(shared, shared.getAllocator())) {
      Writer writer =
          new Writer(shared) {
            @Override
            public void flush(
                String name, TableMeta meta, Scanner<Long, Scanner<String, Object>> scanner)
                throws IOException {
              if (failWrites.get()) {
                throw new IOException("injected archive failure");
              }
              super.flush(name, meta, scanner);
            }
          };
      TableStorage storage =
          new TableStorage(shared, writer) {
            @Override
            public void commit(String table, AreaSet<Long, Field> tombstone) {
              if (tombstone.isEmpty()) {
                committed.countDown();
              }
            }
          };
      try (Flusher ignored =
          new Flusher("archive", shared, shared.getAllocator(), queue, storage)) {
        insert(queue, shared, 1, 2);
        queue.compact();
        assertThrows(StorageRuntimeException.class, queue::flush);
        assertEquals(1, committed.getCount());
        failWrites.set(false);
        writer.expect(1L, 2L);
        assertTrue(committed.await(5, TimeUnit.SECONDS));
        queue.flush();
        writer.expectIdle();
      }
    }
  }

  @Test(timeout = 15000)
  public void writeDuringCheckpointIsFlushedOnNextTick() throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    try (Shared shared = shared();
        MemTableQueue queue = new MemTableQueue(shared, shared.getAllocator())) {
      Writer writer =
          new Writer(shared) {
            @Override
            public void flush(
                String name, TableMeta meta, Scanner<Long, Scanner<String, Object>> scanner)
                throws IOException {
              started.countDown();
              try {
                assertTrue(release.await(5, TimeUnit.SECONDS));
              } catch (InterruptedException e) {
                throw new IOException(e);
              }
              super.flush(name, meta, scanner);
            }
          };
      try (Flusher ignored =
          new Flusher(
              "concurrent",
              shared,
              shared.getAllocator(),
              queue,
              new TableStorage(shared, writer))) {
        insert(queue, shared, 1);
        try {
          assertTrue(started.await(5, TimeUnit.SECONDS));
          insert(queue, shared, 2);
        } finally {
          release.countDown();
        }
        writer.expect(1L);
        writer.expect(1L, 2L);
        writer.expectIdle();
      }
    }
  }
}
