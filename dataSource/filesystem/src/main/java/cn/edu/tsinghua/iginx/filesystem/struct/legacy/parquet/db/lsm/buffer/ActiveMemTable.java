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

import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.lsm.buffer.chunk.Chunk;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.lsm.buffer.conflict.ConflictResolver;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.lsm.table.MemoryTable;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.util.AreaSet;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.util.iterator.Scanner;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.Awaitable;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.NoexceptAutoCloseable;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.Shared;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.arrow.ArrowFields;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.exception.StorageRuntimeException;
import com.google.common.collect.RangeSet;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.util.Preconditions;
import org.apache.arrow.vector.types.pojo.Field;

public class ActiveMemTable {

  private final ReentrantReadWriteLock switchTableLock = new ReentrantReadWriteLock(true);
  private final ReentrantLock createLock = new ReentrantLock(true);
  private final ReentrantReadWriteLock flushLock = new ReentrantReadWriteLock(true);

  private final Shared shared;
  private final BufferAllocator allocator;
  private final ConflictResolver resolver;

  private long activeId = 0;
  private BufferAllocator activeAllocator = null;
  private MemTable activeTable = null;
  private final AtomicLong changes = new AtomicLong();
  private final AtomicLong checkpointed = new AtomicLong();
  private final NavigableMap<Long, CompletableFuture<Void>> awaiting = new TreeMap<>();
  // A completed checkpoint stays on disk until its successor succeeds or the table is archived.
  private CountDownLatch retained;

  ActiveMemTable(Shared shared, BufferAllocator allocator) {
    this.shared = Preconditions.checkNotNull(shared);
    this.allocator = Preconditions.checkNotNull(allocator);
    this.resolver = shared.getStorageProperties().getWriteBufferConflictResolverType().create();
  }

  public boolean isOverloaded() {
    switchTableLock.readLock().lock();
    try {
      return activeAllocator != null
          && activeAllocator.getAllocatedMemory()
              >= shared.getStorageProperties().getWriteBufferSize();
    } finally {
      switchTableLock.readLock().unlock();
    }
  }

  public void store(Iterable<Chunk.Snapshot> data) {
    switchTableLock.readLock().lock();
    try {
      createMemtableIfNotExist();
      resolver.append(activeTable, data);
    } finally {
      // Publish after the writes, including any partial append. A concurrent checkpoint
      // can only acknowledge changes that were already visible when it was requested.
      changes.incrementAndGet();
      switchTableLock.readLock().unlock();
    }
  }

  private void createMemtableIfNotExist() {
    createLock.lock();
    try {
      if (activeTable == null) {
        assert activeAllocator == null;
        String name =
            String.join(
                "-", allocator.getName(), MemTable.class.getSimpleName(), String.valueOf(activeId));
        activeAllocator = allocator.newChildAllocator(name, 0, Long.MAX_VALUE);
        activeTable =
            new MemTable(
                shared.getStorageProperties().getWriteBufferChunkFactory(),
                activeAllocator,
                shared.getStorageProperties().getWriteBufferChunkValuesMax(),
                shared.getStorageProperties().getWriteBufferChunkValuesMin());
      }
    } finally {
      createLock.unlock();
    }
  }

  boolean needsCheckpoint() {
    return changes.get() != checkpointed.get();
  }

  public Awaitable flush() {
    flushLock.writeLock().lock();
    try {
      long version = changes.get();
      switchTableLock.readLock().lock();
      try {
        if (activeTable == null) {
          return () -> {};
        }
      } finally {
        switchTableLock.readLock().unlock();
      }
      CompletableFuture<Void> completion = new CompletableFuture<>();
      awaiting.put(activeId++, completion);
      return () -> {
        try {
          completion.get();
          checkpointed.accumulateAndGet(version, Math::max);
        } catch (ExecutionException e) {
          throw new StorageRuntimeException("memtable flush failed", e.getCause());
        }
      };
    } finally {
      flushLock.writeLock().unlock();
    }
  }

  /** Wait until another memtable may be archived; see {@link #archiveWithPermit}. */
  public void acquireArchivePermit() throws InterruptedException {
    shared.getMemTablePermits().acquire();
  }

  /**
   * Archive the active memtable, if any, with a permit taken by {@link #acquireArchivePermit},
   * which the archived memtable releases when closed (or this method at once if there is none).
   */
  public Map<Long, ArchivedMemTable> archiveWithPermit() {
    flushLock.writeLock().lock();
    switchTableLock.writeLock().lock();
    try {
      if (activeTable == null) {
        shared.getMemTablePermits().release();
        return Collections.emptyMap();
      }
      Map<Long, ArchivedMemTable> result = new HashMap<>();
      List<NoexceptAutoCloseable> onClose = new ArrayList<>();
      if (retained != null) {
        onClose.add(retained::countDown);
        retained = null;
      }
      onClose.add(activeAllocator::close);
      onClose.add(() -> shared.getMemTablePermits().release());
      ArchivedMemTable archive = new ArchivedMemTable(activeTable, onClose);
      awaiting.values().forEach(archive::inherit);
      result.put(activeId++, archive);
      awaiting.clear();
      activeTable = null;
      activeAllocator = null;
      // The archive was independently published for flushing by compact().
      checkpointed.set(changes.get());
      return result;
    } finally {
      switchTableLock.writeLock().unlock();
      flushLock.writeLock().unlock();
    }
  }

  public MemoryTable snapshot(long id, BufferAllocator allocator) {
    flushLock.readLock().lock();
    try {
      if (awaiting.containsKey(id)) {
        switchTableLock.readLock().lock();
        try {
          return activeTable.snapshot(allocator);
        } finally {
          switchTableLock.readLock().unlock();
        }
      } else {
        return MemoryTable.empty();
      }
    } finally {
      flushLock.readLock().unlock();
    }
  }

  public Long newestKey(long idAtLeast) {
    flushLock.readLock().lock();
    try {
      if (!awaiting.isEmpty()) {
        long id = awaiting.lastKey();
        if (id >= idAtLeast) {
          return id;
        }
      }
      return null;
    } finally {
      flushLock.readLock().unlock();
    }
  }

  public boolean eliminate(long id) throws InterruptedException {
    CountDownLatch latch = null;
    flushLock.writeLock().lock();
    try {
      if (awaiting.containsKey(id)) {
        if (retained != null) {
          retained.countDown();
        }
        latch = new CountDownLatch(1);
        retained = latch;
        finishRequests(id, null);
      }
    } finally {
      flushLock.writeLock().unlock();
    }
    if (latch != null) {
      latch.await();
    }
    return latch != null;
  }

  public void fail(long id, Throwable failure) {
    flushLock.writeLock().lock();
    try {
      if (awaiting.containsKey(id)) {
        finishRequests(id, failure);
      }
    } finally {
      flushLock.writeLock().unlock();
    }
  }

  // The dispatcher can coalesce several outstanding requests into the newest one.
  private void finishRequests(long id, Throwable failure) {
    SortedMap<Long, CompletableFuture<Void>> requests = awaiting.headMap(id, true);
    for (CompletableFuture<Void> request : requests.values()) {
      if (failure == null) {
        request.complete(null);
      } else {
        request.completeExceptionally(failure);
      }
    }
    requests.clear();
  }

  public void delete(AreaSet<Long, Field> areas) {
    switchTableLock.readLock().lock();
    try {
      if (activeTable != null) {
        try {
          activeTable.delete(areas);
        } finally {
          changes.incrementAndGet();
        }
      }
    } finally {
      switchTableLock.readLock().unlock();
    }
  }

  public void reset() {
    flushLock.writeLock().lock();
    switchTableLock.writeLock().lock();
    try {
      resolver.reset();
      if (activeTable != null) {
        activeTable.close();
        activeAllocator.close();
      }
      activeId = 0;
      checkpointed.set(changes.get());
      activeTable = null;
      activeAllocator = null;
      awaiting.values().forEach(future -> future.complete(null));
      awaiting.clear();
      if (retained != null) {
        retained.countDown();
        retained = null;
      }
    } finally {
      switchTableLock.writeLock().unlock();
      flushLock.writeLock().unlock();
    }
  }

  public void scan(
      List<Field> fields,
      RangeSet<Long> ranges,
      BufferAllocator allocator,
      Consumer<Scanner<Long, Scanner<String, Object>>> consumer)
      throws IOException {
    switchTableLock.readLock().lock();
    try {
      if (activeTable != null) {
        Set<String> innerFields = ArrowFields.toInnerFields(fields);
        try (MemoryTable table = activeTable.snapshot(fields, ranges, allocator)) {
          consumer.accept(table.scan(innerFields, ranges));
        }
      }
    } finally {
      switchTableLock.readLock().unlock();
    }
  }
}
