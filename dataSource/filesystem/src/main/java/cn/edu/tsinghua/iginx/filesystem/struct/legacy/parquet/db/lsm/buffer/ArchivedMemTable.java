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

import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.lsm.table.MemoryTable;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.util.AreaSet;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.NoexceptAutoCloseable;
import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.exception.StorageRuntimeException;
import com.google.common.collect.RangeSet;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import javax.annotation.WillCloseWhenClosed;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.util.Preconditions;
import org.apache.arrow.vector.types.pojo.Field;

public class ArchivedMemTable implements NoexceptAutoCloseable {
  private final MemTable memTable;
  private final Collection<NoexceptAutoCloseable> onClose;
  private final AreaSet<Long, Field> deleted = new AreaSet<>();
  private final CompletableFuture<Void> flushed = new CompletableFuture<>();
  private boolean snapshot = false;

  public ArchivedMemTable(
      @WillCloseWhenClosed MemTable memTable,
      @WillCloseWhenClosed Collection<NoexceptAutoCloseable> onClose) {
    this.memTable = Preconditions.checkNotNull(memTable);
    this.onClose = new ArrayList<>(onClose);
  }

  public synchronized MemoryTable snapshot(BufferAllocator allocator) {
    snapshot = true;
    memTable.compact();
    return memTable.snapshot(allocator);
  }

  public synchronized MemoryTable snapshot(
      List<Field> fields, RangeSet<Long> ranges, BufferAllocator allocator) {
    snapshot = true;
    memTable.compact();
    return memTable.snapshot(fields, ranges, allocator);
  }

  public synchronized AreaSet<Long, Field> getDeleted() {
    return AreaSet.create(deleted);
  }

  public synchronized void delete(AreaSet<Long, Field> ranges) {
    memTable.delete(ranges);
    if (snapshot) {
      deleted.addAll(ranges);
    }
  }

  void inherit(CompletableFuture<Void> pending) {
    flushed.whenComplete(
        (ignored, failure) -> {
          if (failure == null) {
            pending.complete(null);
          } else {
            pending.completeExceptionally(failure);
          }
        });
  }

  void fail(Throwable failure) {
    // Wake explicit flushes even if the disk remains unavailable. The archive and its
    // permit stay live until the retry succeeds, and new callers see the failure meanwhile.
    flushed.completeExceptionally(failure);
  }

  public void waitUntilClosed() throws InterruptedException {
    try {
      flushed.get();
    } catch (ExecutionException e) {
      throw new StorageRuntimeException("archived memtable flush failed", e.getCause());
    }
  }

  @Override
  public void close() {
    flushed.complete(null);
    memTable.close();
    onClose.forEach(NoexceptAutoCloseable::close);
  }
}
