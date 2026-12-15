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
package cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.db.lsm.buffer.chunk;

import cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.arrow.ArrowVectors;
import com.google.common.collect.RangeSet;
import java.util.BitSet;
import javax.annotation.WillCloseWhenClosed;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.IntVector;

@ThreadSafe
public class NoIndexChunk extends IndexedChunk {

  // Physical positions are stable until the chunk is sealed. A later insert of the same key
  // gets a fresh position, so it is not hidden by a previous delete.
  private final BitSet deleted = new BitSet();

  public NoIndexChunk(@WillCloseWhenClosed Chunk chunk, BufferAllocator allocator) {
    super(chunk, allocator);
  }

  @Override
  protected IntVector indexOf(Snapshot snapshot, BufferAllocator allocator) {
    if (deleted.isEmpty() && ArrowVectors.isStrictlyOrdered(snapshot.keys)) {
      return null;
    }

    IntVector indexes = ArrowVectors.stableSortIndexes(snapshot.keys, allocator);
    ArrowVectors.dedupSortedIndexes(snapshot.keys, indexes);
    if (!deleted.isEmpty()) {
      ArrowVectors.filter(indexes, i -> !deleted.get(i));
    }
    return indexes;
  }

  @Override
  protected void updateIndex(Snapshot data, int offset) {}

  @Override
  protected void deleteIndex(RangeSet<Long> rangeSet) {
    BigIntVector keyVector = (BigIntVector) keys;
    for (int i = 0; i < keyVector.getValueCount(); i++) {
      if (rangeSet.contains(keyVector.get(i))) {
        deleted.set(i);
      }
    }
  }
}
