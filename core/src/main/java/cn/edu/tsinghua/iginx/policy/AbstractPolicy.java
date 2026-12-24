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
package cn.edu.tsinghua.iginx.policy;

import cn.edu.tsinghua.iginx.metadata.IMetaManager;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.sql.statement.DataStatement;
import cn.edu.tsinghua.iginx.sql.statement.InsertStatement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public abstract class AbstractPolicy implements IPolicy {
  protected AtomicBoolean needReAllocate = new AtomicBoolean(false);
  protected IMetaManager iMetaManager;
  // A scale-out ends all active column partitions, not just the ones in this batch.
  private final AtomicLong maxNotifiedKey = new AtomicLong(Long.MIN_VALUE);

  @Override
  public void notify(DataStatement statement) {
    if (statement instanceof InsertStatement) {
      long lastKey = ((InsertStatement) statement).getEndKey();
      maxNotifiedKey.accumulateAndGet(lastKey, Math::max);
      iMetaManager.updateMaxActiveEndKey(lastKey);
    }
  }

  protected long nextSplitKey(InsertStatement insert, long disorderMarginSeconds) {
    // Apply the disorder margin once. The manager rechecks the proposal under the fragment lock.
    long maxKey = Math.max(maxNotifiedKey.get(), insert.getEndKey());
    return Utils.nextSplitKey(maxKey, disorderMarginSeconds);
  }

  protected List<Long> generateStorageEngineIdList(int startIndex, int num) {
    List<Long> storageEngineIdList = new ArrayList<>();
    List<StorageEngineMeta> storageEngines = iMetaManager.getWritableStorageEngineList();

    if (storageEngines.size() < num) {
      throw new IllegalArgumentException("not enough storage engines for replication");
    }

    for (int i = startIndex; i < startIndex + num; i++) {
      storageEngineIdList.add(storageEngines.get(i % storageEngines.size()).getId());
    }
    return storageEngineIdList;
  }

  @Override
  public boolean isNeedReAllocate() {
    return needReAllocate.getAndSet(false);
  }

  @Override
  public void setNeedReAllocate(boolean needReAllocate) {
    this.needReAllocate.set(needReAllocate);
  }
}
