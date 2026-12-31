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

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.ANNOTATION_MIN_KEY;

import cn.edu.tsinghua.iginx.metadata.IMetaManager;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.sql.statement.DataStatement;
import cn.edu.tsinghua.iginx.sql.statement.InsertStatement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

public abstract class AbstractPolicy implements IPolicy {
  protected AtomicBoolean needReAllocate = new AtomicBoolean(false);
  protected IMetaManager iMetaManager;

  @Override
  public void notify(DataStatement statement) {
    if (statement instanceof InsertStatement) {
      long lastKey = lastDataKey((InsertStatement) statement);
      if (lastKey != Long.MIN_VALUE) {
        iMetaManager.updateMaxActiveEndKey(lastKey);
      }
    }
  }

  /**
   * The last key of a batch that is not an annotation, or Long.MIN_VALUE if there is none.
   *
   * <p>Annotations are stored just below the key limit. They say nothing about where the data ends,
   * and counting them would leave no room for any later split.
   */
  private static long lastDataKey(InsertStatement insert) {
    List<Long> keys = insert.getKeys();
    for (int i = keys.size() - 1; i >= 0; i--) {
      if (keys.get(i) < ANNOTATION_MIN_KEY) {
        return keys.get(i);
      }
    }
    return Long.MIN_VALUE;
  }

  /**
   * The start of the fragments a scale-out adds, or Long.MAX_VALUE if no key is left above the data
   * or no data key is known yet.
   *
   * <p>A scale-out ends every active fragment, not only those of this batch. A late batch must not
   * cut them below keys that were already written, as those rows would no longer be readable.
   */
  protected long nextSplitKey(InsertStatement insert, long disorderMarginSeconds) {
    long lastKey = iMetaManager.getMaxActiveKey();
    if (lastKey == Long.MIN_VALUE) {
      lastKey = lastDataKey(insert);
    }
    if (lastKey == Long.MIN_VALUE) {
      return Long.MAX_VALUE;
    }
    for (FragmentMeta fragment : iMetaManager.getLatestFragmentMap().values()) {
      lastKey = Math.max(lastKey, fragment.getKeyInterval().getStartKey());
    }
    return Utils.nextSplitKey(lastKey, disorderMarginSeconds);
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
