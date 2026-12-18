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
package cn.edu.tsinghua.iginx.engine.logical.generator;

import cn.edu.tsinghua.iginx.engine.shared.data.write.ColumnDataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawData;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RowDataView;
import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import java.util.List;

/** Slices the data of an insert by the fragments it is written to. */
final class InsertSections {

  private InsertSections() {}

  /**
   * The part of the data that falls in the fragment, or null if there is none.
   *
   * <p>The fragments are looked up by the span of the data, [first path, last path] and [first key,
   * last key], so a fragment may overlap that span without holding any of its paths or keys: e.g. a
   * column shard lying between the paths of two tables written together, or a key shard between two
   * keys. Such a fragment gets no section; an empty view is invalid for the storage engines (a
   * bitmap view over zero paths or keys throws IllegalArgumentException).
   */
  static DataView of(FragmentMeta meta, RawData rawData) {
    KeyInterval keyInterval = meta.getKeyInterval();
    ColumnsInterval columnsInterval = meta.getColumnsInterval();
    List<Long> insertTimes = rawData.getKeys();
    List<String> paths = rawData.getPaths();

    // time overlap doesn't exist.
    if (keyInterval.getStartKey() > insertTimes.get(insertTimes.size() - 1)
        || keyInterval.getEndKey() <= insertTimes.get(0)) {
      return null;
    }

    // path overlap doesn't exist.
    if (columnsInterval.getStartColumn() != null
        && columnsInterval.getStartColumn().compareTo(paths.get(paths.size() - 1)) > 0) return null;
    if (columnsInterval.getEndColumn() != null
        && columnsInterval.getEndColumn().compareTo(paths.get(0)) <= 0) {
      return null;
    }

    int startKeyIndex = 0;
    while (keyInterval.getStartKey() > insertTimes.get(startKeyIndex)) startKeyIndex++;
    int endKeyIndex = startKeyIndex;
    while (endKeyIndex < insertTimes.size()
        && keyInterval.getEndKey() > insertTimes.get(endKeyIndex)) endKeyIndex++;

    int startPathIndex = 0;
    if (columnsInterval.getStartColumn() != null) {
      while (columnsInterval.getStartColumn().compareTo(paths.get(startPathIndex)) > 0)
        startPathIndex++;
    }
    int endPathIndex = startPathIndex;
    if (columnsInterval.getEndColumn() != null) {
      while (endPathIndex < paths.size()
          && columnsInterval.getEndColumn().compareTo(paths.get(endPathIndex)) > 0) endPathIndex++;
    } else {
      endPathIndex = paths.size();
    }

    // the spans overlap, but no path (or no key) of the data falls in the fragment
    if (startKeyIndex >= endKeyIndex || startPathIndex >= endPathIndex) {
      return null;
    }

    if (rawData.isRowData()) {
      return new RowDataView(rawData, startPathIndex, endPathIndex, startKeyIndex, endKeyIndex);
    } else {
      return new ColumnDataView(rawData, startPathIndex, endPathIndex, startKeyIndex, endKeyIndex);
    }
  }
}
