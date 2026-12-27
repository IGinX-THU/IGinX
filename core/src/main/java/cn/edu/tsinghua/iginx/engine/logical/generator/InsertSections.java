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

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.exception.UnconnectedStorageException;
import cn.edu.tsinghua.iginx.engine.shared.data.write.ColumnDataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawData;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RowDataView;
import cn.edu.tsinghua.iginx.engine.shared.operator.Insert;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.sql.statement.InsertStatement;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;

/** Slices the data of an insert by the fragments it is written to. */
final class InsertSections {

  private final RawData data;
  private final InsertStatement statement;
  private final BitSet[] remaining;

  private InsertSections(RawData data, InsertStatement statement) {
    this.data = data;
    this.statement = statement;
    // The same index space as the original bitmap, not the compacted non-null value array.
    remaining = new BitSet[data.getBitmaps().size()];
    for (int i = 0; i < remaining.length; i++) {
      remaining[i] = BitSet.valueOf(data.getBitmaps().get(i).getBytes());
    }
  }

  static List<Source> plan(
      InsertStatement statement, Iterable<List<FragmentMeta>> groups, WritePreflight preflight)
      throws PhysicalException {
    InsertSections sections = new InsertSections(statement.getRawData(), statement);
    List<Source> sources = new ArrayList<>();
    for (List<FragmentMeta> group : groups) {
      for (FragmentMeta fragment : group) {
        DataView view = sections.slice(fragment, preflight);
        if (view != null) {
          sources.add(new OperatorSource(new Insert(new FragmentSource(fragment), view)));
        }
      }
    }
    sections.requireCovered();
    return sources;
  }

  private void requireCovered() throws PhysicalException {
    for (int i = 0; i < remaining.length; i++) {
      int j = remaining[i].nextSetBit(0);
      if (j >= 0 && j < data.getBitmaps().get(i).getSize()) {
        int row = data.isRowData() ? i : j;
        int column = data.isRowData() ? j : i;
        throw new PhysicalException(
            "No fragment covers "
                + data.getPaths().get(column)
                + " at "
                + statement.describeKey(row));
      }
    }
  }

  private boolean claim(int row, int column) throws PhysicalException {
    int i = data.isRowData() ? row : column;
    int j = data.isRowData() ? column : row;
    if (!data.getBitmaps().get(i).get(j)) return false;
    if (!remaining[i].get(j)) {
      throw new PhysicalException(
          "Overlapping fragments cover "
              + data.getPaths().get(column)
              + " at "
              + statement.describeKey(row));
    }
    remaining[i].clear(j);
    return true;
  }

  /**
   * The part of the data that falls in the fragment, or null if there is none.
   *
   * <p>The fragments are looked up by the span of the data, [first path, last path] and [first key,
   * last key], so a fragment may overlap that span without holding any of its paths or keys: e.g. a
   * column shard lying between the paths of two tables written together, or a key shard between two
   * keys. Such a fragment gets no section; an empty view is invalid for the storage engines (a
   * bitmap view over zero paths or keys throws IllegalArgumentException).
   */
  static DataView of(FragmentMeta meta, RawData rawData) throws PhysicalException {
    return new InsertSections(rawData, null).slice(meta, null);
  }

  private DataView slice(FragmentMeta meta, WritePreflight preflight) throws PhysicalException {
    KeyInterval keyInterval = meta.getKeyInterval();
    ColumnsInterval columnsInterval = meta.getColumnsInterval();
    List<Long> insertTimes = data.getKeys();
    List<String> paths = data.getPaths();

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

    // A key may have values only on another column shard. Never expose an unsupported
    // leading timestamp to a driver that validates the entire view before looking at NULLs.
    int first = endKeyIndex;
    int last = startKeyIndex;
    for (int row = startKeyIndex; row < endKeyIndex; row++) {
      for (int column = startPathIndex; column < endPathIndex; column++) {
        if (claim(row, column)) {
          first = Math.min(first, row);
          last = row + 1;
        }
      }
    }
    if (first >= last) return null;
    if (preflight != null) {
      try {
        preflight.insert(meta, insertTimes.get(first), insertTimes.get(last - 1));
      } catch (UnconnectedStorageException e) {
        throw e;
      } catch (PhysicalException e) {
        throw new PhysicalException(e.getMessage() + " (" + statement.describeKey(first) + ")", e);
      }
    }
    if (data.isRowData()) {
      return new RowDataView(data, startPathIndex, endPathIndex, first, last);
    } else {
      return new ColumnDataView(data, startPathIndex, endPathIndex, first, last);
    }
  }
}
