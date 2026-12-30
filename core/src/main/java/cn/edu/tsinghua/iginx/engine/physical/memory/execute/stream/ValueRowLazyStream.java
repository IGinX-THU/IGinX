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
package cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.sql.statement.select.subclause.KeyClause;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/** Drops the rows that have no value in any of the given columns. */
public class ValueRowLazyStream extends UnaryLazyStream {

  private final int[] indexes;

  private Row nextRow;

  private ValueRowLazyStream(RowStream stream, List<String> columns) throws PhysicalException {
    super(stream);
    Header header = stream.getHeader();
    Set<String> names = new HashSet<>(columns);
    List<String> patterns =
        columns.stream().filter(StringUtils::isPattern).collect(Collectors.toList());
    indexes =
        IntStream.range(0, header.getFieldSize())
            .filter(
                i -> {
                  String name = header.getField(i).getName();
                  // a wildcard does not stand for the column with the row key
                  return names.contains(name)
                      || (!KeyClause.isInternal(name)
                          && patterns.stream()
                              .anyMatch(pattern -> StringUtils.match(name, pattern)));
                })
            .toArray();
  }

  /** If there are no columns, all rows remain. */
  public static RowStream filter(RowStream stream, List<String> columns) throws PhysicalException {
    return columns.isEmpty() ? stream : new ValueRowLazyStream(stream, columns);
  }

  @Override
  public Header getHeader() throws PhysicalException {
    return stream.getHeader();
  }

  @Override
  public boolean hasNext() throws PhysicalException {
    while (nextRow == null && stream.hasNext()) {
      Row row = stream.next();
      for (int index : indexes) {
        if (row.getValue(index) != null) {
          nextRow = row;
          break;
        }
      }
    }
    return nextRow != null;
  }

  @Override
  public Row next() throws PhysicalException {
    if (!hasNext()) {
      throw new IllegalStateException("row stream doesn't have more data!");
    }
    Row row = nextRow;
    nextRow = null;
    return row;
  }
}
