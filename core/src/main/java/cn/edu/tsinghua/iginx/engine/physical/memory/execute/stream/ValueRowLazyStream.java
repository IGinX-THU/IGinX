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
import java.util.BitSet;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/** Drops the rows that have no value in any of the columns that a query selects. */
public class ValueRowLazyStream extends UnaryLazyStream {

  private final BitSet indexes;

  private Row nextRow;

  private ValueRowLazyStream(RowStream stream, Predicate<String> isSelected)
      throws PhysicalException {
    super(stream);
    Header header = stream.getHeader();
    indexes =
        IntStream.range(0, header.getFieldSize())
            .filter(i -> isSelected.test(header.getField(i).getName()))
            .collect(BitSet::new, BitSet::set, BitSet::or);
  }

  /** If there are no columns, all rows remain. */
  public static RowStream filter(RowStream stream, List<String> columns) throws PhysicalException {
    if (columns.isEmpty()) {
      return stream;
    }
    Set<String> names = new HashSet<>(columns);
    List<String> patterns =
        columns.stream().filter(StringUtils::isPattern).collect(Collectors.toList());
    return new ValueRowLazyStream(
        stream,
        name ->
            // a wildcard does not stand for the column with the row key
            names.contains(name)
                || (!KeyClause.isInternal(name)
                    && patterns.stream().anyMatch(pattern -> StringUtils.match(name, pattern))));
  }

  /** The query selects all columns but the given ones. If they are null, all rows remain. */
  public static RowStream filterOthers(RowStream stream, Set<String> columns)
      throws PhysicalException {
    return columns == null
        ? stream
        : new ValueRowLazyStream(stream, name -> !columns.contains(name));
  }

  @Override
  public Header getHeader() throws PhysicalException {
    return stream.getHeader();
  }

  @Override
  public boolean hasNext() throws PhysicalException {
    while (nextRow == null && stream.hasNext()) {
      Row row = stream.next();
      Object[] values = row.getValues();
      for (int i = indexes.nextSetBit(0);
          i >= 0 && i < values.length;
          i = indexes.nextSetBit(i + 1)) {
        if (values[i] != null) {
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
