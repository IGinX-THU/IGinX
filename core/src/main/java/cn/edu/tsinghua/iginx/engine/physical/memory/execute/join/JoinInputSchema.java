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
package cn.edu.tsinghua.iginx.engine.physical.memory.execute.join;

import cn.edu.tsinghua.iginx.engine.physical.exception.InvalidOperatorParameterException;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.storage.domain.Column;
import cn.edu.tsinghua.iginx.engine.physical.storage.execute.StoragePhysicalTaskExecutor;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.JoinLogicalSchema;
import cn.edu.tsinghua.iginx.engine.shared.operator.JoinLogicalSchema.InputScan;
import cn.edu.tsinghua.iginx.engine.shared.operator.ShowColumns;
import cn.edu.tsinghua.iginx.engine.shared.source.GlobalSource;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The ordinary columns of one input, indexed by their visible relative paths. */
final class JoinInputSchema {
  final Header header;
  final String prefix;
  final boolean missing;
  final Map<String, Integer> columns = new LinkedHashMap<>();

  JoinInputSchema(RowStream input, String prefix, JoinLogicalSchema schema, boolean left)
      throws PhysicalException {
    Header actual = input.getHeader();
    this.prefix = prefix == null || prefix.isEmpty() ? "" : prefix + ".";
    InputScan scan = schema == null ? null : schema.getInputScan(left);
    boolean path = schema == null ? prefix != null : scan != null;
    // WHERE KEY adds internal fields even to a missing storage path. A
    // key-only derived table, in contrast, still has a known schema.
    boolean empty =
        path
            && actual.hasKey()
            && actual.getFields().stream().allMatch(Header::isInternal)
            && !input.hasNext();
    if (empty && scan != null && scan.isNarrow()) {
      actual = resolveEmptyScan(scan, this.prefix, actual);
    }
    header = actual;
    for (int i = 0; i < header.getFieldSize(); i++) {
      Field field = header.getField(i);
      if (header.isJoinKey(field) || Header.isInternal(field)) {
        continue;
      }
      String name = field.getName();
      if (left && schema != null && this.prefix.isEmpty()) {
        name = schema.getLeftRelativePath(name);
      } else if (name.startsWith(this.prefix)) {
        name = name.substring(this.prefix.length());
      }
      // Two visible columns with the same relative path are legal until USING
      // or NATURAL actually tries to bind that path.
      columns.merge(name, i, (a, b) -> -1);
    }
    missing = empty && columns.isEmpty();
  }

  // A zero-column narrow scan cannot distinguish a missing table from a misspelled ON
  // column. Only in this case consult the original, unfiltered schema, before aliasing.
  private static Header resolveEmptyScan(InputScan scan, String alias, Header input)
      throws PhysicalException {
    String prefix = scan.prefix + ".";
    ShowColumns show =
        new ShowColumns(
            new GlobalSource(), Collections.singleton(prefix + "*"), null, Integer.MAX_VALUE, 0);
    Iterator<Column> columns = StoragePhysicalTaskExecutor.getInstance().iterateColumns(show);
    List<Field> fields = new ArrayList<>(input.getFields());
    while (columns.hasNext()) {
      Column column = columns.next();
      if (column.getPath().startsWith(prefix)) {
        fields.add(
            new Field(
                alias + column.getPath().substring(prefix.length()),
                column.getDataType(),
                column.getTags()));
      }
    }
    return new Header(Field.KEY, fields);
  }

  int resolve(String name) throws InvalidOperatorParameterException {
    Integer index = columns.get(name);
    if (index != null && index < 0) {
      throw new InvalidOperatorParameterException("Ambiguous join column: " + name);
    }
    if (index == null && !missing) {
      throw new InvalidOperatorParameterException("Table has no path: " + prefix + name);
    }
    return index == null ? -1 : index;
  }

  boolean missingPath(String name) {
    return missing && name.startsWith(prefix);
  }
}
