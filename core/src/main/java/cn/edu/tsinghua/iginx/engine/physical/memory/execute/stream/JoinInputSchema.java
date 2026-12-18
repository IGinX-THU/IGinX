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

import cn.edu.tsinghua.iginx.engine.physical.exception.InvalidOperatorParameterException;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.JoinLogicalSchema;
import java.util.LinkedHashMap;
import java.util.Map;

/** The visible names of one JOIN input, before either system key is demoted. */
final class JoinInputSchema {
  final Header header;
  final String prefix;
  final boolean missing;
  final Map<String, Integer> columns = new LinkedHashMap<>();

  JoinInputSchema(RowStream input, String prefix, JoinLogicalSchema schema, boolean left)
      throws PhysicalException {
    header = input.getHeader();
    this.prefix = prefix == null || prefix.isEmpty() ? "" : prefix + ".";
    boolean path =
        schema == null ? prefix != null : (left ? schema.isLeftPath() : schema.isRightPath());
    missing = path && header.hasKey() && header.getFields().isEmpty() && !input.hasNext();
    for (int i = 0; i < header.getFieldSize(); i++) {
      Field field = header.getField(i);
      if (field.isHidden()) {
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
