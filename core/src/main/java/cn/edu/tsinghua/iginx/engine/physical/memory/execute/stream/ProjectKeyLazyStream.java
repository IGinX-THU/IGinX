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

import static cn.edu.tsinghua.iginx.engine.shared.Constants.RESERVED_COLS;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalTaskExecuteFailureException;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.ProjectKey;
import cn.edu.tsinghua.iginx.thrift.ColumnRole;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class ProjectKeyLazyStream extends UnaryLazyStream {

  private final ProjectKey projectKey;

  /** The keys so far, so that values that replace the row key cannot identify several rows. */
  private final Set<Object> keys = new HashSet<>();

  private Header header;

  private int keyIndex = -1;

  /** The input columns that remain columns of the result. */
  private int[] indexes;

  private Row nextRow;

  public ProjectKeyLazyStream(ProjectKey projectKey, RowStream stream) {
    super(stream);
    this.projectKey = projectKey;
  }

  @Override
  public Header getHeader() throws PhysicalException {
    if (header == null) {
      header = createHeader(stream.getHeader());
    }
    return header;
  }

  private Header createHeader(Header input) {
    List<Field> fields = new ArrayList<>();
    List<ColumnRole> roles = new ArrayList<>();
    List<Integer> remaining = new ArrayList<>();
    int reserved = 0;
    for (int i = 0; i < input.getFieldSize(); i++) {
      Field field = input.getField(i);
      if (field.getName().equals(projectKey.getKeyColumn())) {
        keyIndex = i;
        if (projectKey.getKeyType() == ProjectKey.KeyType.Checked) {
          roles.add(field.getRole());
          fields.add(new Field(field.getName(), DataType.LONG, field.getTags()));
          remaining.add(i);
          continue;
        }
        // A leading key also precedes the window columns that a query does not mention.
        roles.add(reserved == roles.size() ? 0 : roles.size(), ColumnRole.ROW_KEY);
        continue;
      }
      if (field.getName().equals(projectKey.getSourceKeyColumn())) {
        field = field.renamed(Field.KEY.getName());
        roles.add(ColumnRole.SOURCE_KEY);
      } else {
        reserved += RESERVED_COLS.contains(field.getName()) ? 1 : 0;
        roles.add(field.getRole());
      }
      fields.add(field);
      remaining.add(i);
    }
    indexes = remaining.stream().mapToInt(Integer::intValue).toArray();
    Field key = null;
    if (keyIndex >= 0) {
      key = Field.KEY;
      if (projectKey.getKeyType() == ProjectKey.KeyType.Checked) {
        roles.add(0, ColumnRole.ROW_KEY);
      }
    } else if (projectKey.getKeyColumn() != null) {
      // Without the column, which no source has, the rows keep the key that they have.
      key = input.hasKey() ? input.getKey() : null;
      if (key != null) {
        roles.add(0, ColumnRole.ROW_KEY);
      }
    } else if (projectKey.getKeyType() == ProjectKey.KeyType.Unchanged && input.hasKey()) {
      key = input.getKey();
      roles.add(0, ColumnRole.ROW_KEY);
    }
    boolean retainAllNullRows = projectKey.isRetainAllNullRows() || fields.isEmpty();
    return new Header(key, fields, roles, retainAllNullRows);
  }

  @Override
  public boolean hasNext() throws PhysicalException {
    Header header = getHeader();
    while (nextRow == null && stream.hasNext()) {
      Row row = convert(stream.next());
      if (header.isRetainAllNullRows() || !row.isEmpty()) {
        nextRow = row;
      }
    }
    return nextRow != null;
  }

  private Row convert(Row row) throws PhysicalException {
    Object[] values = new Object[indexes.length];
    for (int i = 0; i < indexes.length; i++) {
      values[i] = row.getValue(indexes[i]);
    }
    if (keyIndex < 0) {
      return header.hasKey() ? new Row(header, row.getKey(), values) : new Row(header, values);
    }
    if (projectKey.getKeyType() == ProjectKey.KeyType.Selected) {
      return new Row(header, (Long) row.getValue(keyIndex), values);
    }
    long key = toKey(row.getValue(keyIndex));
    if (!keys.add(identify(key, row))) {
      throw new PhysicalTaskExecuteFailureException("duplicated key found: " + key);
    }
    if (projectKey.getKeyType() == ProjectKey.KeyType.Checked) {
      for (int i = 0; i < indexes.length; i++) {
        values[i] = indexes[i] == keyIndex ? (Object) key : values[i];
      }
    }
    return new Row(header, key, values);
  }

  private Object identify(long key, Row row) {
    if (projectKey.getGroupColumns().isEmpty()) {
      return key;
    }
    List<Object> identity = new ArrayList<>();
    identity.add(key);
    projectKey.getGroupColumns().forEach(column -> identity.add(row.getAsValue(column)));
    return identity;
  }

  private static long toKey(Object value) throws PhysicalException {
    long key;
    if (value instanceof Long || value instanceof Integer) {
      key = ((Number) value).longValue();
    } else if (value instanceof Boolean) {
      key = (Boolean) value ? 1L : 0L;
    } else if (value instanceof Double || value instanceof Float) {
      double number = ((Number) value).doubleValue();
      // Long.MAX_VALUE rounds up to 2^63 as a double. Test the open upper bound explicitly.
      if (!Double.isFinite(number) || number < -0x1p63 || number >= 0x1p63) {
        throw new PhysicalTaskExecuteFailureException(
            "The number " + number + " is outside the AS KEY range.");
      }
      key = Math.round(number);
    } else if (value instanceof byte[]) {
      String text = new String((byte[]) value, StandardCharsets.UTF_8);
      try {
        key = Long.parseLong(text);
      } catch (NumberFormatException e) {
        throw new PhysicalTaskExecuteFailureException(
            "The value '" + text + "' is not a valid integer for AS KEY.");
      }
    } else {
      throw new PhysicalTaskExecuteFailureException(
          "The value " + value + " is not valid for AS KEY.");
    }
    if (key == Row.NON_EXISTED_KEY || key == Long.MAX_VALUE) {
      throw new PhysicalTaskExecuteFailureException(
          "The value " + key + " is reserved and cannot be used as a row key.");
    }
    return key;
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
