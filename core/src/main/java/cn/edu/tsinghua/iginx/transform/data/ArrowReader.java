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
package cn.edu.tsinghua.iginx.transform.data;

import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.function.udf.utils.PythonColumns;
import cn.edu.tsinghua.iginx.transform.utils.TypeUtils;
import java.util.ArrayList;
import java.util.List;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;

public class ArrowReader extends AbstractBatchReader {

  private final VectorSchemaRoot root;

  private final Header header;

  private final BigIntVector keys;

  private int offset = 0;

  public ArrowReader(VectorSchemaRoot root, int batchSize) {
    super(batchSize);
    this.root = root;
    Schema schema = root.getSchema();
    String marker = schema.getCustomMetadata().get(BatchData.ARROW_KEY_INDEX);
    if ("0".equals(marker)) {
      if (schema.getFields().isEmpty() || !(root.getVector(0) instanceof BigIntVector)) {
        throw new IllegalArgumentException("Arrow row key must be a leading LONG column.");
      }
      keys = (BigIntVector) root.getVector(0);
    } else if (marker == null || "-1".equals(marker)) {
      keys = null;
    } else {
      throw new IllegalArgumentException("Unsupported Arrow row key index: " + marker);
    }

    List<Field> fields = new ArrayList<>();
    for (int i = keys == null ? 0 : 1; i < schema.getFields().size(); i++) {
      org.apache.arrow.vector.types.pojo.Field field = schema.getFields().get(i);
      // Unmarked, external Arrow schemas carry literal names, not Python wire tokens.
      String name = marker == null ? field.getName() : PythonColumns.decodeValue(field.getName());
      fields.add(new Field(name, TypeUtils.arrowTypeToDataType(field.getType())));
    }
    header = new Header(keys == null ? null : Field.KEY, fields);
  }

  @Override
  protected Header readHeader() {
    return header;
  }

  @Override
  protected boolean hasNextRow() {
    return offset < root.getRowCount();
  }

  @Override
  protected Row nextRow() {
    int row = offset++;
    Object[] values = new Object[header.getFieldSize()];
    for (int i = 0; i < values.length; i++) {
      FieldVector vector = root.getVector(i + (keys == null ? 0 : 1));
      values[i] =
          vector instanceof VarCharVector
              ? ((VarCharVector) vector).get(row)
              : vector.getObject(row);
    }
    if (keys != null && keys.isNull(row)) {
      throw new IllegalArgumentException("Arrow row key must not be null.");
    }
    return keys == null ? new Row(header, values) : new Row(header, keys.get(row), values);
  }

  @Override
  public void close() {
    root.close();
  }
}
