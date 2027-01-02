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

import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.function.udf.utils.PythonColumns;
import cn.edu.tsinghua.iginx.thrift.ColumnRole;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.transform.utils.TypeUtils;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;

public class BatchData {

  static final String ARROW_KEY_INDEX = "iginx.row_key_index";

  private final List<Row> rowList;

  private final Header header;

  private final boolean explicitKeyLabel;

  public BatchData(Header header) {
    this(header, false);
  }

  BatchData(Header header, boolean explicitKeyLabel) {
    this.rowList = new ArrayList<>();
    this.header = header;
    this.explicitKeyLabel = explicitKeyLabel;
  }

  public void appendRow(Row row) {
    rowList.add(row);
  }

  // Pemja materializes a returned key as a value for temporary-table writes. Preserve its wire
  // token across chained Python stages without turning it into an independent Row.key.
  public boolean hasPythonKey() {
    return header.hasKey()
        || (header.getFieldSize() > 0
            && header.getField(0).getRole() == ColumnRole.SOURCE_KEY
            && PythonColumns.KEY.equals(header.getField(0).getFullName()));
  }

  public List<String> getPythonColumnNames() {
    return getColumnNames(false);
  }

  List<String> getExportColumnNames() {
    return getColumnNames(true);
  }

  private List<String> getColumnNames(boolean forExport) {
    List<String> names = new ArrayList<>();
    // A transformer can explicitly label a computed value "key" after dropping the input key.
    // Preserve that spelling only for text output, never as key provenance for another stage.
    if (hasPythonKey() || (forExport && explicitKeyLabel)) {
      names.add(PythonColumns.KEY);
    }
    int start = !header.hasKey() && !names.isEmpty() ? 1 : 0;
    for (int i = start; i < header.getFieldSize(); i++) {
      String name = header.getField(i).getFullName();
      // CSV auto-detection, unlike the Python wire protocol, is case-insensitive.
      names.add(
          forExport && PythonColumns.KEY.equalsIgnoreCase(name)
              ? "`" + name + "`"
              : PythonColumns.encodeValue(name));
    }
    return names;
  }

  public VectorSchemaRoot wrapAsVectorSchemaRoot() {
    RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);

    List<FieldVector> vectors = new ArrayList<>();
    if (header.hasKey()) {
      vectors.add(new BigIntVector(PythonColumns.KEY, allocator));
    }
    header
        .getFields()
        .forEach(
            field -> {
              vectors.add(
                  TypeUtils.getFieldVectorByType(
                      PythonColumns.encodeValue(field.getFullName()), field.getType(), allocator));
            });

    List<Field> fields = new ArrayList<>();
    for (int i = 0; i < rowList.size(); i++) {
      Row row = rowList.get(i);

      int colOffset = 0;
      if (header.hasKey()) {
        TypeUtils.setValue(vectors.get(colOffset), i, DataType.LONG, row.getKey());
        colOffset++;
      }

      Object[] rowData = row.getValues();
      for (int j = 0; j < rowData.length; j++) {
        Object value = rowData[j];
        if (value != null) {
          DataType type = header.getField(j).getType();
          if (type == DataType.BINARY && value instanceof String) {
            value = ((String) value).getBytes(StandardCharsets.UTF_8);
          }
          TypeUtils.setValue(vectors.get(colOffset + j), i, type, value);
        }
      }
    }

    vectors.forEach(
        valueVectors -> {
          valueVectors.setValueCount(rowList.size());
          fields.add(valueVectors.getField());
        });

    Schema schema =
        new Schema(fields, Collections.singletonMap(ARROW_KEY_INDEX, header.hasKey() ? "0" : "-1"));
    return new VectorSchemaRoot(schema, vectors, rowList.size());
  }

  public List<Row> getRowList() {
    return rowList;
  }

  public Header getHeader() {
    return header;
  }
}
