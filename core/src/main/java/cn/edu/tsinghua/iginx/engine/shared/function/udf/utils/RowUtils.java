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
package cn.edu.tsinghua.iginx.engine.shared.function.udf.utils;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.utils.DataTypeUtils;
import cn.edu.tsinghua.iginx.utils.TypeConverter;
import java.util.ArrayList;
import java.util.List;

public class RowUtils {

  private final Header header;
  private final int valueOffset;
  private final long inheritedKey;

  /** Only a UDTF inherits the input key when the Python result omits the reserved slot. */
  private RowUtils(List<List<Object>> res, String funcName, Row inheritFrom) {
    List<Object> names = res.get(0);
    List<Object> types = res.get(1);
    if (names.size() != types.size()) {
      throw new IllegalArgumentException("Python UDF names and types must have the same width.");
    }
    // Inspect the typed wire token before unescaping ordinary names. The first value of
    // a keyless input may be a null placeholder echoed by a positional Python function.
    boolean reserved = !names.isEmpty() && PythonColumns.KEY.equals(names.get(0));
    boolean keySlot = reserved && "LONG".equalsIgnoreCase((String) types.get(0));
    boolean placeholder = reserved && PythonColumns.NO_KEY_TYPE.equals(types.get(0));
    valueOffset = keySlot || placeholder ? 1 : 0;
    boolean inherit = inheritFrom != null && inheritFrom.getHeader().hasKey();
    inheritedKey = inherit ? inheritFrom.getKey() : Row.NON_EXISTED_KEY;
    List<Field> targetFields = new ArrayList<>();
    for (int i = valueOffset; i < names.size(); i++) {
      String resColumnName = PythonColumns.decodeValue((String) names.get(i));
      if (resColumnName.matches(".*[(].*[)]")) {
        resColumnName = funcName + resColumnName.substring(resColumnName.indexOf('('));
      }
      targetFields.add(
          new Field(resColumnName, DataTypeUtils.getDataTypeFromString((String) types.get(i))));
    }
    header = new Header(keySlot || inherit ? Field.KEY : null, targetFields);
  }

  public static Row readRow(List<List<Object>> res, String funcName, Row inheritFrom) {
    return new RowUtils(res, funcName, inheritFrom).decode(res.get(2));
  }

  private Row decode(List<Object> values) {
    if (values.size() != valueOffset + header.getFieldSize()) {
      throw new IllegalArgumentException("Python UDF result width does not match its header.");
    }
    long key = inheritedKey;
    if (valueOffset == 1) {
      Object value = values.get(0);
      if (header.hasKey() && value instanceof Long) {
        key = (Long) value;
      } else if (header.hasKey() || value != null) {
        throw new IllegalArgumentException("Python UDF returned an invalid LONG key slot.");
      }
    }
    Object[] rowValues =
        TypeConverter.convertToTypes(
            header.getDataTypes(), values.subList(valueOffset, values.size()));
    return new Row(header, key, rowValues);
  }

  public static Table readTable(List<List<Object>> values, String funcName) {
    RowUtils layout = new RowUtils(values, funcName, null);
    List<Row> rowList = new ArrayList<>();
    for (int i = 2; i < values.size(); i++) {
      rowList.add(layout.decode(values.get(i)));
    }
    return new Table(layout.header, rowList);
  }
}
