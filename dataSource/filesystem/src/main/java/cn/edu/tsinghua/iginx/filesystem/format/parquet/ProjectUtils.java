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
package cn.edu.tsinghua.iginx.filesystem.format.parquet;

import static cn.edu.tsinghua.iginx.filesystem.format.parquet.IRecordDematerializer.OBJECT_MODEL_NAME_VALUE;

import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.TagKVUtils;
import java.util.*;
import shaded.iginx.org.apache.parquet.schema.MessageType;
import shaded.iginx.org.apache.parquet.schema.PrimitiveType;
import shaded.iginx.org.apache.parquet.schema.Type;
import shaded.iginx.org.apache.parquet.schema.Types;

public class ProjectUtils {
  private ProjectUtils() {}

  public static PrimitiveType getParquetType(
      String name, DataType type, Type.Repetition repetition) {
    switch (type) {
      case BOOLEAN:
        return new PrimitiveType(repetition, PrimitiveType.PrimitiveTypeName.BOOLEAN, name);
      case INTEGER:
        return new PrimitiveType(repetition, PrimitiveType.PrimitiveTypeName.INT32, name);
      case LONG:
        return new PrimitiveType(repetition, PrimitiveType.PrimitiveTypeName.INT64, name);
      case FLOAT:
        return new PrimitiveType(repetition, PrimitiveType.PrimitiveTypeName.FLOAT, name);
      case DOUBLE:
        return new PrimitiveType(repetition, PrimitiveType.PrimitiveTypeName.DOUBLE, name);
      case BINARY:
        return new PrimitiveType(repetition, PrimitiveType.PrimitiveTypeName.BINARY, name);
      default:
        throw new RuntimeException("Unsupported data type: " + type);
    }
  }

  static MessageType projectMessageType(
      MessageType schema, Set<String> fields, boolean hasKey, ParquetLayout layout) {
    Types.MessageTypeBuilder builder = Types.buildMessage();
    if (hasKey && layout.keyName() != null) {
      builder.addField(schema.getType(layout.keyName()));
    }
    for (String field : fields) {
      String physical = layout.physicalName(field);
      if (!layout.isVersioned() && !hasKey) {
        // File-tree mounts historically expose every raw field and synthesize a row index.
        physical = schema.containsField(field) ? field : null;
      }
      if (physical != null) {
        Type type = schema.getType(physical);
        if (!type.isPrimitive()) {
          throw new IllegalArgumentException("not primitive type is not supported: " + field);
        }
        builder.addField(type);
      }
    }

    return builder.named(schema.getName());
  }

  public static List<Field> toFields(MessageType schema) {
    return toFields(schema, null);
  }

  static List<Field> toFields(MessageType schema, ParquetLayout layout) {
    List<Field> fields = new ArrayList<>();
    for (Type type : schema.getFields()) {
      if (!type.isPrimitive()) {
        continue;
      }
      String rawName = type.getName();
      if (layout != null && layout.isVersioned()) {
        rawName = layout.logicalName(rawName);
        if (rawName == null) {
          continue;
        }
      }
      DataType iType = IParquetReader.toIginxType(type.asPrimitiveType());
      fields.add(new Field(rawName, iType));
    }
    return fields;
  }

  public static MessageType toMessageType(Header header) {
    List<Type> parquetFields = new ArrayList<>();
    for (Field field : header.getFields()) {
      String name =
          field.getTags().isEmpty()
              ? field.getName()
              : TagKVUtils.toFullName(field.getName(), field.getTags());
      parquetFields.add(getParquetType(name, field.getType(), Type.Repetition.OPTIONAL));
    }
    return ParquetLayout.schema(OBJECT_MODEL_NAME_VALUE, header.hasKey(), parquetFields);
  }

  public static IRecord toRecord(Row row) {
    IRecord record = new IRecord();
    int offset = 0;
    if (row.getHeader().hasKey()) {
      record.add(0, row.getKey());
      offset++;
    }
    for (int i = 0; i < row.getValues().length; i++) {
      if (row.getValues()[i] != null) {
        record.add(i + offset, row.getValues()[i]);
      }
    }
    return record;
  }

  public static Row toRow(Header header, long key, IRecord record) {
    return toRow(header, key, record, -1);
  }

  static Row toRow(Header header, long key, IRecord record, int keyIndex) {
    if (!header.hasKey()) {
      throw new IllegalArgumentException("header does not have key field");
    }
    Object[] values = new Object[header.getFields().size()];
    for (Map.Entry<Integer, Object> entry : record) {
      int index = entry.getKey();
      if (index == keyIndex) {
        key = (Long) entry.getValue();
      } else {
        values[keyIndex >= 0 && index > keyIndex ? index - 1 : index] = entry.getValue();
      }
    }
    return new Row(header, key, values);
  }
}
