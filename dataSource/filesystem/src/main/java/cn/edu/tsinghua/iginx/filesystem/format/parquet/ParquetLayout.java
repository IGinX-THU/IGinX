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

import static cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.manager.dummy.Storer.getParquetType;
import static cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.util.Constants.KEY_FIELD_NAME;

import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.*;
import shaded.iginx.org.apache.parquet.hadoop.metadata.ParquetMetadata;
import shaded.iginx.org.apache.parquet.schema.MessageType;
import shaded.iginx.org.apache.parquet.schema.PrimitiveType;
import shaded.iginx.org.apache.parquet.schema.Type;

/** The footer binds logical names to field IDs, independently of projection order. */
public final class ParquetLayout {
  private static final String VERSION = "iginx.layout.version";
  private static final String KEY_ID = "iginx.layout.key-id";
  private static final String NAME = "iginx.layout.name.";
  private static final String NO_KEY = "none";
  // Keep the IDs generated here out of the usual 0/1-based range of raw caller schemas.
  private static final int ROW_ID = 0x49470001;
  private static final int CONFLICT_ID = ROW_ID + 1;

  private final Map<String, String> physicalNames = new HashMap<>();
  private final Map<String, String> logicalNames = new HashMap<>();
  private final boolean versioned;
  private String keyName;

  private ParquetLayout(boolean versioned) {
    this.versioned = versioned;
  }

  public static MessageType schema(String name, boolean hasKey, List<Type> values) {
    Set<String> names = new HashSet<>();
    for (Type value : values) {
      if (!names.add(value.getName())) {
        throw new IllegalArgumentException("Duplicate Parquet value column: " + value.getName());
      }
    }
    List<Type> fields = new ArrayList<>();
    if (hasKey) {
      fields.add(
          getParquetType(KEY_FIELD_NAME, DataType.LONG, Type.Repetition.REQUIRED).withId(ROW_ID));
    }
    int nextId = CONFLICT_ID + 1;
    for (Type value : values) {
      if (hasKey && KEY_FIELD_NAME.equals(value.getName())) {
        int suffix = 0;
        String physical;
        do {
          physical = "__iginx_value_" + suffix++;
        } while (names.contains(physical));
        fields.add(
            new PrimitiveType(
                    value.getRepetition(), value.asPrimitiveType().getPrimitiveTypeName(), physical)
                .withId(CONFLICT_ID));
      } else {
        fields.add(value.withId(nextId++));
      }
    }
    return new MessageType(name, fields);
  }

  static void writeMetadata(MessageType schema, Map<String, String> metadata) {
    // Raw, caller-supplied Parquet schemas without IDs retain the legacy layout.
    if (schema.getFieldCount() == 0
        || schema.getType(0).getId() == null
        || (schema.getType(0).getId().intValue() != ROW_ID
            && schema.getType(0).getId().intValue() != CONFLICT_ID + 1)) {
      return;
    }
    metadata.put(VERSION, "1");
    metadata.put(KEY_ID, NO_KEY);
    for (Type type : schema.getFields()) {
      int id = type.getId().intValue();
      if (id == ROW_ID) {
        metadata.put(KEY_ID, Integer.toString(id));
      } else {
        metadata.put(NAME + id, id == CONFLICT_ID ? KEY_FIELD_NAME : type.getName());
      }
    }
  }

  public static ParquetLayout read(ParquetMetadata footer) {
    Map<String, String> metadata = footer.getFileMetaData().getKeyValueMetaData();
    String version = metadata.get(VERSION);
    String keyId = metadata.get(KEY_ID);
    ParquetLayout layout = new ParquetLayout(version != null);
    if (layout.versioned
        ? !"1".equals(version) || keyId == null
        : keyId != null || metadata.keySet().stream().anyMatch(k -> k.startsWith(NAME))) {
      throw new IllegalArgumentException("Incomplete or unsupported Parquet layout: " + version);
    }
    Set<String> names = new HashSet<>();
    Set<Integer> ids = new HashSet<>();
    for (Type field : footer.getFileMetaData().getSchema().getFields()) {
      String physical = field.getName();
      if (!names.add(physical)) {
        throw new IllegalArgumentException("Ambiguous Parquet column: " + physical);
      }
      boolean isLong =
          field.isPrimitive()
              && field.asPrimitiveType().getPrimitiveTypeName()
                  == PrimitiveType.PrimitiveTypeName.INT64;
      String logical = physical;
      if (layout.versioned) {
        if (field.getId() == null || !ids.add(field.getId().intValue())) {
          throw new IllegalArgumentException("Missing or duplicate Parquet ID: " + physical);
        }
        int id = field.getId().intValue();
        if (Integer.toString(id).equals(keyId)) {
          if (!isLong
              || physical.contains(".")
              || field.getRepetition() != Type.Repetition.REQUIRED
              || metadata.containsKey(NAME + id)) {
            throw new IllegalArgumentException("Invalid Parquet row key: " + physical);
          }
          layout.keyName = physical;
          continue;
        }
        logical = metadata.get(NAME + id);
      } else if (KEY_FIELD_NAME.equals(physical) && isLong) {
        layout.keyName = physical;
        continue;
      }
      if (logical == null || layout.physicalNames.put(logical, physical) != null) {
        throw new IllegalArgumentException("Missing or ambiguous Parquet mapping for " + physical);
      }
      layout.logicalNames.put(physical, logical);
    }
    if (layout.versioned && !NO_KEY.equals(keyId) && layout.keyName == null) {
      throw new IllegalArgumentException("Missing Parquet key field ID " + keyId);
    }
    return layout;
  }

  public boolean isVersioned() {
    return versioned;
  }

  public String keyName() {
    return keyName;
  }

  public int keyIndex(MessageType schema) {
    return keyName == null || !schema.containsField(keyName) ? -1 : schema.getFieldIndex(keyName);
  }

  public String logicalName(String physical) {
    return logicalNames.get(physical);
  }

  String physicalName(String logical) {
    return physicalNames.get(logical);
  }

  static int valueIndex(MessageType schema, String name) {
    if (!KEY_FIELD_NAME.equals(name)) {
      return schema.getFieldIndex(name);
    }
    for (int i = 0; i < schema.getFieldCount(); i++) {
      Type type = schema.getType(i);
      if (type.getId() != null && type.getId().intValue() == CONFLICT_ID) {
        return i;
      }
    }
    throw new IllegalArgumentException("No mapped value column for " + name);
  }
}
