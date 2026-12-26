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
package cn.edu.tsinghua.iginx.filesystem.struct.legacy.parquet.manager.dummy;

import cn.edu.tsinghua.iginx.filesystem.format.parquet.IParquetReader;
import cn.edu.tsinghua.iginx.filesystem.format.parquet.IRecord;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.google.common.collect.Range;
import java.io.IOException;
import java.nio.file.Path;
import java.util.*;
import shaded.iginx.org.apache.parquet.io.InvalidRecordException;
import shaded.iginx.org.apache.parquet.schema.GroupType;
import shaded.iginx.org.apache.parquet.schema.MessageType;
import shaded.iginx.org.apache.parquet.schema.PrimitiveType;
import shaded.iginx.org.apache.parquet.schema.Type;

@Deprecated
public class Loader {
  private final Path path;

  public Loader(Path path) {
    this.path = path;
  }

  public Path getPath() {
    return path;
  }

  public Range<Long> getRange() throws Exception {
    IParquetReader.Builder builder = IParquetReader.builder(path);
    try (IParquetReader reader = builder.build()) {
      return reader.getRange();
    }
  }

  public List<Field> getHeader() throws IOException {
    Table table = new Table();
    IParquetReader.Builder builder = IParquetReader.builder(path);
    try (IParquetReader reader = builder.build()) {
      MessageType schema = reader.getSchema();

      int keyIndex = reader.getLayout().keyIndex(schema);
      Map<List<Integer>, Integer> indexMap = new HashMap<>();
      List<Integer> schameIndexList = new ArrayList<>();
      List<String> typeNameList = new ArrayList<>();
      for (int i = 0; i < schema.getFieldCount(); i++) {
        if (keyIndex == i) {
          continue;
        }
        schameIndexList.add(i);
        Type type = schema.getType(i);
        putIndexMap(
            type,
            reader.getLayout().logicalName(type.getName()),
            typeNameList,
            schameIndexList,
            table,
            indexMap);
        schameIndexList.clear();
      }
      return table.getHeader();
    } catch (IOException e) {
      throw e;
    } catch (Exception e) {
      throw new IOException("unexpected reader error!", e);
    }
  }

  public void load(Table table) throws IOException {

    IParquetReader.Builder builder = IParquetReader.builder(path);
    try (IParquetReader reader = builder.build()) {
      MessageType schema = reader.getSchema();

      int keyIndex = reader.getLayout().keyIndex(schema);
      Map<List<Integer>, Integer> indexMap = new HashMap<>();
      List<Integer> schameIndexList = new ArrayList<>();
      List<String> typeNameList = new ArrayList<>();
      for (int i = 0; i < schema.getFieldCount(); i++) {
        if (keyIndex == i) {
          continue;
        }
        schameIndexList.add(i);
        Type type = schema.getType(i);
        putIndexMap(
            type,
            reader.getLayout().logicalName(type.getName()),
            typeNameList,
            schameIndexList,
            table,
            indexMap);
        schameIndexList.clear();
      }

      IRecord record;
      long cnt = 0;
      while ((record = reader.read()) != null) {
        Long key = null;
        if (keyIndex >= 0) {
          for (Map.Entry<Integer, Object> entry : record) {
            Integer index = entry.getKey();
            Object value = entry.getValue();
            if (index.equals(keyIndex)) {
              key = (Long) value;
              break;
            }
          }
          if (key == null) {
            throw new IOException("Missing Parquet row key");
          }
        } else {
          key = cnt++;
        }

        List<Integer> indexList = new ArrayList<>();
        for (Map.Entry<Integer, Object> entry : record) {
          Integer index = entry.getKey();
          if (index.equals(keyIndex)) {
            continue;
          }
          indexList.add(index);
          Object value = entry.getValue();
          putValue(value, indexList, table, indexMap, key);
          indexList.clear();
        }
      }
    } catch (IOException e) {
      throw e;
    } catch (Exception e) {
      throw new IOException("unexpected reader error!", e);
    }
  }

  private static void putValue(
      Object value,
      List<Integer> indexList,
      Table table,
      Map<List<Integer>, Integer> indexMap,
      Long key) {
    if (value instanceof IRecord) {
      IRecord record = (IRecord) value;
      for (Map.Entry<Integer, Object> entry : record) {
        Integer index = entry.getKey();
        Object v = entry.getValue();
        indexList.add(index);
        putValue(v, indexList, table, indexMap, key);
        indexList.remove(indexList.size() - 1);
      }
    } else {
      table.put(indexMap.get(indexList), key, value);
    }
  }

  private static void putIndexMap(
      Type type,
      String fieldName,
      List<String> typeNameList,
      List<Integer> indexList,
      Table table,
      Map<List<Integer>, Integer> indexMap) {
    typeNameList.add(fieldName);
    if (type.isPrimitive()) {
      PrimitiveType primitiveType = type.asPrimitiveType();
      DataType iginxType = IParquetReader.toIginxType(primitiveType);
      String name = String.join(".", typeNameList);
      indexMap.put(new ArrayList<>(indexList), table.declareColumn(name, iginxType));
    } else {
      GroupType groupType = type.asGroupType();
      for (int i = 0; i < groupType.getFieldCount(); i++) {
        indexList.add(i);
        Type child = groupType.getType(i);
        putIndexMap(child, child.getName(), typeNameList, indexList, table, indexMap);
        indexList.remove(indexList.size() - 1);
      }
    }
    typeNameList.remove(typeNameList.size() - 1);
  }

  public static Integer getFieldIndex(MessageType schema, String fieldName) {
    try {
      return schema.getFieldIndex(fieldName);
    } catch (InvalidRecordException e) {
      return null;
    }
  }
}
