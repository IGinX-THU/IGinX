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
package cn.edu.tsinghua.iginx.filesystem.format.arrow;

import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.filesystem.common.*;
import cn.edu.tsinghua.iginx.filesystem.format.FileFormat;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.typesafe.config.Config;
import java.io.*;
import java.nio.file.Path;
import java.util.*;
import org.apache.arrow.vector.FieldVector;

public final class ArrowFormatReader implements FileFormat.Reader {
  private final Path path;
  private final String keyColumn;
  private final Map<String, DataType> schema = new LinkedHashMap<>();
  private final Map<String, String> columns = new HashMap<>();

  ArrowFormatReader(String prefix, Path path, Config config) throws IOException {
    this.path = path;
    keyColumn = config.hasPath("keyColumn") ? config.getString("keyColumn") : null;
    try (ArrowInput input = new ArrowInput(path)) {
      boolean hasKey = keyColumn == null;
      for (FieldVector v : input.root.getFieldVectors()) {
        DataType type = input.type(v);
        if (v.getName().equals(keyColumn)) {
          if (type != DataType.INTEGER && type != DataType.LONG
              || !(v.getField().getType()
                  instanceof org.apache.arrow.vector.types.pojo.ArrowType.Int))
            throw new IOException("Expected integer key " + keyColumn);
          hasKey = true;
          continue;
        }
        if (type == null) {
          if (config.hasPath("nested") && "FAIL".equalsIgnoreCase(config.getString("nested")))
            throw new IOException("Unsupported Arrow column " + v.getName());
          org.slf4j.LoggerFactory.getLogger(ArrowFormatReader.class)
              .warn("Skipping Arrow column {} in {}", v.getName(), path);
          continue;
        }
        String name = IginxPaths.join(prefix, v.getName());
        if (schema.put(name, type) != null) throw new IOException("Duplicate Arrow column " + name);
        columns.put(name, v.getName());
      }
      if (!hasKey) throw new IOException("Missing integer key " + keyColumn);
    }
  }

  @Override
  public Map<String, DataType> find(Collection<String> patterns) {
    Map<String, DataType> result = new LinkedHashMap<>();
    schema.forEach(
        (name, type) -> {
          if (Patterns.match(patterns, name)) result.put(name, type);
        });
    return result;
  }

  @Override
  public RowStream read(List<String> fields, Filter filter) throws IOException {
    List<Field> projected = new ArrayList<>();
    List<String> names = new ArrayList<>();
    for (String name : fields) {
      projected.add(new Field(name, schema.get(name)));
      names.add(columns.get(name));
    }
    Filter keys = Filters.superSet(filter, Filters.nonKeyFilter());
    RowStream rows =
        new ArrowFormatRowStream(
            path,
            new Header(Field.KEY, projected),
            names,
            keyColumn,
            Filters.toRangeSet(keys),
            null);
    return RowStreams.filtered(rows, filter);
  }

  @Override
  public void close() {}
}
