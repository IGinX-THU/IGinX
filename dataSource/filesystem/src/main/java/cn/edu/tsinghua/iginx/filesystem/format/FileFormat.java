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
package cn.edu.tsinghua.iginx.filesystem.format;

import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigValueType;
import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

public interface FileFormat {

  String getName();

  List<String> getExtensions();

  /** Validate options without opening a file, including when a mount has no matching files. */
  default void validate(Config config) throws IOException {}

  static void checkOptions(Config config, String... supported) throws IOException {
    List<String> names = Arrays.asList(supported);
    for (String key : config.root().keySet()) {
      if (!names.contains(key) || config.root().get(key).valueType() == ConfigValueType.NULL)
        throw new IOException("Unknown or null format option " + key);
    }
  }

  static void checkNested(Config config) throws IOException {
    String mode = config.hasPath("nested") ? config.getString("nested") : "SKIP";
    if (!"FAIL".equalsIgnoreCase(mode) && !"SKIP".equalsIgnoreCase(mode))
      throw new IOException("nested must be FAIL or SKIP");
  }

  Reader newReader(@Nullable String prefix, Path path, Config config) throws IOException;

  interface Reader extends Closeable {
    Map<String, DataType> find(Collection<String> patterns) throws IOException;

    RowStream read(List<String> fields, Filter filter) throws IOException;
  }
}
