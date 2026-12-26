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

import cn.edu.tsinghua.iginx.filesystem.format.FileFormat;
import com.google.auto.service.AutoService;
import com.typesafe.config.Config;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

@AutoService(FileFormat.class)
public final class ArrowFormat implements FileFormat {
  @Override
  public String getName() {
    return "Arrow";
  }

  @Override
  public List<String> getExtensions() {
    return Arrays.asList("arrow", "ipc", "feather");
  }

  @Override
  public void validate(Config config) throws IOException {
    FileFormat.checkOptions(config, "nested", "keyColumn");
    FileFormat.checkNested(config);
    if (config.hasPath("keyColumn") && config.getString("keyColumn").trim().isEmpty())
      throw new IOException("keyColumn must not be blank");
  }

  @Override
  public Reader newReader(String prefix, Path path, Config config) throws IOException {
    return new ArrowFormatReader(prefix, path, config);
  }
}
