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
package cn.edu.tsinghua.iginx.filesystem.struct.lsm.external;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.ESCAPED_DOT;

import cn.edu.tsinghua.iginx.filesystem.common.AbstractConfig;
import cn.edu.tsinghua.iginx.filesystem.format.FileFormat;
import cn.edu.tsinghua.iginx.filesystem.format.FileFormatManager;
import com.typesafe.config.*;
import com.typesafe.config.Optional;
import java.io.IOException;
import java.util.*;
import lombok.*;
import lombok.experimental.FieldNameConstants;

@Data
@With
@EqualsAndHashCode(callSuper = true)
@FieldNameConstants
@AllArgsConstructor
@NoArgsConstructor
public class FileTreeConfig extends AbstractConfig {

  @Optional String dot = ESCAPED_DOT;

  @Optional String prefix = null;
  @Optional String unreadable = "FAIL";

  @Optional int boundary_level = 0;

  @Optional Map<String, Config> formats = Collections.emptyMap();

  @Override
  public List<ValidationProblem> validate() {
    List<ValidationProblem> problems = new ArrayList<>();

    validateNotNull(problems, Fields.dot, dot);
    if (!"SKIP".equals(unreadable) && !"FAIL".equals(unreadable)) {
      problems.add(new ValidationProblem("unreadable", "expected FAIL or SKIP"));
    }

    if (boundary_level != 0 && boundary_level != 1) {
      problems.add(
          new InvalidFieldValidationProblem(
              Fields.boundary_level, "boundary_level must be 0 or 1"));
    }
    for (Map.Entry<String, Config> entry : formats.entrySet()) {
      String name = entry.getKey();
      FileFormat format = FileFormatManager.getInstance().getByName(name);
      if (format == null) {
        problems.add(new ValidationProblem(Fields.formats + "." + name, "unknown format"));
        continue;
      }
      try {
        format.validate(entry.getValue());
      } catch (IOException | RuntimeException ex) {
        problems.add(new ValidationProblem(Fields.formats + "." + name, ex.toString()));
      }
    }
    return problems;
  }

  public static FileTreeConfig of(Config config) {
    Config withoutFormats = config.withoutPath(Fields.formats);
    FileTreeConfig fileTreeConfig = of(withoutFormats, FileTreeConfig.class);
    ConfigValue value = config.root().get(Fields.formats);
    if (value instanceof ConfigObject) {
      Map<String, Config> formats = new HashMap<>();
      ((ConfigObject) value)
          .forEach(
              (name, options) -> {
                if (options instanceof ConfigObject)
                  formats.put(name, ((ConfigObject) options).toConfig());
              });
      fileTreeConfig.setFormats(formats);
    }
    return fileTreeConfig;
  }
}
