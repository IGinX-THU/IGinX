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
package cn.edu.tsinghua.iginx.integration.controller;

import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.session.Session;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TestEnvironmentController {

  private static final Logger LOGGER = LoggerFactory.getLogger(TestEnvironmentController.class);

  private static Session session;

  public void setTestTasks(List<String> taskList, String filePath) throws IOException {
    if (taskList == null || taskList.isEmpty()) {
      throw new IllegalArgumentException("Missing or empty integration test plan");
    }
    for (String taskName : taskList) {
      if (taskName == null || taskName.trim().isEmpty()) {
        throw new IllegalArgumentException("Blank integration test class in test plan");
      }
    }
    LOGGER.info("test should run {}", taskList);
    Files.write(Paths.get(filePath), taskList, StandardCharsets.UTF_8);
  }

  private String toCmd(StorageEngineMeta meta) {
    StringBuilder options = new StringBuilder();
    List<String> optionList = new ArrayList<>();
    for (Map.Entry<String, String> entry : meta.getExtraParams().entrySet()) {
      optionList.add(entry.getKey() + " '" + entry.getValue() + "'");
    }
    options.append("OPTIONS (").append(String.join(", ", optionList)).append(")");
    return String.format(
        "ADD STORAGEENGINE (\"%s\", %s, \"%s\", %s);",
        meta.getIp(), meta.getPort(), meta.getStorageEngine(), options.toString());
  }
}
