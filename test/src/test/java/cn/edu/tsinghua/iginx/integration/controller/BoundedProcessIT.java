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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import org.junit.Test;

public class BoundedProcessIT {
  @Test
  public void runWorkload() throws Exception {
    String scenario = System.getenv("IGINX_CI_CASE");
    assertNotNull("Only the CI process harness selects this fixture", scenario);
    Properties evidence = new Properties();
    evidence.setProperty("pid", ManagementFactory.getRuntimeMXBean().getName().split("@")[0]);
    evidence.setProperty("case", scenario);
    evidence.setProperty("offline", String.valueOf(System.getenv("IGINX_MAVEN_OFFLINE")));
    evidence.setProperty("repository", String.valueOf(System.getenv("IGINX_MAVEN_REPOSITORY")));
    evidence.setProperty("settings", String.valueOf(System.getenv("IGINX_CI_MAVEN_SETTINGS")));
    Path output = Paths.get(System.getenv("IGINX_CI_EVIDENCE"));
    Files.createDirectories(output.getParent());
    try (OutputStream stream = Files.newOutputStream(output)) {
      evidence.store(stream, "Nested Surefire JVM evidence");
    }
    if ("hang".equals(scenario)) {
      new CountDownLatch(1).await();
    } else if ("failure".equals(scenario)) {
      fail("Deliberate assertion failure in nested IT");
    } else {
      assertEquals("smoke", scenario);
      String settings = System.getenv("IGINX_CI_MAVEN_SETTINGS");
      assertNotNull(settings);
      assertTrue(
          new String(Files.readAllBytes(Paths.get(settings)), StandardCharsets.UTF_8)
              .contains("<id>google-central</id>"));
    }
  }
}
