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

import static org.junit.Assert.*;

import java.io.File;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class TestEnvironmentControllerTest {
  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  private final TestEnvironmentController controller = new TestEnvironmentController();

  @Test
  public void rejectsInvalidPlansBeforeWriting() {
    File plan = new File(folder.getRoot(), "tasks.txt");
    assertThrows(
        IllegalArgumentException.class, () -> controller.setTestTasks(null, plan.getPath()));
    for (List<String> tasks :
        Arrays.asList(
            Collections.<String>emptyList(),
            Collections.singletonList("  "),
            Arrays.asList("SQLSessionIT", null))) {
      assertThrows(
          IllegalArgumentException.class, () -> controller.setTestTasks(tasks, plan.getPath()));
    }
    assertFalse(plan.exists());
  }

  @Test
  public void writingToDirectoryFailsBeforeLaunchingTheSuite() {
    assertThrows(
        IOException.class,
        () ->
            controller.setTestTasks(
                Collections.singletonList("SQLSessionIT"), folder.getRoot().getPath()));
  }
}
