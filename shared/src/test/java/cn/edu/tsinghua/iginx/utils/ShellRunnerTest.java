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

package cn.edu.tsinghua.iginx.utils;

import static org.junit.jupiter.api.Assertions.*;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class ShellRunnerTest {
  @TempDir Path folder;

  @Test
  public void reportsTestNameAndDistinguishesTimeoutFromFailure() throws Exception {
    for (int code : new int[] {124, 1}) {
      File script = Files.createFile(folder.resolve("exit-" + code + ".sh")).toFile();
      Files.write(
          script.toPath(),
          ("#!/bin/bash\necho IGINX_FAILED_TEST=SQLSessionIT\nexit " + code + "\n")
              .getBytes(StandardCharsets.UTF_8));
      assertTrue(script.setExecutable(true));
      try {
        new ShellRunner().runShellCommand(script.getAbsolutePath());
        fail("Expected command failure");
      } catch (ShellRunner.ShellCommandException error) {
        assertEquals(code, error.getExitCode());
        assertTrue(error.getMessage().contains("SQLSessionIT"));
        assertTrue(error.getMessage().contains("exit code " + code));
        assertEquals(code == 124, error.getMessage().contains("timed out"));
      }
    }
  }

  @Test
  public void reportsFirstFailureWhenLaterClassesAlsoFail() throws Exception {
    for (int first : new int[] {124, 1}) {
      File script = Files.createFile(folder.resolve("multiple-" + first + ".sh")).toFile();
      Files.write(
          script.toPath(),
          ("#!/bin/bash\necho IGINX_FAILED_TEST=SQLSessionIT\necho IGINX_FAILED_TEST=UDFIT\nexit "
                  + first
                  + "\n")
              .getBytes(StandardCharsets.UTF_8));
      assertTrue(script.setExecutable(true));
      try {
        new ShellRunner().runShellCommand(script.getAbsolutePath());
        fail("Expected command failure");
      } catch (ShellRunner.ShellCommandException error) {
        assertEquals(first, error.getExitCode());
        assertTrue(error.getMessage().contains("[SQLSessionIT]"));
        assertFalse(error.getMessage().contains("[UDFIT]"));
        assertEquals(first == 124, error.getMessage().contains("timed out"));
      }
    }
  }
}
