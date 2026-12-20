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
package cn.edu.tsinghua.iginx.filesystem.service.storage;

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.filesystem.struct.lsm.external.FileTree;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataBoundary;
import com.typesafe.config.ConfigFactory;
import java.nio.file.Files;
import java.util.Collections;
import org.junit.jupiter.api.Test;

/** The default prefix-only boundary intentionally does not enumerate directory contents. */
public class FileTreeBoundaryLevelTest extends AbstractDummyTest {
  public FileTreeBoundaryLevelTest() {
    super(FileTree.NAME, ConfigFactory.parseString("prefix=home"), "home");
  }

  private void prefixBoundary(String requested) throws Exception {
    DataBoundary boundary = getBoundary(requested);
    assertEquals("home", boundary.getStartColumn());
    assertEquals("home~", boundary.getEndColumn());
    assertTrue(inBounds(boundary, "home.LICENSE"));
    assertTrue(inBounds(boundary, "home.src.main.java.Main\\.java"));
  }

  @Test
  public void testDefaultEmptyDirectoryBoundary() throws Exception {
    Files.createDirectories(root);
    reset();
    prefixBoundary(null);
    assertEquals(Collections.emptyList(), query(Collections.singletonList("home.*")));
  }

  @Test
  public void testDefaultEmptyChildBoundary() throws Exception {
    Files.createDirectories(root.resolve("src/main/thrift"));
    reset();
    prefixBoundary("home.src.main.thrift");
  }

  @Test
  public void testDefaultNestedPrefixBoundary() throws Exception {
    Files.createDirectories(root.resolve("src/main/java"));
    Files.write(root.resolve("src/main/java/Main.java"), new byte[] {1, 2});
    reset();
    prefixBoundary("home.src.main.java");
  }

  @Test
  public void testDefaultUnrelatedPrefixIsEmpty() throws Exception {
    Files.createDirectories(root);
    reset();
    assertEquals(new DataBoundary(), getBoundary("other"));
  }
}
