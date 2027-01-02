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

import static org.junit.jupiter.api.Assertions.fail;

import java.io.*;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CompressionUtilsTest {

  private static final Logger LOGGER = LoggerFactory.getLogger(CompressionUtilsTest.class);

  private static final String resourcePath =
      String.join(
          File.separator,
          System.getProperty("user.dir"),
          "src",
          "test",
          "resources",
          "compressionTest");

  @AfterAll
  public static void deleteTestFolder() {
    try {
      FileUtils.deleteFolder(new File(resourcePath));
    } catch (IOException e) {
      LOGGER.error("failed to delete test folder:{}.", resourcePath, e);
    }
  }

  // test compress file and decompress
  @Test
  public void testCompressFile() throws IOException {
    String testName = "compressionFileTest";
    File sourceFile = new File(String.join(File.separator, resourcePath, testName, "source"));
    File destFolder = new File(String.join(File.separator, resourcePath, testName, "dest"));

    if (!sourceFile.exists()
        && !sourceFile.getParentFile().mkdirs()
        && !sourceFile.createNewFile()) {
      fail();
    }

    FileUtils.writeFile(sourceFile, "testing...中文", "new行");
    ByteBuffer buffer = CompressionUtils.zipToByteBuffer(sourceFile);
    CompressionUtils.unzipFromByteBuffer(buffer, destFolder);

    File destFile = new File(String.join(File.separator, resourcePath, testName, "dest", "source"));
    try {
      if (!FileCompareUtils.compareFile(sourceFile, destFile)) {
        fail("unzipped file doesn't match original file");
      }
    } catch (IOException e) {
      LOGGER.error(
          "Failed to compare contents of file: {} and file: {}",
          sourceFile.getPath(),
          destFile.getPath());
    }

    FileUtils.deleteFolder(new File(String.join(File.separator, resourcePath, testName)));
  }

  // test compress folder and decompress
  @Test
  public void testCompressFolder() throws IOException {
    String testName = "compressionFolderTest";
    String sourceFolderPath = String.join(File.separator, resourcePath, testName, "source");
    String destFolderPath = String.join(File.separator, resourcePath, testName, "dest");
    File sourceFolder = new File(sourceFolderPath);
    File destFolder = new File(destFolderPath);

    File sourceFile1 = new File(String.join(File.separator, sourceFolderPath, "file1"));
    File sourceFile2 = new File(String.join(File.separator, sourceFolderPath, "folder1", "file2"));
    try {
      if (!sourceFile1.exists()
          && !sourceFile1.getParentFile().mkdirs()
          && !sourceFile1.createNewFile()) {
        fail();
      }
      if (!sourceFile2.exists()
          && !sourceFile2.getParentFile().mkdirs()
          && !sourceFile2.createNewFile()) {
        fail();
      }
    } catch (IOException e) {
      LOGGER.error("can't create file.", e);
      fail();
    }

    FileUtils.writeFile(sourceFile1, "testing...中文111", "new行11111");
    FileUtils.writeFile(sourceFile2, "testing...中文222", "new行22222");
    ByteBuffer buffer = CompressionUtils.zipToByteBuffer(sourceFolder);
    CompressionUtils.unzipFromByteBuffer(buffer, destFolder);

    if (!FileCompareUtils.compareFolder(
        sourceFolder, new File(String.join(File.separator, destFolderPath, "source")))) {
      fail("unzipped folder doesn't match original folder");
    }

    FileUtils.deleteFolder(new File(String.join(File.separator, resourcePath, testName)));
  }

  // test compress empty folder and decompress
  @Test
  public void testCompressEmptyFolder() throws IOException {
    String testName = "compressionFolderTest";
    String sourceFolderPath = String.join(File.separator, resourcePath, testName, "source");
    String destFolderPath = String.join(File.separator, resourcePath, testName, "dest");
    File sourceFolder = new File(sourceFolderPath);
    File destFolder = new File(destFolderPath);

    if (!sourceFolder.exists() && !sourceFolder.mkdirs()) {
      fail();
    }
    if (!destFolder.exists() && !destFolder.mkdirs()) {
      fail();
    }
    ByteBuffer buffer = CompressionUtils.zipToByteBuffer(sourceFolder);
    CompressionUtils.unzipFromByteBuffer(buffer, destFolder);

    if (!FileCompareUtils.compareFolder(
        sourceFolder, new File(String.join(File.separator, destFolderPath, "source")))) {
      fail("unzipped folder doesn't match original folder");
    }

    FileUtils.deleteFolder(new File(String.join(File.separator, resourcePath, testName)));
  }
}
