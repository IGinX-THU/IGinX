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
package cn.edu.tsinghua.iginx.integration.expansion.filesystem;

import static cn.edu.tsinghua.iginx.integration.expansion.constant.Constant.PORT_TO_ROOT;

import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.filesystem.common.FileSystemException;
import cn.edu.tsinghua.iginx.filesystem.service.FileSystemConfig;
import cn.edu.tsinghua.iginx.filesystem.service.storage.StorageConfig;
import cn.edu.tsinghua.iginx.filesystem.service.storage.StorageService;
import cn.edu.tsinghua.iginx.filesystem.struct.FileManager;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.FileLsm;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataUnit;
import cn.edu.tsinghua.iginx.integration.expansion.BaseHistoryDataGenerator;
import cn.edu.tsinghua.iginx.integration.expansion.utils.DataViewGenerator;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.google.common.io.MoreFiles;
import com.google.common.io.RecursiveDeleteOption;
import com.typesafe.config.ConfigFactory;
import java.io.Closeable;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class FileSystemHistoryDataGenerator extends BaseHistoryDataGenerator {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(FileSystemHistoryDataGenerator.class);

  protected static final boolean isOnWin =
      System.getProperty("os.name").toLowerCase().contains("win");

  enum Layout {
    DEFAULT,
    PARQUET,
    ARROW,
    TSFILE,
    MIXED;

    String structure() {
      return this == DEFAULT ? FileSystemConfig.DEFAULT_DATA_STRUCT : FileLsm.NAME;
    }
  }

  static Layout layout() {
    return Layout.valueOf(System.getenv().getOrDefault("IGINX_FS_HISTORY_FORMAT", "DEFAULT"));
  }

  public FileSystemHistoryDataGenerator() {}

  @Override
  public void writeHistoryData(
      int port, List<String> pathList, List<DataType> dataTypeList, List<List<Object>> valuesList) {
    List<Long> keyList = new ArrayList<>();
    for (int i = 0; i < valuesList.size(); i++) {
      keyList.add((long) i);
    }
    writeHistoryData(port, pathList, dataTypeList, keyList, valuesList);
  }

  @Override
  public void writeHistoryData(
      int port,
      List<String> pathList,
      List<DataType> dataTypeList,
      List<Long> keyList,
      List<List<Object>> valuesList) {
    LOGGER.debug("write history data {} to port {} ", pathList, port);
    if (!keyList.isEmpty()) {
      LOGGER.debug(
          "write history data with keys from {} to {}",
          keyList.get(0),
          keyList.get(keyList.size() - 1));
    }

    Path rootPath = Paths.get(PORT_TO_ROOT.get(port));
    write(rootPath, layout(), pathList, dataTypeList, keyList, valuesList);
    LOGGER.debug("walk start from {}", rootPath.toFile().getAbsolutePath());
    try (Stream<Path> pathStream = Files.walk(rootPath)) {
      pathStream.forEach(path -> LOGGER.debug(path.toFile().getAbsolutePath()));
    } catch (IOException e) {
      LOGGER.error("walk path {} failure", rootPath, e);
    }
    LOGGER.debug("walk end");
  }

  static void write(
      Path root,
      Layout layout,
      List<String> paths,
      List<DataType> types,
      List<Long> keys,
      List<List<Object>> values) {
    LOGGER.info("Writing {} filesystem history in {}", layout, root);
    if (layout == Layout.MIXED) {
      // Use separate writer configurations for adjacent column ranges in the same directory.
      int split = (paths.size() + 1) / 2;
      for (int i = 0; i < 2; i++) {
        int start = i == 0 ? 0 : split, end = i == 0 ? split : paths.size();
        if (start == end) continue;
        List<List<Object>> subset = new ArrayList<>();
        for (List<Object> row : values) subset.add(row.subList(start, end));
        FileLsm structure = new FileLsm();
        try (Closeable shared =
                structure.newShared(
                    ConfigFactory.parseString(
                        "db.storage.fileFormat=" + (i == 0 ? "PARQUET" : "ARROW")));
            FileManager writer =
                structure.newWriter(root.resolve("iginx_test000" + (i + 1)), shared)) {
          writer.insert(
              DataViewGenerator.genRowDataView(
                  paths.subList(start, end), types.subList(start, end), keys, subset));
        } catch (IOException e) {
          throw new AssertionError("Failed to write mixed filesystem history", e);
        }
      }
      return;
    }
    StorageConfig config = new StorageConfig();
    config.setRoot(root.toString());
    config.setStruct(layout.structure());
    if (layout != Layout.DEFAULT)
      config.setConfig(ConfigFactory.parseString("db.storage.fileFormat=" + layout));
    DataUnit dataUnit = new DataUnit(false);
    dataUnit.setName("test0001");
    DataView dataView = DataViewGenerator.genRowDataView(paths, types, keys, values);
    try (StorageService service = new StorageService(config, null)) {
      service.insert(dataUnit, dataView);
    } catch (FileSystemException e) {
      throw new AssertionError("Failed to write " + layout + " filesystem history", e);
    }
  }

  @Override
  public void clearHistoryDataForGivenPort(int port) {
    // The writable iginx_* sibling belongs to a running server. In particular its LOCK
    // and MANIFEST must survive the transition from expansion tests to the normal suite.
    Path history = Paths.get(PORT_TO_ROOT.get(port));
    if (Files.exists(history)) {
      // Between normal ITs, publish a valid empty generation for the still-mounted archive.
      // No SQL session may see a missing MANIFEST or a half-removed snapshot.
      clearManagedHistory(history, layout());
    } else {
      clearHistoryDirectory(history);
    }
  }

  static void clearManagedHistory(Path history, Layout layout) {
    FileLsm structure = new FileLsm();
    for (int i = 1; i <= (layout == Layout.MIXED ? 2 : 1); i++) {
      Path unit = history.resolve("iginx_test000" + i);
      if (!Files.exists(unit)) continue;
      String format = i == 2 ? "ARROW" : "PARQUET";
      if (layout == Layout.ARROW || layout == Layout.TSFILE) format = layout.name();
      try (Closeable shared =
              structure.newShared(ConfigFactory.parseString("db.storage.fileFormat=" + format));
          FileManager writer = structure.newWriter(unit, shared)) {
        writer.delete(new cn.edu.tsinghua.iginx.filesystem.struct.DataTarget(null, null, null));
      } catch (IOException e) {
        throw new AssertionError("Cannot clear " + unit, e);
      }
    }
  }

  static void clearHistoryDirectory(Path history) {
    if (!Files.exists(history)) return;
    try {
      MoreFiles.deleteRecursively(history, RecursiveDeleteOption.ALLOW_INSECURE);
    } catch (IOException e) {
      throw new AssertionError("Cannot remove generated history at " + history, e);
    }
  }

  @Override
  public void writeSpecialHistoryData() {
    writeSpecificDirectoriesAndFiles();
  }

  private void writeSpecificDirectoriesAndFiles() {
    // test
    // ├── csv
    // │   └── lineitem.csv
    // ├── a
    // │   ├── b
    // │   │   └── c
    // │   │       └── d
    // │   │           └── 1.txt
    // │   ├── e
    // │   │   └── 2.txt
    // │   ├── f
    // │   │   └── g
    // │   │       └── 3.txt
    // │   ├── Iris.parquet
    // │   ├── floatTest.parquet
    // │   ├── lineitem.tsv
    // │   └── other
    // │       ├── MT cars.parquet
    // │       └── price.parquet
    // ├── escape (仅在 linux 和 mac 上创建)
    // │   └── path
    // │       └── a\nb.txt
    // └── txt
    //     ├── dir!@#$%^&()[]{};',.=+~ -目录
    //     │   ├── example!@#$%^&()[]{};',.=+~ -.txt
    //     │   └── 示例!@#$%^&()[]{};',.=+~ -.TXT
    //     └── dir\Ndir\Ddir (仅在 linux 和 mac 上创建)
    //         └── example.txt

    StringBuilder content1 = new StringBuilder();
    StringBuilder content2 = new StringBuilder();
    StringBuilder content3 = new StringBuilder();
    for (int i = 0; i < 26; i++) {
      content1.append('a' + i);
    }
    for (int i = 0; i < 26; i++) {
      content2.append('A' + i);
    }
    for (int i = 0; i < 26; i++) {
      content3.append(i);
    }

    createAndWriteFile(content1.toString().getBytes(), "test", "a", "b", "c", "d", "1.txt");
    createAndWriteFile(content2.toString().getBytes(), "test", "a", "e", "2.txt");
    createAndWriteFile(content3.toString().getBytes(), "test", "a", "f", "g", "3.txt");

    String parquetResourceDir = "dummy/parquet/";
    copyFileFromResource(
        parquetResourceDir + "Iris.parquet", Paths.get("test", "a", "Iris.parquet"));
    copyFileFromResource(
        parquetResourceDir + "floatTest.parquet", Paths.get("test", "a", "floatTest.parquet"));
    copyFileFromResource(
        parquetResourceDir + "MT cars.parquet", Paths.get("test", "a", "other", "MT cars.parquet"));
    copyFileFromResource(
        parquetResourceDir + "price.parquet", Paths.get("test", "a", "other", "price.parquet"));

    String csvResourceDir = "dummy/csv/";
    copyFileFromResource(csvResourceDir + "lineitem.tsv", Paths.get("test", "a", "lineitem.tsv"));
    copyFileFromResource(csvResourceDir + "lineitem.csv", Paths.get("test", "csv", "lineitem.csv"));

    if (!isOnWin) {
      createAndWriteFile("abcdefg".getBytes(), "test", "escape", "path", "a\nb.txt");
    }

    String txtResourceDir = "dummy/txt/";
    String specialName = "!@#$%^&()[]{};',.=+~ -";
    String folderName = "dir" + specialName + "目录";
    copyFileFromResource(
        txtResourceDir + "example.txt",
        Paths.get("test", "txt", folderName, "example" + specialName + ".txt"));
    copyFileFromResource(
        txtResourceDir + "example.txt",
        Paths.get("test", "txt", folderName, "示例" + specialName + ".TXT"));

    if (!isOnWin) {
      copyFileFromResource(
          txtResourceDir + "example.txt",
          Paths.get("test", "txt", "dir\\Ndir\\Ddir", "example.txt"));
    }
  }

  private static void copyFileFromResource(String resourcePath, Path targetPath) {
    try {
      MoreFiles.createParentDirectories(targetPath);
    } catch (IOException e) {
      LOGGER.error("create parent directories for {} failed", targetPath);
      return;
    }
    try (InputStream is =
        FileSystemHistoryDataGenerator.class.getClassLoader().getResourceAsStream(resourcePath)) {
      if (is == null) {
        LOGGER.error("resource {} not found", resourcePath);
        return;
      }
      Files.copy(is, targetPath, StandardCopyOption.REPLACE_EXISTING);
    } catch (IOException e) {
      LOGGER.error("copy file from resource {} to {} failed", resourcePath, targetPath, e);
    }
  }

  private void createAndWriteFile(byte[] content, String first, String... more) {
    File file = new File(Paths.get(first, more).toString());
    try {
      MoreFiles.createParentDirectories(file.toPath());
      try (FileOutputStream fos = new FileOutputStream(file)) {
        fos.write(content);
      }
    } catch (IOException e) {
      LOGGER.error("createAndWriteFile failed first {} more {}", first, more, e);
    }
  }
}
