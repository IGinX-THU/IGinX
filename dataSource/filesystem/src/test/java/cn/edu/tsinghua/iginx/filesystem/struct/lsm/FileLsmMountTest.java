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
package cn.edu.tsinghua.iginx.filesystem.struct.lsm;

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.filesystem.common.FileSystemException;
import cn.edu.tsinghua.iginx.filesystem.service.storage.*;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.test.DataViewGenerator;
import cn.edu.tsinghua.iginx.filesystem.thrift.*;
import cn.edu.tsinghua.iginx.thrift.DataType;
import com.typesafe.config.*;
import java.io.IOException;
import java.nio.charset.*;
import java.nio.file.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.stream.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class FileLsmMountTest {
  @TempDir Path temp;
  private Path root;
  private static final DataUnit DUMMY = new DataUnit(true);
  private static final DataTarget ALL = new DataTarget(null, null, null);

  @BeforeEach
  public void setup() throws Exception {
    root = Files.createDirectory(temp.resolve("dir.v1"));
  }

  private StorageService mount(String structure, String config) throws Exception {
    return new StorageService(
        null, new StorageConfig(root.toString(), structure, ConfigFactory.parseString(config)));
  }

  private List<String> columns(StorageService fs) throws Exception {
    try (RowStream rows = fs.query(DUMMY, ALL.withFilter(new BoolFilter(false)), null)) {
      return rows.getHeader().getFields().stream()
          .map(Field::getName)
          .sorted()
          .collect(Collectors.toList());
    }
  }

  private void create(String unit, String format, long base) throws Exception {
    FileLsmConfig config =
        new FileLsmConfig(ConfigFactory.parseString("db.storage.fileFormat=" + format));
    try (FileLsmManager manager = new FileLsmManager(root.resolve("iginx_" + unit), config)) {
      List<Object[]> data = new ArrayList<>();
      for (long k : new long[] {10, 20, 30, 40}) data.add(new Object[] {base + k});
      manager.insert(
          DataViewGenerator.genRowDataView(
              Collections.singletonList("a.x"),
              Collections.singletonList(Collections.singletonMap("site", unit)),
              Collections.singletonList(DataType.LONG),
              Arrays.asList(10L, 20L, 30L, 40L),
              data));
      manager.delete(ALL.withFilter(new KeyFilter(Op.E, 20L)));
    }
  }

  private Map<Path, Integer> snapshot() throws IOException {
    Map<Path, Integer> files = new TreeMap<>();
    try (Stream<Path> paths = Files.walk(root)) {
      for (Path path : (Iterable<Path>) paths::iterator)
        files.put(path, Files.isDirectory(path) ? 0 : Arrays.hashCode(Files.readAllBytes(path)));
    }
    return files;
  }

  @Test
  public void literalAndEscapedBackslashesMatchSameExternalField() throws Exception {
    Files.write(root.resolve("example.txt"), new byte[] {1});
    // A configured prefix exercises the Unix filename case on Windows too.
    String name = "dir\\\\Ndir\\\\Ddir";
    try (StorageService fs = mount("FileTree", "prefix=" + ConfigUtil.quoteString(name))) {
      for (String input : Arrays.asList("dir\\Ndir\\Ddir", name)) {
        DataTarget target =
            new DataTarget(new BoolFilter(false), Collections.singletonList(input + ".*"), null);
        try (RowStream rows = fs.query(DUMMY, target, null)) {
          assertEquals(1, rows.getHeader().getFieldSize());
          assertEquals(name + ".example\\.txt", rows.getHeader().getField(0).getName());
        }
      }
    }
  }

  @Test
  public void mixedFormatsKeepTagsKeysAndContents() throws Exception {
    create("one", "PARQUET", 0);
    create("two", "ARROW", 100);
    create("three", "TSFILE", 200);
    Map<String, Integer> bases = new HashMap<>();
    bases.put("one", 0);
    bases.put("two", 100);
    bases.put("three", 200);
    Files.write(root.resolve("iginx_one/table.tmp"), new byte[] {1});
    Map<Path, Integer> before = snapshot();
    for (String structure : Arrays.asList("FileLsm", "FileTree", "FileLsm")) {
      try (StorageService fs = mount(structure, "");
          RowStream rows = fs.query(DUMMY, ALL, null)) {
        Header header = rows.getHeader();
        assertEquals(3, header.getFieldSize());
        assertEquals(
            structure.equals("FileTree") ? "dir\\.v1.a.x" : "a.x", header.getField(0).getName());
        assertEquals(3, header.getFields().stream().map(Field::getTags).distinct().count());
        for (long key : new long[] {10, 30, 40}) {
          Row row = rows.next();
          assertEquals(key, row.getKey());
          for (int i = 0; i < 3; i++)
            assertEquals(
                key + bases.get(header.getField(i).getTags().get("site")), row.getValues()[i]);
        }
        assertFalse(rows.hasNext());
        if (structure.equals("FileLsm")) {
          DataBoundary b = fs.getUnits(null).get(DUMMY);
          assertEquals(10, b.getStartKey());
          assertEquals(41, b.getEndKey());
          assertEquals("a.x", b.getStartColumn());
        }
      }
    }
    assertEquals(before, snapshot());
    Files.delete(root.resolve("iginx_two/MANIFEST"));
    assertThrows(FileSystemException.class, () -> mount("FileLsm", ""));
    try (StorageService fs = mount("FileTree", "")) {
      assertThrows(FileSystemException.class, () -> columns(fs));
    }
    try (StorageService fs = mount("FileTree", "unreadable=SKIP")) {
      assertFalse(columns(fs).contains("dir\\.v1.iginx_two.LAYOUT"));
      assertTrue(columns(fs).contains("dir\\.v1.a.x"));
    }
  }

  @Test
  public void emptyHiddenAndCaseInsensitiveExternalFiles() throws Exception {
    Files.createDirectory(root.resolve("empty"));
    Files.write(root.resolve(".hidden"), new byte[] {7});
    Files.write(root.resolve("abc.iginx"), new byte[] {8});
    Files.write(
        root.resolve("input.CSV"), "\ufeffalpha,beta\nA,B\n".getBytes(StandardCharsets.UTF_8));
    try (StorageService fs = mount("FileTree", "dot=\"_\"")) {
      assertEquals(
          Arrays.asList(
              "dir_v1.abc_iginx",
              "dir_v1.empty",
              "dir_v1.input_CSV.alpha",
              "dir_v1.input_CSV.beta"),
          columns(fs));
      Files.write(root.resolve("empty/x"), new byte[] {9});
      assertTrue(columns(fs).contains("dir_v1.empty.x"));
      assertFalse(columns(fs).contains("dir_v1.empty"));
    }
    assertThrows(FileSystemException.class, () -> mount("FileLsm", ""));
  }

  @Test
  public void skipBadFileAndReadGbk() throws Exception {
    Files.write(root.resolve("bad.ipc"), new byte[] {1, 2, 3});
    Files.write(root.resolve("input.TSV"), "编号\t名称\n1\t测试\n".getBytes(Charset.forName("GBK")));
    try (StorageService fs = mount("FileTree", "formats.CSV.charset=GBK")) {
      assertThrows(FileSystemException.class, () -> columns(fs));
    }
    try (StorageService fs =
        mount("FileTree", "prefix=\"custom.root\"\nunreadable=SKIP\nformats.CSV.charset=GBK")) {
      assertEquals(
          Arrays.asList("custom.root.input\\.TSV.名称", "custom.root.input\\.TSV.编号"), columns(fs));
      try (RowStream rows = fs.query(DUMMY, ALL, null)) {
        assertTrue(rows.hasNext());
      }
    }
  }

  @Test
  public void incompatibleLibraryIsRejectedBeforeInitializingAnyUnit() throws Exception {
    Path empty = Files.createDirectory(root.resolve("iginx_new"));
    Path unit = root.resolve("iginx_existing");
    Path tables = Files.createDirectories(unit.resolve("tables"));
    Path bytes = Files.write(tables.resolve("old"), new byte[] {4, 9});
    StorageConfig config = new StorageConfig(root.toString(), FileLsm.NAME, ConfigFactory.empty());
    FileSystemException error =
        assertThrows(FileSystemException.class, () -> new StorageService(config, null));
    assertTrue(error.getMessage().contains("LegacyParquet unit"), error.getMessage());
    assertArrayEquals(new byte[] {4, 9}, Files.readAllBytes(bytes));
    try (Stream<Path> paths = Files.walk(root)) {
      assertEquals(
          new HashSet<>(Arrays.asList(root, empty, unit, tables, bytes)),
          paths.collect(Collectors.toSet()));
    }
    Path other = Files.createDirectory(temp.resolve("unrelated"));
    Files.createFile(other.resolve("notes.txt"));
    StorageConfig unknown =
        new StorageConfig(other.toString(), FileLsm.NAME, ConfigFactory.empty());
    assertThrows(FileSystemException.class, () -> new StorageService(unknown, null));
  }

  @Test
  public void immutableFormatAndLegacyBufferDiagnostics() throws Exception {
    create("old", "ARROW", 0);
    assertThrows(
        IOException.class,
        () ->
            new FileLsmManager(
                root.resolve("iginx_old"), new FileLsmConfig(ConfigFactory.empty())));
    IOException e =
        assertThrows(
            IOException.class,
            () -> new FileLsmConfig(ConfigFactory.parseString("write.buffer.size=1")));
    assertTrue(e.getMessage().contains("data.config.db.memtable.capacity"));
    assertTrue(e.getMessage().contains("data.config.db.memtable.timeout"));
  }

  @Test
  public void legacyParquetIsRemovedFromSourcesAndRegistry() throws Exception {
    Path source = Paths.get("src/main/java/cn/edu/tsinghua/iginx/filesystem");
    assertFalse(Files.exists(source.resolve("struct/legacy")));
    try (Stream<Path> files = Files.walk(source)) {
      for (Path path :
          (Iterable<Path>) files.filter(p -> p.toString().endsWith(".java"))::iterator) {
        String body = new String(Files.readAllBytes(path), StandardCharsets.UTF_8);
        assertFalse(body.contains("filesystem.struct.legacy."), path.toString());
      }
    }
    assertNull(
        cn.edu.tsinghua.iginx.filesystem.struct.FileStructureManager.getInstance()
            .getByName("LegacyParquet"));
  }

  @Test
  public void mixedLibraryInsideExternalDirectoryAndPartialUnit() throws Exception {
    Path parent = root;
    root = Files.createDirectory(parent.resolve("lib"));
    create("old", "ARROW", 0);
    Path unit = root.resolve("iginx_old");
    Files.write(parent.resolve("note"), new byte[] {1});
    root = parent;
    try (StorageService fs = mount("FileTree", "")) {
      assertEquals(Arrays.asList("dir\\.v1.lib.a.x", "dir\\.v1.note"), columns(fs));
    }
    try (Stream<Path> paths = Files.walk(unit)) {
      Path segment = paths.filter(f -> f.toString().endsWith(".arrow")).findFirst().get();
      root = segment.getParent();
      try (StorageService fs = mount("FileTree", "")) {
        assertFalse(columns(fs).stream().anyMatch(name -> name.endsWith(".a.x")));
      }
      byte[] bytes = Files.readAllBytes(segment);
      bytes[bytes.length / 2] ^= 1;
      Files.write(segment, bytes);
    }
    root = unit.getParent();
    assertThrows(FileSystemException.class, () -> mount("FileLsm", ""));
    try (StorageService fs = mount("FileTree", "unreadable=SKIP")) {
      assertFalse(columns(fs).contains("lib.iginx_old.MANIFEST"));
      assertFalse(columns(fs).contains("lib.a.x"));
    }
  }

  @Test
  public void retiredEntryHasActionableError() throws Exception {
    Map<String, String> params = new HashMap<>();
    params.put("dummy.struct", "LegacyFilesystem");
    params.put("dummy_dir", root.toString());
    params.put("iginx_port", "6888");
    cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta meta =
        new cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta(
            1,
            "127.0.0.1",
            6668,
            true,
            null,
            true,
            params,
            cn.edu.tsinghua.iginx.thrift.StorageEngineType.filesystem,
            0);
    Exception error =
        assertThrows(
            cn.edu.tsinghua.iginx.engine.physical.exception.StorageInitializationException.class,
            () -> new cn.edu.tsinghua.iginx.filesystem.FileSystemStorage(meta));
    assertTrue(error.getMessage().contains("FileTree"), error.getMessage());

    // LegacyParquet is rejected by name on the side that would be opened, and only there.
    for (boolean readOnly : new boolean[] {true, false}) {
      Map<String, String> legacy = new HashMap<>();
      legacy.put(readOnly ? "dummy.struct" : "data.struct", "LegacyParquet");
      legacy.put(readOnly ? "dummy_dir" : "dir", root.toString());
      legacy.put("iginx_port", "6888");
      cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta retired =
          new cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta(
              2,
              "127.0.0.1",
              6668,
              readOnly,
              null,
              readOnly,
              legacy,
              cn.edu.tsinghua.iginx.thrift.StorageEngineType.filesystem,
              0);
      Exception removed =
          assertThrows(
              cn.edu.tsinghua.iginx.engine.physical.exception.StorageInitializationException.class,
              () -> new cn.edu.tsinghua.iginx.filesystem.FileSystemStorage(retired));
      assertTrue(removed.getMessage().contains("has been removed"), removed.getMessage());
      assertTrue(removed.getMessage().contains("FileLsm"), removed.getMessage());
    }
  }

  @Test
  public void closedSnapshotsRefreshTogetherAndKeepExistingScans() throws Exception {
    create("one", "PARQUET", 0);
    try (StorageService fs = mount("FileLsm", "");
        RowStream pinned = fs.query(DUMMY, ALL, null)) {
      create("two", "ARROW", 100);
      try (RowStream rows = fs.query(DUMMY, ALL, null)) {
        assertEquals(2, rows.getHeader().getFieldSize());
        assertTrue(rows.hasNext());
      }
      try (RowStream counts =
          fs.query(DUMMY, ALL, cn.edu.tsinghua.iginx.thrift.AggregateType.COUNT)) {
        assertArrayEquals(new Object[] {3L, 3L}, counts.next().getValues());
      }
      assertEquals(1, pinned.getHeader().getFieldSize());
      assertEquals(10L, pinned.next().getKey());
      try (FileLsmManager writer =
          new FileLsmManager(root.resolve("iginx_one"), new FileLsmConfig(ConfigFactory.empty()))) {
        writer.delete(ALL);
      }
      try (RowStream rows = fs.query(DUMMY, ALL, null)) {
        assertEquals(1, rows.getHeader().getFieldSize());
        assertEquals(110L, rows.next().getValues()[0]);
      }
      assertEquals(30L, pinned.next().getKey());
      Files.write(root.resolve("iginx_two/MANIFEST"), new byte[] {0});
      assertThrows(FileSystemException.class, () -> fs.query(DUMMY, ALL, null));
    }
  }

  @Test
  public void unrelatedProjectionDoesNotOpenDataAndNewCatalogIsVisible() throws Exception {
    create("one", "ARROW", 0);
    Files.write(root.resolve("only.csv"), Arrays.asList("d:long", "1001", "1002", "1003"));
    try (StorageService fs = mount("FileTree", "")) {
      Path unit = root.resolve("iginx_one");
      Path file;
      try (Stream<Path> paths = Files.walk(unit)) {
        file = paths.filter(p -> p.toString().endsWith(".arrow")).findFirst().get();
      }
      byte[] valid = Files.readAllBytes(file);
      byte[] corrupt = valid.clone();
      corrupt[corrupt.length / 2] ^= 1;
      Files.write(file, corrupt);
      for (int i = 0; i < 3; i++) {
        try (RowStream rows =
            fs.query(
                DUMMY,
                new DataTarget(null, Collections.singletonList("dir\\.v1.only\\.csv.d"), null),
                null)) {
          for (long v = 1001; v <= 1003; v++) assertEquals(v, rows.next().getValues()[0]);
          assertFalse(rows.hasNext());
        }
      }
      assertThrows(FileSystemException.class, () -> columns(fs));
      Files.write(file, valid);
      assertTrue(columns(fs).contains("dir\\.v1.a.x"));
      try (FileLsmManager writer =
          new FileLsmManager(
              unit, new FileLsmConfig(ConfigFactory.parseString("db.storage.fileFormat=ARROW")))) {
        writer.delete(ALL);
      }
      assertFalse(columns(fs).contains("dir\\.v1.a.x"));
    }
  }
}
