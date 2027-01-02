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
package cn.edu.tsinghua.iginx.transform.data;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.transform.exception.WriteBatchException;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class FileAppendWriterTest {

  @TempDir Path folder;

  @Test
  public void testWriteFailureIsThrownWithFileName() throws IOException {
    File file = Files.createFile(folder.resolve("export.txt")).toFile();
    FileAppendWriter writer = new FileAppendWriter(file.getPath());
    // a directory in place of the export file makes every write fail
    assertTrue(file.delete());
    assertTrue(file.mkdir());

    Header header = new Header(Collections.singletonList(new Field("x", DataType.LONG)));
    WriteBatchException e =
        assertThrows(WriteBatchException.class, () -> writer.write(new BatchData(header)));
    assertTrue(
        e.getMessage().startsWith("Fail to write transform result to file:"), e.getMessage());
    assertTrue(e.getMessage().contains(file.getName()), e.getMessage());
  }
}
