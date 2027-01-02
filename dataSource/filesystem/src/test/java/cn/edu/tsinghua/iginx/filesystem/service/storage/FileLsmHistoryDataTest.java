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

import cn.edu.tsinghua.iginx.filesystem.common.FileSystemException;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.FileLsm;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataBoundary;
import com.typesafe.config.ConfigFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class FileLsmHistoryDataTest extends AbstractHistoryDataTest {

  public FileLsmHistoryDataTest() {
    super(FileLsm.NAME, ConfigFactory.empty(), ConfigFactory.empty());
  }

  // A FileLsm mount reports the visible keys, with the last key exclusive.
  @Override
  protected DataBoundary keyBoundary(long first, long last) {
    return new DataBoundary(first, last + 1);
  }

  // An empty directory is not a FileLsm library, so there is nothing to mount.
  @Test
  @Override
  public void testNoData() {
    FileSystemException error =
        Assertions.assertThrows(FileSystemException.class, this::newDummyService);
    Assertions.assertTrue(error.getMessage().contains("No FileLsm units"), error.getMessage());
  }
}
