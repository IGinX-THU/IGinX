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
package cn.edu.tsinghua.iginx.filesystem.service.rpc;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.engine.shared.data.write.*;
import cn.edu.tsinghua.iginx.filesystem.service.rpc.client.*;
import cn.edu.tsinghua.iginx.filesystem.service.rpc.server.Server;
import cn.edu.tsinghua.iginx.filesystem.service.storage.*;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataUnit;
import com.typesafe.config.ConfigFactory;
import java.net.*;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

public class FileLsmRemoteTest {
  @TempDir Path dir;

  @Test
  @Timeout(value = 120, threadMode = SEPARATE_THREAD)
  public void slicedWritesAndRemoteRemount() throws Exception {
    for (String format : new String[] {"PARQUET", "ARROW", "TSFILE"}) {
      String root = Files.createDirectory(dir.resolve(format)).toString();
      StorageConfig config =
          new StorageConfig(
              root, "FileLsm", ConfigFactory.parseString("db.storage.fileFormat=" + format));
      InetSocketAddress address = loopback();
      try (StorageService storage = new StorageService(config, null);
          Server server = new Server(address, storage);
          RemoteService remote = new RemoteService(address, new ClientConfig())) {
        DataUnit unit = new DataUnit(false).setName("split");
        remote.insert(unit, new RowDataView(RawInsertedMappingTest.rowData(), 1, 3, 0, 3));
        remote.insert(unit, new ColumnDataView(RawInsertedMappingTest.columnData(), 3, 4, 1, 3));
      }
      for (int attempt = 0; attempt < 2; attempt++) {
        address = loopback();
        try (StorageService storage =
                new StorageService(
                    null, new StorageConfig(root, "FileLsm", ConfigFactory.empty()));
            Server server = new Server(address, storage);
            RemoteService remote = new RemoteService(address, new ClientConfig());
            RowStream result =
                remote.query(new DataUnit(true), new DataTarget(null, null, null), null)) {
          assertEquals(3, result.getHeader().getFieldSize());
          assertEquals(10L, result.next().getKey());
          Row middle = result.next();
          assertEquals(20L, middle.getKey());
          assertArrayEquals(new Object[] {null, 2.5, null}, middle.getValues());
          Row last = result.next();
          assertEquals(30L, last.getKey());
          assertEquals(9, last.getValues()[2]);
          assertFalse(result.hasNext());
          assertEquals(31, remote.getUnits(null).get(new DataUnit(true)).getEndKey());
        }
      }
    }
  }

  private static InetSocketAddress loopback() throws Exception {
    try (ServerSocket socket = new ServerSocket(0, 0, InetAddress.getLoopbackAddress())) {
      return new InetSocketAddress(InetAddress.getLoopbackAddress(), socket.getLocalPort());
    }
  }
}
