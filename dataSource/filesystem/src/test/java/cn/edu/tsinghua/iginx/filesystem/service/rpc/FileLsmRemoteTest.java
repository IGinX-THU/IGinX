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
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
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

  /** Passes connections on to a server, and can cut them all as the death of the server would. */
  private static final class Relay implements AutoCloseable {
    final ServerSocket listener = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    final java.util.List<Socket> sockets = new java.util.concurrent.CopyOnWriteArrayList<>();
    final InetSocketAddress target;
    int accepted;

    Relay(InetSocketAddress target) throws Exception {
      this.target = target;
      Thread acceptor =
          new Thread(
              () -> {
                try {
                  while (true) {
                    Socket client = listener.accept();
                    Socket server = new Socket(target.getAddress(), target.getPort());
                    synchronized (this) {
                      accepted++;
                    }
                    sockets.add(client);
                    sockets.add(server);
                    pump(client, server);
                    pump(server, client);
                  }
                } catch (Exception closed) {
                  // the test is over
                }
              });
      acceptor.setDaemon(true);
      acceptor.start();
    }

    private void pump(Socket from, Socket to) {
      Thread thread =
          new Thread(
              () -> {
                byte[] buffer = new byte[8192];
                try {
                  int n;
                  while ((n = from.getInputStream().read(buffer)) >= 0) {
                    to.getOutputStream().write(buffer, 0, n);
                    to.getOutputStream().flush();
                  }
                } catch (Exception cut) {
                  // either side went away
                } finally {
                  try {
                    to.close();
                  } catch (Exception ignored) {
                    // already closed
                  }
                }
              });
      thread.setDaemon(true);
      thread.start();
    }

    InetSocketAddress address() {
      return new InetSocketAddress(listener.getInetAddress(), listener.getLocalPort());
    }

    synchronized int accepted() {
      return accepted;
    }

    void cutAll() throws Exception {
      for (Socket socket : sockets) socket.close();
      sockets.clear();
    }

    @Override
    public void close() throws Exception {
      listener.close();
      cutAll();
    }
  }

  /**
   * After the peer was restarted, the connections that waited in the pool are dead, and nothing
   * tells so before they are used. The first requests must not pay for that.
   */
  @Test
  @Timeout(value = 120, threadMode = SEPARATE_THREAD)
  public void requestOnAConnectionThatOutlivedItsPeerIsSentAgain() throws Exception {
    String root = Files.createDirectory(dir.resolve("restart")).toString();
    StorageConfig config =
        new StorageConfig(
            root, "FileLsm", ConfigFactory.parseString("db.storage.fileFormat=PARQUET"));
    InetSocketAddress address = loopback();
    DataUnit unit = new DataUnit(false).setName("split");
    try (StorageService storage = new StorageService(config, null);
        Server server = new Server(address, storage);
        Relay relay = new Relay(address);
        RemoteService remote = new RemoteService(relay.address(), new ClientConfig())) {
      remote.insert(unit, new RowDataView(RawInsertedMappingTest.rowData(), 1, 3, 0, 3));
      assertEquals(1, relay.accepted()); // one connection, now waiting in the pool

      relay.cutAll(); // the peer "restarts"
      Thread.sleep(200);
      // a write, a read and a delete: each would have failed on the dead connection
      remote.insert(unit, new ColumnDataView(RawInsertedMappingTest.columnData(), 3, 4, 1, 3));
      assertEquals(2, relay.accepted());
      relay.cutAll();
      Thread.sleep(200);
      try (RowStream result = remote.query(unit, new DataTarget(null, null, null), null)) {
        assertTrue(result.hasNext());
      }
      relay.cutAll();
      Thread.sleep(200);
      remote.delete(unit, new DataTarget(new KeyFilter(Op.E, 999L), null, null));
      assertEquals(4, relay.accepted());
    }
  }

  /** A peer that is really gone still fails the request, and at once: there is no second try. */
  @Test
  @Timeout(value = 120, threadMode = SEPARATE_THREAD)
  public void requestToAPeerThatIsGoneStillFails() throws Exception {
    String root = Files.createDirectory(dir.resolve("gone")).toString();
    StorageConfig config =
        new StorageConfig(
            root, "FileLsm", ConfigFactory.parseString("db.storage.fileFormat=PARQUET"));
    InetSocketAddress address = loopback();
    DataUnit unit = new DataUnit(false).setName("split");
    try (StorageService storage = new StorageService(config, null);
        Server server = new Server(address, storage);
        Relay relay = new Relay(address);
        RemoteService remote = new RemoteService(relay.address(), new ClientConfig())) {
      remote.insert(unit, new RowDataView(RawInsertedMappingTest.rowData(), 1, 3, 0, 3));
      relay.close();
      Thread.sleep(200);
      assertThrows(Exception.class, () -> remote.getUnits(null));
      assertThrows(Exception.class, () -> remote.getUnits(null));
    }
  }

  private static InetSocketAddress loopback() throws Exception {
    try (ServerSocket socket = new ServerSocket(0, 0, InetAddress.getLoopbackAddress())) {
      return new InetSocketAddress(InetAddress.getLoopbackAddress(), socket.getLocalPort());
    }
  }
}
