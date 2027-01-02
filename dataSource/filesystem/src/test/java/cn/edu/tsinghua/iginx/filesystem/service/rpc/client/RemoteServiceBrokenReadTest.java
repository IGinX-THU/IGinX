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
package cn.edu.tsinghua.iginx.filesystem.service.rpc.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawData;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawDataType;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RowDataView;
import cn.edu.tsinghua.iginx.filesystem.service.rpc.client.pool.ForwardTTransport;
import cn.edu.tsinghua.iginx.filesystem.service.rpc.client.pool.PooledTTransport;
import cn.edu.tsinghua.iginx.filesystem.service.rpc.client.pool.TTransportPool;
import cn.edu.tsinghua.iginx.filesystem.service.rpc.server.Server;
import cn.edu.tsinghua.iginx.filesystem.service.storage.StorageConfig;
import cn.edu.tsinghua.iginx.filesystem.service.storage.StorageService;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataUnit;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.Bitmap;
import com.typesafe.config.ConfigFactory;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.apache.thrift.transport.TSocket;
import org.apache.thrift.transport.TTransport;
import org.apache.thrift.transport.TTransportException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * A read between two nodes that runs out of memory in the middle of a response, over a real server
 * and real sockets. The connection is left with the rest of that response in it: it must not serve
 * the next request, which would take those bytes for its own answer ("out of sequence response").
 */
public class RemoteServiceBrokenReadTest {

  @TempDir Path dir;

  private final AtomicBoolean outOfMemory = new AtomicBoolean();

  private final AtomicInteger connections = new AtomicInteger();

  /** A socket whose reads fail like an allocation does, once, after the response has begun. */
  private final class Exhausted extends ForwardTTransport {
    private int read;

    Exhausted(TTransport socket) {
      super(socket);
    }

    private void use(int bytes) {
      read += bytes;
      if (read > 16 && outOfMemory.compareAndSet(true, false)) {
        throw new OutOfMemoryError("Java heap space");
      }
    }

    @Override
    public int read(byte[] buf, int off, int len) throws TTransportException {
      int n = super.read(buf, off, len);
      use(n);
      return n;
    }

    @Override
    public int readAll(byte[] buf, int off, int len) throws TTransportException {
      int n = super.readAll(buf, off, len);
      use(n);
      return n;
    }
  }

  private static DataView rows(long... keys) {
    List<Long> keyList = new ArrayList<>();
    List<Bitmap> bitmaps = new ArrayList<>();
    Object[] values = new Object[keys.length];
    for (int i = 0; i < keys.length; i++) {
      keyList.add(keys[i]);
      Bitmap bitmap = new Bitmap(1);
      bitmap.mark(0);
      bitmaps.add(bitmap);
      values[i] = new Object[] {keys[i] * 10};
    }
    RawData raw =
        new RawData(
            Collections.singletonList("t.v"),
            Collections.emptyList(),
            keyList,
            values,
            Collections.singletonList(DataType.LONG),
            bitmaps,
            RawDataType.Row);
    return new RowDataView(raw, 0, 1, 0, keys.length);
  }

  private static List<Long> keys(RowStream rows) throws Exception {
    List<Long> result = new ArrayList<>();
    try (RowStream stream = rows) {
      while (stream.hasNext()) result.add(stream.next().getKey());
    }
    return result;
  }

  @Test
  @Timeout(value = 120, threadMode = SEPARATE_THREAD)
  public void connectionLeftInTheMiddleOfAResponseServesNoOtherRequest() throws Exception {
    InetSocketAddress address;
    try (ServerSocket socket = new ServerSocket(0, 0, InetAddress.getLoopbackAddress())) {
      address = new InetSocketAddress(InetAddress.getLoopbackAddress(), socket.getLocalPort());
    }
    StorageConfig config =
        new StorageConfig(
            Files.createDirectory(dir.resolve("data")).toString(),
            "FileLsm",
            ConfigFactory.parseString("db.storage.fileFormat=PARQUET"));
    GenericObjectPoolConfig<PooledTTransport> poolConfig = new GenericObjectPoolConfig<>();
    poolConfig.setMaxTotal(2);
    poolConfig.setMaxWait(java.time.Duration.ofSeconds(10)); // a leaked slot fails, not hangs
    TTransportPool pool =
        new TTransportPool(
            () -> {
              connections.incrementAndGet();
              return new Exhausted(new TSocket(address.getHostString(), address.getPort()));
            },
            poolConfig);
    DataUnit unit = new DataUnit(false).setName("unit");
    DataTarget all = new DataTarget(null, null, null);
    try (StorageService storage = new StorageService(config, null);
        Server server = new Server(address, storage);
        RemoteService remote = new RemoteService(pool)) {
      remote.insert(unit, rows(1, 2, 3));
      assertEquals(java.util.Arrays.asList(1L, 2L, 3L), keys(remote.query(unit, all, null)));
      assertEquals(1, connections.get());

      for (int round = 0; round < 3; round++) {
        outOfMemory.set(true);
        assertThrows(OutOfMemoryError.class, () -> remote.query(unit, all, null));
        // every request after it gets its own answer, whole
        for (int i = 0; i < 4; i++) {
          assertEquals(java.util.Arrays.asList(1L, 2L, 3L), keys(remote.query(unit, all, null)));
        }
        remote.insert(unit, rows(1));
        assertTrue(remote.getUnits(null) != null);
      }
      // the three broken connections are gone, with their slots given back
      assertEquals(3, pool.getDestroyedCount());
      assertEquals(0, pool.getNumActive());
      assertEquals(4, connections.get());
    }
  }
}
