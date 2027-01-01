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
package cn.edu.tsinghua.iginx.filesystem.security;

import static cn.edu.tsinghua.iginx.filesystem.security.EtcdClusterAuthIT.*;
import static cn.edu.tsinghua.iginx.metadata.storage.constant.Constant.*;
import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.metadata.storage.etcd.ETCDMetaStorage;
import cn.edu.tsinghua.iginx.utils.JsonUtils;
import io.etcd.jetcd.Client;

/** Separate JVM so this metadata client never changes another test's singletons. */
public final class EtcdStatisticsProbe {
  public static void main(String[] args) {
    try (Client client = client(args[0], "iginx")) {
      ETCDMetaStorage storage = new ETCDMetaStorage();
      try {
        assertEquals(0, storage.getTimeseriesHeatCounter());
        assertEquals(0, storage.getFragmentRequestsCounter());
        assertEquals(0, storage.getFragmentHeatCounter());
        assertEquals(0L, storage.getMaxActiveEndKeyStatistics());
        String[] keys = {
          STATISTICS_TIMESERIES_HEAT_COUNTER_PREFIX,
          STATISTICS_FRAGMENT_REQUESTS_COUNTER_PREFIX,
          STATISTICS_FRAGMENT_HEAT_COUNTER_PREFIX,
          RESHARD_COUNTER_NODE_PREFIX,
          MAX_ACTIVE_END_TIME_STATISTICS_NODE
        };
        for (int i = 0; i < keys.length; i++)
          await(
              client
                  .getKVClient()
                  .put(
                      b(keys[i]),
                      io.etcd.jetcd.ByteSequence.from(
                          JsonUtils.toJson(i == 4 ? 1L << 40 : i + 7))));
        assertEquals(7, storage.getTimeseriesHeatCounter());
        storage.incrementTimeseriesHeatCounter();
        assertEquals(8, storage.getTimeseriesHeatCounter());
        assertEquals(8, storage.getFragmentRequestsCounter());
        assertEquals(9, storage.getFragmentHeatCounter());
        java.lang.reflect.Method counter =
            ETCDMetaStorage.class.getDeclaredMethod("getReshardCounter");
        counter.setAccessible(true);
        assertEquals(10, counter.invoke(storage));
        assertEquals(1L << 40, storage.getMaxActiveEndKeyStatistics());
        java.lang.reflect.Method status =
            ETCDMetaStorage.class.getDeclaredMethod("getReshardStatus");
        status.setAccessible(true);
        @SuppressWarnings({"rawtypes", "unchecked"})
        Object expected =
            Enum.valueOf((Class<? extends Enum>) status.getReturnType(), "NON_RESHARDING");
        await(
            client
                .getKVClient()
                .put(
                    b(RESHARD_STATUS_NODE_PREFIX),
                    io.etcd.jetcd.ByteSequence.from(JsonUtils.toJson(expected))));
        assertEquals(expected, status.invoke(storage));
        System.out.println("Six exact metadata keys verified, including 64-bit end key");
      } finally {
        storage.close();
      }
    } catch (Throwable failure) {
      failure.printStackTrace();
      System.exit(1);
    }
    System.exit(0);
  }
}
