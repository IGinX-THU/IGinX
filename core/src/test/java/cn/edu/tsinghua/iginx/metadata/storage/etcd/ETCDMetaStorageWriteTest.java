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
package cn.edu.tsinghua.iginx.metadata.storage.etcd;

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.KV;
import io.etcd.jetcd.Watch;
import io.etcd.jetcd.api.RangeResponse;
import io.etcd.jetcd.kv.GetResponse;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** 持有锁时写入的数据必须等待写入完成，写入失败时要报告 */
public class ETCDMetaStorageWriteTest {

  private static final Map<FragmentMeta, Long> STATISTICS =
      Collections.singletonMap(new FragmentMeta("a", "b", 0, 100), 1L);

  private static final Map<FragmentMeta, Long> NOTHING = Collections.emptyMap();

  private interface Write {
    void run(ETCDMetaStorage storage) throws Exception;
  }

  private static Stream<Arguments> writes() {
    return Stream.of(
        write("write heat", s -> s.updateFragmentHeat(STATISTICS, NOTHING)),
        write("read heat", s -> s.updateFragmentHeat(NOTHING, STATISTICS)),
        write("write requests", s -> s.updateFragmentRequests(STATISTICS, NOTHING)),
        write("read requests", s -> s.updateFragmentRequests(NOTHING, STATISTICS)),
        write("increment heat counter", ETCDMetaStorage::incrementFragmentHeatCounter),
        write("reset heat counter", ETCDMetaStorage::resetFragmentHeatCounter),
        write("reset requests counter", ETCDMetaStorage::resetFragmentRequestsCounter),
        write("increment reshard counter", ETCDMetaStorage::incrementReshardCounter),
        write("reset reshard counter", ETCDMetaStorage::resetReshardCounter),
        write("max active end key", s -> s.addOrUpdateMaxActiveEndKeyStatistics(1)));
  }

  private static Arguments write(String name, Write write) {
    return Arguments.of(name, write);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("writes")
  public void failedWriteIsReported(String name, Write write) throws Exception {
    ETCDMetaStorage storage = new ETCDMetaStorage(clientWithFailingWrites());
    try {
      Exception failure = assertThrows(Exception.class, () -> write.run(storage));
      Throwable cause = failure;
      while (cause.getCause() != null) {
        cause = cause.getCause();
      }
      assertEquals("write failed", cause.getMessage());
    } finally {
      storage.close();
    }
  }

  /** 读取返回空结果，写入总是失败 */
  private static Client clientWithFailingWrites() {
    CompletableFuture<Object> failed = new CompletableFuture<>();
    failed.completeExceptionally(new IllegalStateException("write failed"));
    GetResponse empty = new GetResponse(RangeResponse.getDefaultInstance(), ByteSequence.EMPTY);
    KV kv =
        fake(
            KV.class,
            (proxy, method, args) ->
                method.getName().equals("get") ? CompletableFuture.completedFuture(empty) : failed);
    Watch watch = fake(Watch.class, (proxy, method, args) -> null);
    return fake(
        Client.class,
        (proxy, method, args) -> {
          switch (method.getName()) {
            case "getKVClient":
              return kv;
            case "getWatchClient":
              return watch;
            default:
              return null;
          }
        });
  }

  private static <T> T fake(Class<T> type, InvocationHandler handler) {
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
  }
}
