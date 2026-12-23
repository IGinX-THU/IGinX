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
package cn.edu.tsinghua.iginx.vectordb.tools;

import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import io.milvus.client.MilvusClient;
import io.milvus.client.MilvusServiceClient;
import io.milvus.grpc.LoadState;
import io.milvus.param.ConnectParam;
import io.milvus.param.R;
import io.milvus.param.collection.DescribeCollectionParam;
import io.milvus.param.collection.GetLoadStateParam;
import io.milvus.param.collection.LoadCollectionParam;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * SDK 2.4.7's V2 boolean hides the difference between Loading, NotLoad and NotExist. Use the same
 * SDK's full state API on a dedicated channel. Database selection is per request, so readers never
 * hold a pooled data connection while waiting for a load.
 */
final class MilvusLoadClient implements CollectionLoads.Loader {
  private final MilvusClient client;

  MilvusLoadClient(StorageEngineMeta meta) {
    Map<String, String> params = meta.getExtraParams();
    String protocol = params.getOrDefault(Constants.DB_PROTOCOL, Constants.DEFAULT_DB_PROTOCOL);
    ConnectParam.Builder builder =
        ConnectParam.newBuilder()
            .withHost(meta.getIp())
            .withPort(meta.getPort())
            .withSecure("https".equalsIgnoreCase(protocol) || "grpcs".equalsIgnoreCase(protocol))
            .withConnectTimeout(Constants.DEFAULT_MILVUS_CONNECT_TIMEOUT, TimeUnit.MILLISECONDS);
    String username = params.get("username");
    if (username != null && !username.isEmpty()) {
      builder.withAuthorization(username, params.getOrDefault("password", ""));
    }
    client = new MilvusServiceClient(builder.build());
  }

  private MilvusClient rpc(long deadline) throws TimeoutException, InterruptedException {
    if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
    long left = deadline - System.nanoTime();
    if (left <= 0) throw new TimeoutException("Milvus collection readiness deadline expired");
    return client.withTimeout(
        Math.max(1, TimeUnit.NANOSECONDS.toMillis(left)), TimeUnit.MILLISECONDS);
  }

  private static <T> T checked(R<T> result) throws Exception {
    if (result.getException() != null) throw result.getException();
    if (result.getStatus() != 0 || result.getData() == null) {
      throw new IllegalStateException("Invalid Milvus response, status " + result.getStatus());
    }
    return result.getData();
  }

  @Override
  public long id(String db, String name, long deadline) throws Exception {
    return checked(
            rpc(deadline)
                .describeCollection(
                    DescribeCollectionParam.newBuilder()
                        .withDatabaseName(NameUtils.escape(db))
                        .withCollectionName(NameUtils.escape(name))
                        .build()))
        .getCollectionID();
  }

  @Override
  public void load(String db, String name, long deadline) throws Exception {
    String database = NameUtils.escape(db);
    String collection = NameUtils.escape(name);
    GetLoadStateParam state =
        GetLoadStateParam.newBuilder()
            .withDatabaseName(database)
            .withCollectionName(collection)
            .build();
    awaitState(
        () -> checked(rpc(deadline).getLoadState(state)).getState(),
        () ->
            checked(
                rpc(deadline)
                    .loadCollection(
                        LoadCollectionParam.newBuilder()
                            .withDatabaseName(database)
                            .withCollectionName(collection)
                            .withSyncLoad(false)
                            .build())),
        deadline);
  }

  static void awaitState(
      java.util.concurrent.Callable<LoadState> state,
      java.util.concurrent.Callable<?> submit,
      long deadline)
      throws Exception {
    // Only a confirmed transition to NotLoad authorizes a submission. An external
    // release can return a previously Loading collection to NotLoad before our next poll.
    boolean submitted = false;
    while (true) {
      if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
      if (deadline - System.nanoTime() <= 0)
        throw new TimeoutException("Milvus collection did not become ready");
      LoadState current = state.call();
      switch (current) {
        case LoadStateLoaded:
          return;
        case LoadStateLoading:
          submitted = false;
          break;
        case LoadStateNotLoad:
          if (!submitted) {
            submit.call();
            submitted = true;
            continue;
          }
          break;
        default:
          throw new IllegalStateException("Milvus collection state is " + current);
      }
      long left = deadline - System.nanoTime();
      if (left > 0) TimeUnit.NANOSECONDS.sleep(Math.min(left, TimeUnit.MILLISECONDS.toNanos(250)));
    }
  }

  @Override
  public void close() {
    client.close();
  }
}
