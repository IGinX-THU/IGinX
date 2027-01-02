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
package cn.edu.tsinghua.iginx.vectordb;

import static cn.edu.tsinghua.iginx.vectordb.tools.Constants.MILVUS_PRIMARY_FIELD_NAME;

import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import io.milvus.grpc.*;
import java.io.Closeable;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 只在内存里记录“哪个库的哪个 collection 写入了哪些主键”的 Milvus 服务端，监听本机的空闲端口。
 *
 * <p>和真实的 Milvus 一样，请求属于哪个库由连接上的 dbname 头决定，库不存在时请求失败。
 */
class FakeMilvusServer extends MilvusServiceGrpc.MilvusServiceImplBase
    implements ServerInterceptor, Closeable {

  private static final Metadata.Key<String> DB_HEADER =
      Metadata.Key.of("dbname", Metadata.ASCII_STRING_MARSHALLER);
  private static final Context.Key<String> DB = Context.key("dbname");
  private static final Status OK = Status.newBuilder().build();

  private static class Collection {
    CollectionSchema schema;
    final TreeSet<Long> keys = new TreeSet<>();
  }

  private final Map<String, Map<String, Collection>> databases = new ConcurrentHashMap<>();
  private final AtomicInteger connects = new AtomicInteger();
  private final AtomicBoolean failNextConnect = new AtomicBoolean();
  private final Server server;

  FakeMilvusServer() throws IOException {
    databases.put("default", new ConcurrentHashMap<>());
    server =
        NettyServerBuilder.forAddress(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))
            .addService(ServerInterceptors.intercept(this, this))
            .build()
            .start();
  }

  int port() {
    return server.getPort();
  }

  /** 到目前为止客户端建立连接的次数。 */
  int connects() {
    return connects.get();
  }

  void failNextConnect() {
    failNextConnect.set(true);
  }

  boolean hasDatabase(String database) {
    return databases.containsKey(database);
  }

  /** 库中每个 collection 现有的主键；库不存在时抛出空指针异常。 */
  List<TreeSet<Long>> keys(String database) {
    List<TreeSet<Long>> result = new ArrayList<>();
    for (Collection collection : databases.get(database).values()) {
      synchronized (collection) {
        result.add(new TreeSet<>(collection.keys));
      }
    }
    return result;
  }

  @Override
  public void close() {
    server.shutdownNow();
  }

  @Override
  public <Q, R> ServerCall.Listener<Q> interceptCall(
      ServerCall<Q, R> call, Metadata headers, ServerCallHandler<Q, R> next) {
    String database = headers.get(DB_HEADER);
    return Contexts.interceptCall(
        Context.current().withValue(DB, database == null ? "default" : database),
        call,
        headers,
        next);
  }

  private static <T> void reply(StreamObserver<T> out, T value) {
    out.onNext(value);
    out.onCompleted();
  }

  private static Status error(String reason) {
    return Status.newBuilder()
        .setErrorCode(ErrorCode.UnexpectedError)
        .setCode(65535)
        .setReason(reason)
        .build();
  }

  /** 当前请求所在库的 collection；库不存在时返回 null。 */
  private Map<String, Collection> database() {
    return databases.get(DB.get());
  }

  private Collection collection(String name) {
    Map<String, Collection> database = database();
    return database == null ? null : database.get(name);
  }

  private Status status(String collection) {
    return collection(collection) == null
        ? error("collection not found[database=" + DB.get() + "][collection=" + collection + "]")
        : OK;
  }

  @Override
  public void connect(ConnectRequest request, StreamObserver<ConnectResponse> out) {
    connects.incrementAndGet();
    Status status = failNextConnect.getAndSet(false) ? error("connect refused") : OK;
    reply(out, ConnectResponse.newBuilder().setStatus(status).build());
  }

  @Override
  public void getVersion(GetVersionRequest request, StreamObserver<GetVersionResponse> out) {
    reply(out, GetVersionResponse.newBuilder().setStatus(OK).setVersion("fake").build());
  }

  @Override
  public void listDatabases(
      ListDatabasesRequest request, StreamObserver<ListDatabasesResponse> out) {
    reply(
        out,
        ListDatabasesResponse.newBuilder().setStatus(OK).addAllDbNames(databases.keySet()).build());
  }

  @Override
  public void createDatabase(CreateDatabaseRequest request, StreamObserver<Status> out) {
    databases.putIfAbsent(request.getDbName(), new ConcurrentHashMap<>());
    reply(out, OK);
  }

  @Override
  public void dropDatabase(DropDatabaseRequest request, StreamObserver<Status> out) {
    databases.remove(request.getDbName());
    reply(out, OK);
  }

  @Override
  public void showCollections(
      ShowCollectionsRequest request, StreamObserver<ShowCollectionsResponse> out) {
    Map<String, Collection> database = database();
    ShowCollectionsResponse.Builder response = ShowCollectionsResponse.newBuilder();
    if (database == null) {
      response.setStatus(error("database not found[database=" + DB.get() + "]"));
    } else {
      response.setStatus(OK).addAllCollectionNames(database.keySet());
    }
    reply(out, response.build());
  }

  @Override
  public void hasCollection(HasCollectionRequest request, StreamObserver<BoolResponse> out) {
    reply(
        out,
        BoolResponse.newBuilder()
            .setStatus(OK)
            .setValue(collection(request.getCollectionName()) != null)
            .build());
  }

  @Override
  public void createCollection(CreateCollectionRequest request, StreamObserver<Status> out) {
    Map<String, Collection> database = database();
    if (database == null) {
      reply(out, error("database not found[database=" + DB.get() + "]"));
      return;
    }
    Collection collection = new Collection();
    try {
      collection.schema = CollectionSchema.parseFrom(request.getSchema());
    } catch (InvalidProtocolBufferException e) {
      reply(out, error(e.toString()));
      return;
    }
    database.putIfAbsent(request.getCollectionName(), collection);
    reply(out, OK);
  }

  @Override
  public void dropCollection(DropCollectionRequest request, StreamObserver<Status> out) {
    Status status = status(request.getCollectionName());
    if (status == OK) database().remove(request.getCollectionName());
    reply(out, status);
  }

  @Override
  public void describeCollection(
      DescribeCollectionRequest request, StreamObserver<DescribeCollectionResponse> out) {
    Collection collection = collection(request.getCollectionName());
    DescribeCollectionResponse.Builder response =
        DescribeCollectionResponse.newBuilder()
            .setStatus(status(request.getCollectionName()))
            .setCollectionName(request.getCollectionName());
    if (collection != null) response.setSchema(collection.schema);
    reply(out, response.build());
  }

  @Override
  public void createIndex(CreateIndexRequest request, StreamObserver<Status> out) {
    reply(out, status(request.getCollectionName()));
  }

  @Override
  public void describeIndex(
      DescribeIndexRequest request, StreamObserver<DescribeIndexResponse> out) {
    reply(
        out,
        DescribeIndexResponse.newBuilder()
            .setStatus(status(request.getCollectionName()))
            .addIndexDescriptions(
                IndexDescription.newBuilder()
                    .setFieldName(request.getFieldName())
                    .setIndexName(request.getIndexName())
                    .setState(IndexState.Finished))
            .build());
  }

  @Override
  public void loadCollection(LoadCollectionRequest request, StreamObserver<Status> out) {
    reply(out, status(request.getCollectionName()));
  }

  @Override
  public void getLoadState(GetLoadStateRequest request, StreamObserver<GetLoadStateResponse> out) {
    reply(
        out,
        GetLoadStateResponse.newBuilder()
            .setStatus(status(request.getCollectionName()))
            .setState(LoadState.LoadStateLoaded)
            .build());
  }

  @Override
  public void upsert(UpsertRequest request, StreamObserver<MutationResult> out) {
    Collection collection = collection(request.getCollectionName());
    if (collection != null) {
      synchronized (collection) {
        for (FieldData field : request.getFieldsDataList()) {
          if (field.getFieldName().equals(MILVUS_PRIMARY_FIELD_NAME)) {
            collection.keys.addAll(field.getScalars().getLongData().getDataList());
          }
        }
      }
    }
    reply(
        out,
        MutationResult.newBuilder()
            .setStatus(status(request.getCollectionName()))
            .setInsertCnt(request.getNumRows())
            .build());
  }

  /** 忽略过滤条件，删除 collection 的全部主键。 */
  @Override
  public void delete(DeleteRequest request, StreamObserver<MutationResult> out) {
    Collection collection = collection(request.getCollectionName());
    if (collection != null) {
      synchronized (collection) {
        collection.keys.clear();
      }
    }
    reply(out, MutationResult.newBuilder().setStatus(status(request.getCollectionName())).build());
  }

  /** 查询结果总是空的。 */
  @Override
  public void query(QueryRequest request, StreamObserver<QueryResults> out) {
    reply(out, QueryResults.newBuilder().setStatus(status(request.getCollectionName())).build());
  }
}
