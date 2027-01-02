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

import cn.edu.tsinghua.iginx.engine.logical.utils.LogicalFilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.data.read.FilterRowStreamWrapper;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.filesystem.common.FileSystemException;
import cn.edu.tsinghua.iginx.filesystem.service.Service;
import cn.edu.tsinghua.iginx.filesystem.service.rpc.client.pool.PooledTTransport;
import cn.edu.tsinghua.iginx.filesystem.service.rpc.client.pool.TTransportPool;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.thrift.*;
import cn.edu.tsinghua.iginx.thrift.AggregateType;
import java.net.InetSocketAddress;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.transport.TTransport;
import org.apache.thrift.transport.TTransportException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RemoteService implements Service {

  private static final Logger LOGGER = LoggerFactory.getLogger(RemoteService.class);

  protected final TTransportPool pool;

  public RemoteService(InetSocketAddress address, ClientConfig config) {
    LOGGER.info("will connect to file store server at {}", address);
    this.pool = new TSocketPool(address, config);
  }

  /** Over connections of the caller's making. */
  RemoteService(TTransportPool pool) {
    this.pool = pool;
  }

  private FileSystemRpc.Client wrapClient(TTransport transport) {
    return new FileSystemRpc.Client(new TBinaryProtocol(transport));
  }

  private interface Exchange<T> {
    T with(FileSystemRpc.Client client) throws Exception;
  }

  /**
   * One request and its response on a connection of the pool. The connection goes back to the pool
   * only if the response was read to the end.
   *
   * <p>A connection that waited in the pool may have outlived its peer: the peer was restarted, and
   * nothing tells so before the next exchange fails. The idle connections are then all of that
   * kind, so they are dropped and the request is sent once more on a new one. Every request of this
   * service may be sent twice: writes overwrite by key and deletes hide by range.
   */
  private <T> T exchange(Exchange<T> exchange) throws Exception {
    boolean repeated = false;
    while (true) {
      boolean idleBefore = false;
      try (PooledTTransport transport = pool.borrowObject()) {
        idleBefore = transport.hasBeenIdle();
        T result = exchange.with(wrapClient(transport));
        transport.complete();
        return result;
      } catch (TTransportException e) {
        if (repeated || !idleBefore || e.getType() == TTransportException.TIMED_OUT) {
          throw e;
        }
        LOGGER.info("connection to file store server was stale, sending the request again");
        repeated = true;
        pool.clear();
      }
    }
  }

  private void handleRpcException(String action, RpcException e) throws RemoteFileSystemException {
    String msg =
        String.format("failed to %s remotely: %s(%s)", action, e.getStatus(), e.getMessage());
    switch (e.getStatus()) {
      case FileSystemException:
        throw new RemoteFileSystemException(msg, e);
      case OK:
      case UnknownException:
      default:
        throw new IllegalStateException(msg, e);
    }
  }

  @Override
  public Map<DataUnit, DataBoundary> getUnits(@Nullable String prefix) throws FileSystemException {
    RawPrefix rawPrefix = ClientObjectMappingUtils.constructRawPrefix(prefix);
    try {
      return exchange(
          client -> {
            rawPrefix.setCredential(
                cn.edu.tsinghua.iginx.filesystem.service.rpc.InternalAuth.sign(
                    "getUnits", rawPrefix));
            return client.getUnits(rawPrefix);
          });
    } catch (RuntimeException e) {
      throw e;
    } catch (RpcException e) {
      handleRpcException("get units", e);
      throw new IllegalStateException("unreachable", e);
    } catch (Exception e) {
      throw new RemoteFileSystemException("failed to get storage units", e);
    }
  }

  @Override
  public RowStream query(DataUnit unit, DataTarget target, @Nullable AggregateType aggregate)
      throws FileSystemException {
    Filter removeNot =
        target.getFilter() == null ? null : LogicalFilterUtils.removeNot(target.getFilter());
    DataTarget removeNotTarget =
        new DataTarget(removeNot, target.getPatterns(), target.getTagFilter());
    RawDataTarget rawTarget = ClientObjectMappingUtils.constructRawDataTarget(removeNotTarget);
    Filter postFilter = ClientObjectMappingUtils.constructPostFilter(removeNotTarget.getFilter());
    RawAggregate rawAggregate = ClientObjectMappingUtils.constructRawAggregate(aggregate);
    try {
      RawDataSet dataSet =
          exchange(
              client -> {
                rawTarget.setCredential(
                    cn.edu.tsinghua.iginx.filesystem.service.rpc.InternalAuth.sign(
                        "query", unit, rawTarget, rawAggregate));
                return client.query(unit, rawTarget, rawAggregate);
              });
      RowStream stream = ClientObjectMappingUtils.constructRowStream(dataSet);
      if (postFilter != null) {
        stream = new FilterRowStreamWrapper(stream, postFilter);
      }
      return stream;
    } catch (RuntimeException e) {
      throw e;
    } catch (RpcException e) {
      handleRpcException("query", e);
      throw new IllegalStateException("unreachable", e);
    } catch (Exception e) {
      throw new IllegalStateException("failed to query", e);
    }
  }

  @Override
  public void delete(DataUnit dataUnit, DataTarget target) throws FileSystemException {
    RawDataTarget rawTarget = ClientObjectMappingUtils.constructRawDataTarget(target);
    try {
      exchange(
          client -> {
            rawTarget.setCredential(
                cn.edu.tsinghua.iginx.filesystem.service.rpc.InternalAuth.sign(
                    "delete", dataUnit, rawTarget));
            client.delete(dataUnit, rawTarget);
            return null;
          });
    } catch (RuntimeException e) {
      throw e;
    } catch (RpcException e) {
      handleRpcException("delete", e);
      throw new IllegalStateException("unreachable", e);
    } catch (Exception e) {
      throw new RemoteFileSystemException("failed to delete", e);
    }
  }

  @Override
  public void insert(DataUnit unit, DataView dataView) throws FileSystemException {
    RawInserted rawInserted = ClientObjectMappingUtils.constructRawInserted(dataView);
    try {
      exchange(
          client -> {
            rawInserted.setCredential(
                cn.edu.tsinghua.iginx.filesystem.service.rpc.InternalAuth.sign(
                    "insert", unit, rawInserted));
            client.insert(unit, rawInserted);
            return null;
          });
    } catch (RuntimeException e) {
      throw e;
    } catch (RpcException e) {
      handleRpcException("insert", e);
      throw new IllegalStateException("unreachable", e);
    } catch (Exception e) {
      throw new RemoteFileSystemException("failed to insert", e);
    }
  }

  @Override
  public void close() {
    pool.close();
  }
}
