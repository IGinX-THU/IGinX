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
package cn.edu.tsinghua.iginx.filesystem.service;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.filesystem.common.FileSystemException;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataBoundary;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataUnit;
import cn.edu.tsinghua.iginx.thrift.AggregateType;
import java.util.Map;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Shared by local readers and the RPC server. Streams pin their original mount until close. */
final class ReadOnlyMount implements Service {
  private static final Logger LOGGER = LoggerFactory.getLogger(ReadOnlyMount.class);
  private Generation current;

  ReadOnlyMount(Service initial) {
    current = new Generation(initial);
  }

  private static final class Generation {
    final Service service;
    int readers;

    Generation(Service service) {
      this.service = service;
    }
  }

  private synchronized Generation acquire() throws FileSystemException {
    if (current == null) throw new FileSystemException("Mount is closed");
    current.readers++;
    return current;
  }

  private synchronized void release(Generation generation) throws FileSystemException {
    if (--generation.readers == 0 && current != generation) generation.service.close();
  }

  synchronized boolean replace(Service candidate, BooleanSupplier publish) {
    if (current == null || !publish.getAsBoolean()) return false;
    Generation retired = current;
    current = new Generation(candidate);
    if (retired.readers == 0) {
      try {
        retired.service.close();
      } catch (Exception ex) {
        // Publication is committed. Do not close the newly installed reader on a cleanup failure.
        LOGGER.warn("Cannot close retired filesystem reader", ex);
      }
    }
    return true;
  }

  @Override
  public Map<DataUnit, DataBoundary> getUnits(String prefix) throws FileSystemException {
    Generation snapshot = acquire();
    try {
      return snapshot.service.getUnits(prefix);
    } finally {
      release(snapshot);
    }
  }

  @Override
  public RowStream query(DataUnit unit, DataTarget target, AggregateType aggregate)
      throws FileSystemException {
    Generation snapshot = acquire();
    try {
      RowStream rows = snapshot.service.query(unit, target, aggregate);
      return new RowStream() {
        private boolean closed;

        @Override
        public Header getHeader() throws PhysicalException {
          return rows.getHeader();
        }

        @Override
        public boolean hasNext() throws PhysicalException {
          return rows.hasNext();
        }

        @Override
        public Row next() throws PhysicalException {
          return rows.next();
        }

        @Override
        public void setContext(RequestContext context) {
          rows.setContext(context);
        }

        @Override
        public RequestContext getContext() {
          return rows.getContext();
        }

        @Override
        public synchronized void close() throws PhysicalException {
          if (closed) return;
          closed = true;
          try {
            rows.close();
          } finally {
            release(snapshot);
          }
        }
      };
    } catch (FileSystemException | RuntimeException | Error ex) {
      release(snapshot);
      throw ex;
    }
  }

  @Override
  public void delete(DataUnit unit, DataTarget target) throws FileSystemException {
    throw new FileSystemException("Read-only filesystem mount");
  }

  @Override
  public void insert(DataUnit unit, DataView view) throws FileSystemException {
    throw new FileSystemException("Read-only filesystem mount");
  }

  @Override
  public synchronized void close() throws FileSystemException {
    Generation snapshot = current;
    current = null;
    if (snapshot != null && snapshot.readers == 0) snapshot.service.close();
  }
}
