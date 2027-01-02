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
package cn.edu.tsinghua.iginx.filesystem.service.rpc.client.pool;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.apache.thrift.transport.TMemoryBuffer;
import org.apache.thrift.transport.TTransportException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class PooledTTransportTest {

  private static class Connection extends TMemoryBuffer {
    boolean open;

    Connection() throws TTransportException {
      super(16);
    }

    @Override
    public boolean isOpen() {
      return open;
    }

    @Override
    public void open() {
      open = true;
    }

    @Override
    public void close() {
      open = false;
    }
  }

  private final List<Connection> created = new ArrayList<>();
  private TTransportPool pool;

  @BeforeEach
  public void setUp() {
    GenericObjectPoolConfig<PooledTTransport> config = new GenericObjectPoolConfig<>();
    config.setMaxTotal(1);
    config.setMaxWait(Duration.ofSeconds(2)); // a leaked slot fails the test instead of hanging it
    pool =
        new TTransportPool(
            () -> {
              Connection connection = new Connection();
              created.add(connection);
              return connection;
            },
            config);
  }

  @AfterEach
  public void tearDown() {
    pool.close();
  }

  @Test
  public void completedExchangeIsReused() throws Exception {
    PooledTTransport first;
    try (PooledTTransport transport = pool.borrowObject()) {
      first = transport;
      transport.complete();
    }
    try (PooledTTransport transport = pool.borrowObject()) {
      assertSame(first, transport);
      transport.complete();
    }
    assertEquals(1, created.size());
    assertTrue(created.get(0).open);
    assertEquals(0, pool.getNumActive());
  }

  @Test
  public void exchangeThatFailedIsDropped() throws Exception {
    PooledTTransport first = pool.borrowObject();
    assertThrows(
        TTransportException.class,
        () -> {
          try (PooledTTransport transport = first) {
            throw new TTransportException("broken pipe");
          }
        });
    assertFalse(created.get(0).open);
    try (PooledTTransport transport = pool.borrowObject()) {
      assertNotSame(first, transport);
      transport.complete();
    }
    assertEquals(2, created.size());
  }

  /** An Error passes every {@code catch (Exception)}; the half-read connection must still go. */
  @Test
  public void errorInTheMiddleOfAResponseDropsTheConnection() throws Exception {
    PooledTTransport first = pool.borrowObject();
    assertThrows(
        OutOfMemoryError.class,
        () -> {
          try (PooledTTransport transport = first) {
            transport.write(new byte[] {1, 2, 3}); // the unread rest of a response
            throw new OutOfMemoryError("Java heap space");
          }
        });
    assertFalse(created.get(0).open);
    try (PooledTTransport transport = pool.borrowObject()) {
      assertNotSame(first, transport);
      assertEquals(0, created.get(1).length()); // nothing left over from the broken exchange
      transport.complete();
    }
  }

  /** Dropping a connection gives its slot back: failures in a row do not use the pool up. */
  @Test
  public void droppedConnectionsDoNotLeakSlots() throws Exception {
    for (int i = 0; i < 10; i++) {
      try (PooledTTransport transport = pool.borrowObject()) {
        assertTrue(transport.isOpen());
        // left without complete()
      }
      assertEquals(0, pool.getNumActive());
    }
    assertEquals(10, created.size());
    assertEquals(10, pool.getDestroyedCount());
  }

  /** The mark belongs to one borrow; the next borrower of the same connection starts without. */
  @Test
  public void completionDoesNotCarryOverToTheNextBorrow() throws Exception {
    try (PooledTTransport transport = pool.borrowObject()) {
      transport.complete();
    }
    try (PooledTTransport transport = pool.borrowObject()) {
      assertTrue(transport.isOpen());
      // left without complete()
    }
    assertFalse(created.get(0).open);
    assertEquals(1, pool.getDestroyedCount());
  }

  @Test
  public void connectionClosedByThePeerIsDroppedEvenIfComplete() throws Exception {
    try (PooledTTransport transport = pool.borrowObject()) {
      transport.complete();
      created.get(0).open = false;
    }
    assertEquals(1, pool.getDestroyedCount());
    assertEquals(0, pool.getNumActive());
  }
}
