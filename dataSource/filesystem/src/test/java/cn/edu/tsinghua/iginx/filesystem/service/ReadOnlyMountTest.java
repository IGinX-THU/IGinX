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

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream.EmptyRowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataBoundary;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataUnit;
import cn.edu.tsinghua.iginx.thrift.AggregateType;
import java.util.Collections;
import java.util.Map;
import org.junit.jupiter.api.Test;

public class ReadOnlyMountTest {
  private static final class Reader implements Service {
    int closes;
    int queries;

    @Override
    public Map<DataUnit, DataBoundary> getUnits(String prefix) {
      return Collections.emptyMap();
    }

    @Override
    public RowStream query(DataUnit unit, DataTarget target, AggregateType aggregate) {
      assertEquals(0, closes);
      queries++;
      return new EmptyRowStream();
    }

    @Override
    public void delete(DataUnit unit, DataTarget target) {
      fail();
    }

    @Override
    public void insert(DataUnit unit, DataView view) {
      fail();
    }

    @Override
    public void close() {
      closes++;
    }
  }

  @Test
  public void streamsKeepTheirOriginalReaderAcrossReloadAndShutdown() throws Exception {
    Reader first = new Reader(), second = new Reader();
    ReadOnlyMount mount = new ReadOnlyMount(first);
    RowStream old = mount.query(null, null, null);
    assertTrue(mount.replace(second, () -> true));
    RowStream next = mount.query(null, null, null);
    assertEquals(1, first.queries);
    assertEquals(1, second.queries);
    mount.close();
    assertEquals(0, first.closes);
    assertEquals(0, second.closes);
    next.close();
    old.close();
    old.close();
    assertEquals(1, first.closes);
    assertEquals(1, second.closes);
  }

  @Test
  public void rejectedPublicationKeepsOldReaderAndCandidateBelongsToCaller() throws Exception {
    Reader first = new Reader(), second = new Reader();
    try (ReadOnlyMount mount = new ReadOnlyMount(first)) {
      assertFalse(mount.replace(second, () -> false));
      mount.query(null, null, null).close();
      assertEquals(1, first.queries);
      assertEquals(0, second.queries);
      assertEquals(0, second.closes);
      second.close();
    }
    assertEquals(1, first.closes);
  }
}
