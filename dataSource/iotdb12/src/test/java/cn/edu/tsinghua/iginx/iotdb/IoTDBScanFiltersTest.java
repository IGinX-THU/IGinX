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
package cn.edu.tsinghua.iginx.iotdb;

import static cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils.validate;
import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.physical.storage.domain.DataArea;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.iotdb.IoTDBStorage.ScanFilters;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.Collections;
import org.junit.jupiter.api.Test;

public class IoTDBScanFiltersTest {

  private static final Header HEADER =
      new Header(Field.KEY, Collections.singletonList(new Field("v", DataType.LONG)));

  private static Row row(long key, long value) {
    return new Row(HEADER, key, new Object[] {value});
  }

  @Test
  public void fullRangePushesOnlyTheUserPredicate() throws Exception {
    DataArea full = new DataArea("unit1", KeyInterval.getDefaultKeyInterval());
    Filter value = new ValueFilter("v", Op.G, new Value(5L));
    ScanFilters filters = new ScanFilters(full, value);
    assertEquals(value, filters.pushDown);
    assertTrue(validate(filters.rowFilter, row(-1, 6)));
    assertFalse(validate(filters.rowFilter, row(0, 5)));

    Filter key = new KeyFilter(Op.L, 0);
    assertEquals(key, new ScanFilters(full, key).pushDown);
  }

  @Test
  public void fullScanStillRejectsReservedTimestamps() throws Exception {
    ScanFilters filters =
        new ScanFilters(new DataArea("unit1", KeyInterval.getDefaultKeyInterval()), null);
    assertNull(filters.pushDown);
    assertFalse(validate(filters.rowFilter, row(Long.MIN_VALUE, 1)));
    assertTrue(validate(filters.rowFilter, row(Long.MIN_VALUE + 1, 1)));
    assertTrue(validate(filters.rowFilter, row(Long.MAX_VALUE - 1, 1)));
    assertFalse(validate(filters.rowFilter, row(Long.MAX_VALUE, 1)));
  }

  @Test
  public void boundedScanEnforcesHalfOpenIntervalAndValuePredicate() throws Exception {
    ScanFilters filters =
        new ScanFilters(
            new DataArea("unit1", new KeyInterval(-2, 3)),
            new ValueFilter("v", Op.G, new Value(5L)));
    for (Filter filter : new Filter[] {filters.pushDown, filters.rowFilter}) {
      assertFalse(validate(filter, row(-3, 6)));
      assertTrue(validate(filter, row(-2, 6)));
      assertFalse(validate(filter, row(0, 5)));
      assertTrue(validate(filter, row(2, 6)));
      assertFalse(validate(filter, row(3, 6)));
    }
  }
}
