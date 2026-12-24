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
package cn.edu.tsinghua.iginx.engine.logical.generator;

import cn.edu.tsinghua.iginx.engine.physical.storage.utils.InfluxDBDelete;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.LongFunction;

/** Check the actual destinations of a logical plan before any physical task can be submitted. */
final class WritePreflight {
  // InfluxDB reserves one more timestamp than the IGinX signed key domain.
  private static final long MIN_INFLUX_KEY = Long.MIN_VALUE + 2;
  private final LongFunction<StorageEngineMeta> engines;

  WritePreflight(LongFunction<StorageEngineMeta> engines) {
    this.engines = engines;
  }

  void insert(FragmentMeta fragment, long firstKey) {
    checkTargets(
        fragment,
        engine -> {
          if (engine.getStorageEngine() == StorageEngineType.influxdb
              && firstKey < MIN_INFLUX_KEY) {
            throw new SQLParserException(
                "InfluxDB " + engine.getId() + " cannot store nanosecond key " + firstKey);
          }
        });
  }

  void delete(
      FragmentMeta fragment, List<KeyRange> ranges, List<String> paths, TagFilter tagFilter) {
    checkTargets(
        fragment,
        engine -> {
          if (engine.getStorageEngine() != StorageEngineType.influxdb) return;
          try {
            InfluxDBDelete.measurements(paths, tagFilter);
          } catch (IllegalArgumentException e) {
            throw new SQLParserException(e.getMessage());
          }
          // As in InfluxDBStorage, a broad interval may start at L. A request for L alone
          // (including a fragment intersection reduced to that point) cannot be executed.
          for (KeyRange range : ranges) {
            if (range.getEndKey() <= MIN_INFLUX_KEY) {
              throw new SQLParserException(
                  "InfluxDB " + engine.getId() + " cannot delete nanosecond range " + range);
            }
          }
        });
  }

  private void checkTargets(FragmentMeta fragment, Consumer<StorageEngineMeta> check) {
    StorageUnitMeta master = fragment.getMasterStorageUnit();
    if (!fragment.isValid() || fragment.isDummyFragment() || master == null) {
      throw new SQLParserException("Cannot modify a historical or unresolved fragment.");
    }
    check.accept(writable(master));
    for (StorageUnitMeta replica : master.getReplicas()) {
      check.accept(writable(replica));
    }
  }

  private StorageEngineMeta writable(StorageUnitMeta unit) {
    if (unit == null || !unit.isIfValid() || unit.isDummy()) {
      throw new SQLParserException("Cannot modify an invalid or historical storage unit.");
    }
    StorageEngineMeta engine = engines.apply(unit.getStorageEngineId());
    if (engine == null
        || engine.isReadOnly()
        || engine.getStorageEngine() == null
        || engine.getStorageEngine() == StorageEngineType.unknown) {
      throw new SQLParserException(
          "Cannot modify read-only or unresolved storage: " + unit.getStorageEngineId());
    }
    return engine;
  }
}
