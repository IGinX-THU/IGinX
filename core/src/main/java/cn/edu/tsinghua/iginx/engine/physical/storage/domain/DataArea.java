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
package cn.edu.tsinghua.iginx.engine.physical.storage.domain;

import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import java.util.ArrayList;
import java.util.List;

public class DataArea {

  private final String storageUnit;

  private final KeyInterval keyInterval;

  private final Filter readFilter;

  public DataArea(String storageUnit, KeyInterval keyInterval) {
    this(storageUnit, keyInterval, null);
  }

  public DataArea(String storageUnit, KeyInterval keyInterval, Filter readFilter) {
    this.readFilter = readFilter;
    this.storageUnit = storageUnit;
    this.keyInterval = keyInterval;
  }

  /** Optional downstream predicate for key-addressed reads. The caller still evaluates it. */
  public Filter getReadFilter() {
    return readFilter;
  }

  public String getStorageUnit() {
    return storageUnit;
  }

  public KeyInterval getKeyInterval() {
    return keyInterval;
  }

  /**
   * The predicate restricted to the keys of this area. A null predicate selects all of them. The
   * terms of a conjunction stay direct children, where storage engines look for special predicates.
   */
  public Filter restrict(Filter predicate) {
    List<Filter> terms = new ArrayList<>();
    terms.add(new KeyFilter(Op.GE, keyInterval.getStartKey()));
    terms.add(new KeyFilter(Op.L, keyInterval.getEndKey()));
    if (predicate instanceof AndFilter) {
      terms.addAll(((AndFilter) predicate.copy()).getChildren());
    } else if (predicate != null) {
      terms.add(predicate.copy());
    }
    return new AndFilter(terms);
  }
}
