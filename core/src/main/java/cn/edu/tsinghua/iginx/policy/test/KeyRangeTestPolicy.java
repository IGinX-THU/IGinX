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
/** 该Policy是为了测试而写的，不要在生产环境中使用 该Policy会生成KeyRange不同的Fragment,用于测试。 */
package cn.edu.tsinghua.iginx.policy.test;

import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.policy.naive.NaivePolicy;
import cn.edu.tsinghua.iginx.sql.statement.DataStatement;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.ArrayList;
import java.util.List;
import org.apache.commons.lang3.RandomStringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class KeyRangeTestPolicy extends NaivePolicy {

  private static final Logger LOGGER = LoggerFactory.getLogger(KeyRangeTestPolicy.class);

  @Override
  public Pair<List<FragmentMeta>, List<StorageUnitMeta>> generateInitialFragmentsAndStorageUnits(
      DataStatement statement) {
    Pair<List<FragmentMeta>, List<StorageUnitMeta>> pair =
        super.generateInitialFragmentsAndStorageUnits(statement);
    List<FragmentMeta> fragmentMetaList = pair.k;
    List<StorageUnitMeta> storageUnitMetaList = pair.v;

    List<StorageUnitMeta> newSuList = new ArrayList<>();
    List<FragmentMeta> newFMList = new ArrayList<>();
    for (int i = 0; i < fragmentMetaList.size(); i++) {
      StorageUnitMeta su = storageUnitMetaList.get(i);
      FragmentMeta fm = fragmentMetaList.get(i);
      KeyInterval fmKeyInterval = fm.getKeyInterval();
      long start = fmKeyInterval.getStartKey();
      long end = fmKeyInterval.getEndKey();
      // Keep the original split of [0, MAX) when extending its first shard to negative keys.
      // For other intervals use the signed floor average without overflowing the sum or span.
      long midKey =
          start == Long.MIN_VALUE + 1 && end == Long.MAX_VALUE
              ? Long.MAX_VALUE / 2
              : (start & end) + ((start ^ end) >> 1);
      if (midKey == start) {
        newSuList.add(su);
        newFMList.add(fm);
        continue;
      }
      String masterId1 = RandomStringUtils.randomAlphanumeric(16);
      String masterId2 = RandomStringUtils.randomAlphanumeric(16);
      StorageUnitMeta newSu1 =
          new StorageUnitMeta(masterId1, su.getStorageEngineId(), masterId1, su.isMaster());
      StorageUnitMeta newSu2 =
          new StorageUnitMeta(masterId2, su.getStorageEngineId(), masterId2, su.isMaster());
      newSuList.add(newSu1);
      newSuList.add(newSu2);

      FragmentMeta newFm1 =
          new FragmentMeta(
              fm.getColumnsInterval(),
              new KeyInterval(fmKeyInterval.getStartKey(), midKey),
              masterId1);
      FragmentMeta newFm2 =
          new FragmentMeta(
              fm.getColumnsInterval(),
              new KeyInterval(midKey, fmKeyInterval.getEndKey()),
              masterId2);
      newFMList.add(newFm1);
      newFMList.add(newFm2);
    }

    return new Pair<>(newFMList, newSuList);
  }
}
