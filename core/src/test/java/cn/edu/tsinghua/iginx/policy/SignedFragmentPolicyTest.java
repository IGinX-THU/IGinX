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
package cn.edu.tsinghua.iginx.policy;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.ANNOTATION_MIN_KEY;
import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MIN_VAL;
import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.conf.Config;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawDataType;
import cn.edu.tsinghua.iginx.metadata.IMetaManager;
import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.policy.historical.HistoricalPolicy;
import cn.edu.tsinghua.iginx.policy.naive.NaivePolicy;
import cn.edu.tsinghua.iginx.policy.simple.SimplePolicy;
import cn.edu.tsinghua.iginx.policy.test.KeyRangeTestPolicy;
import cn.edu.tsinghua.iginx.sql.statement.InsertStatement;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import java.lang.reflect.Proxy;
import java.util.*;
import org.junit.jupiter.api.Test;

public class SignedFragmentPolicyTest {
  @Test
  public void scaleOutAfterBackfillKeepsPreviouslyWrittenKeysInOldFragments() {
    Config config = ConfigDescriptor.getInstance().getConfig();
    int replicas = config.getReplicaNum();
    int perEngine = config.getFragmentPerEngine();
    boolean limit = config.isEnableStorageGroupValueLimit();
    long margin = config.getDisorderMargin();
    try {
      config.setReplicaNum(0);
      config.setFragmentPerEngine(1);
      config.setEnableStorageGroupValueLimit(false);
      config.setDisorderMargin(10);
      for (AbstractPolicy policy :
          Arrays.asList(new NaivePolicy(), new SimplePolicy(), new HistoricalPolicy())) {
        List<StorageEngineMeta> engines = new ArrayList<>();
        engines.add(
            new StorageEngineMeta(
                1, "localhost", 1, new HashMap<>(), StorageEngineType.filesystem, 1));
        Map<String, Double> columns = new HashMap<>();
        columns.put("a.x", 1.0);
        columns.put("b.y", 1.0);
        long[] lastKey = {Long.MIN_VALUE};
        Map<ColumnsInterval, FragmentMeta> latest = new HashMap<>();
        IMetaManager meta =
            (IMetaManager)
                Proxy.newProxyInstance(
                    IMetaManager.class.getClassLoader(),
                    new Class<?>[] {IMetaManager.class},
                    (proxy, method, args) -> {
                      switch (method.getName()) {
                        case "getStorageEngineNum":
                          return engines.size();
                        case "getWritableStorageEngineList":
                          return engines;
                        case "getIginxId":
                          return 1L;
                        case "getColumnsData":
                          return columns;
                        case "updateMaxActiveEndKey":
                          lastKey[0] = Math.max(lastKey[0], (Long) args[0]);
                          return null;
                        case "getMaxActiveKey":
                          return lastKey[0];
                        case "getLatestFragmentMap":
                          return latest;
                        case "saveColumnsData":
                        case "registerStorageEngineChangeHook":
                          return null;
                        default:
                          throw new AssertionError(method);
                      }
                    });
        if (policy instanceof SimplePolicy) {
          policy.iMetaManager = meta; // Avoid the periodic allocator in a unit test.
        } else {
          policy.init(meta);
        }
        InsertStatement batch = new InsertStatement(RawDataType.Row);
        batch.setPaths(Collections.singletonList("a.x"));
        batch.setKeys(Arrays.asList(0L, 100000L));
        policy.notify(batch);
        StorageEngineMeta added =
            new StorageEngineMeta(
                2, "localhost", 2, new HashMap<>(), StorageEngineType.filesystem, 1);
        added.setNeedReAllocate(true);
        engines.add(added);
        policy.getStorageEngineChangeHook().onChange(null, added);
        assertTrue(policy.isNeedReAllocate());
        batch.setPaths(Collections.singletonList("b.y"));
        for (long key : new long[] {-1, 1, 200000}) {
          batch.setKeys(Collections.singletonList(key));
          policy.notify(batch);
          List<FragmentMeta> fragments = policy.generateFragmentsAndStorageUnits(batch).k;
          assertFalse(fragments.isEmpty());
          for (FragmentMeta fragment : fragments) {
            assertEquals(Math.max(100000L, key) + 20001, fragment.getKeyInterval().getStartKey());
          }
        }
        // An earlier scale-out may have started a fragment above every key written since a restart.
        FragmentMeta open = new FragmentMeta(null, null, 500000, Long.MAX_VALUE, "unit");
        latest.put(open.getColumnsInterval(), open);
        for (FragmentMeta fragment : policy.generateFragmentsAndStorageUnits(batch).k) {
          assertEquals(520001, fragment.getKeyInterval().getStartKey());
        }
        // Annotations near the limit do not count as data, not even in a mixed batch.
        batch.setKeys(Arrays.asList(500001L, ANNOTATION_MIN_KEY, ANNOTATION_MIN_KEY + 1));
        policy.notify(batch);
        assertEquals(500001L, lastKey[0]);
        for (FragmentMeta fragment : policy.generateFragmentsAndStorageUnits(batch).k) {
          assertEquals(520002, fragment.getKeyInterval().getStartKey());
        }
        batch.setKeys(Collections.singletonList(ANNOTATION_MIN_KEY - 1));
        policy.notify(batch);
        for (FragmentMeta fragment : policy.generateFragmentsAndStorageUnits(batch).k) {
          assertEquals(Long.MAX_VALUE - 1, fragment.getKeyInterval().getStartKey());
        }
        latest.put(
            open.getColumnsInterval(),
            new FragmentMeta(null, null, Long.MAX_VALUE - 1, Long.MAX_VALUE, "unit"));
        batch.setKeys(Collections.singletonList(-1L));
        policy.notify(batch);
        assertTrue(policy.generateFragmentsAndStorageUnits(batch).k.isEmpty());
      }
    } finally {
      config.setDisorderMargin(margin);
      config.setEnableStorageGroupValueLimit(limit);
      config.setFragmentPerEngine(perEngine);
      config.setReplicaNum(replicas);
    }
  }

  @Test
  public void nextSplitKeyKeepsRoomBelowTheLimit() {
    assertEquals(20001, Utils.nextSplitKey(0, 10));
    assertEquals(0, Utils.nextSplitKey(-1, 0));
    assertEquals(Long.MAX_VALUE - 1, Utils.nextSplitKey(Long.MAX_VALUE - 100, 10));
    assertEquals(Long.MAX_VALUE - 1, Utils.nextSplitKey(0, Long.MAX_VALUE));
    assertEquals(Long.MAX_VALUE, Utils.nextSplitKey(Long.MAX_VALUE - 1, 0));
  }

  @Test
  public void initialCoverageIsContiguousForEveryFirstKey() {
    Config config = ConfigDescriptor.getInstance().getConfig();
    int replicas = config.getReplicaNum();
    String clients = config.getClients();
    try {
      config.setClients("");
      config.setReplicaNum(0);
      StorageEngineMeta engine =
          new StorageEngineMeta(
              1, "localhost", 1, new HashMap<>(), StorageEngineType.filesystem, 1);
      IMetaManager meta =
          (IMetaManager)
              Proxy.newProxyInstance(
                  IMetaManager.class.getClassLoader(),
                  new Class<?>[] {IMetaManager.class},
                  (proxy, method, args) -> {
                    if (method.getName().equals("getStorageEngineNum")) return 1;
                    if (method.getName().equals("getMaxActiveKey")) return Long.MIN_VALUE;
                    if (method.getName().equals("getLatestFragmentMap"))
                      return Collections.emptyMap();
                    if (method.getName().equals("getWritableStorageEngineList"))
                      return Collections.singletonList(engine);
                    throw new AssertionError(method);
                  });
      InsertStatement insert = new InsertStatement(RawDataType.Row);
      insert.setPaths(Arrays.asList("a.x", "b.y"));
      for (AbstractPolicy policy :
          Arrays.asList(new SimplePolicy(), new NaivePolicy(), new KeyRangeTestPolicy())) {
        policy.iMetaManager = meta; // No timer or cluster listeners needed to generate fragments.
        for (long key : new long[] {KEY_MIN_VAL, KEY_MIN_VAL + 1, -1, 0, 1, Long.MAX_VALUE - 1}) {
          insert.setKeys(Collections.singletonList(key));
          List<FragmentMeta> fragments = policy.generateInitialFragmentsAndStorageUnits(insert).k;
          if (key == 0 && policy instanceof KeyRangeTestPolicy) {
            assertEquals(6, fragments.size());
            for (int i = 0; i < fragments.size(); i += 2) {
              assertEquals((long) KEY_MIN_VAL, fragments.get(i).getKeyInterval().getStartKey());
              assertEquals(Long.MAX_VALUE / 2, fragments.get(i + 1).getKeyInterval().getStartKey());
            }
          }
          fragments.sort(Comparator.comparingLong(f -> f.getKeyInterval().getStartKey()));
          for (String column : Arrays.asList("a", "a.x", "b.y", "z")) {
            long cursor = KEY_MIN_VAL;
            for (FragmentMeta fragment : fragments) {
              if (!fragment.getColumnsInterval().isContain(column)) continue;
              KeyInterval range = fragment.getKeyInterval();
              assertEquals(cursor, range.getStartKey());
              assertTrue(range.getEndKey() > cursor);
              cursor = range.getEndKey();
            }
            assertEquals(Long.MAX_VALUE, cursor);
          }
        }
        assertTrue(policy.generateFragmentsAndStorageUnits(insert).k.isEmpty());
      }
    } finally {
      config.setClients(clients);
      config.setReplicaNum(replicas);
    }
  }
}
