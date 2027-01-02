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
package cn.edu.tsinghua.iginx.metadata.storage.etcd;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.metadata.entity.IginxMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitState;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The state of a replica, the repair record, the storage connections and the reachable peers of a
 * node, as a real etcd holds them. Two {@link ETCDMetaStorage} instances stand for two IGinX nodes.
 * Runs against an etcd 3.5 that is already there: {@code mvn test -Dtest=ETCDReplicaStateIT
 * -Diginx.test.etcd.endpoint=http://127.0.0.1:2379} (or IGINX_TEST_ETCD_ENDPOINT).
 */
public class ETCDReplicaStateIT {

  private Client firstClient;
  private Client secondClient;
  private ETCDMetaStorage first;
  private ETCDMetaStorage second;

  /** Nodes of this run: the etcd may hold what earlier runs left. */
  private final long node = ThreadLocalRandom.current().nextLong(1000, 1000000);

  @BeforeEach
  public void open() {
    String endpoint =
        System.getProperty("iginx.test.etcd.endpoint", System.getenv("IGINX_TEST_ETCD_ENDPOINT"));
    assumeTrue(endpoint != null, "Set iginx.test.etcd.endpoint to a running etcd 3.5");
    firstClient = Client.builder().endpoints(endpoint).build();
    secondClient = Client.builder().endpoints(endpoint).build();
    first = new ETCDMetaStorage(firstClient);
    second = new ETCDMetaStorage(secondClient);
  }

  @AfterEach
  public void close() {
    if (firstClient != null) firstClient.close();
    if (secondClient != null) secondClient.close();
  }

  private String[] addMasterAndReplica(ETCDMetaStorage storage) throws Exception {
    storage.lockStorageUnit();
    try {
      String master = storage.addStorageUnit();
      storage.updateStorageUnit(new StorageUnitMeta(master, 1, master, true));
      String replica = storage.addStorageUnit();
      storage.updateStorageUnit(new StorageUnitMeta(replica, 2, master, false));
      return new String[] {master, replica};
    } finally {
      storage.releaseStorageUnit();
    }
  }

  private boolean change(
      ETCDMetaStorage storage, String unit, EnumSet<StorageUnitState> from, StorageUnitState to)
      throws Exception {
    storage.lockStorageUnit();
    try {
      return storage.changeStorageUnitState(unit, from, to);
    } finally {
      storage.releaseStorageUnit();
    }
  }

  private String stored(String unit) throws Exception {
    return firstClient
        .getKVClient()
        .get(ByteSequence.from("/unit" + unit, StandardCharsets.UTF_8))
        .get(10, TimeUnit.SECONDS)
        .getKvs()
        .get(0)
        .getValue()
        .toString(StandardCharsets.UTF_8);
  }

  private static void await(String message, java.util.concurrent.Callable<Boolean> condition)
      throws Exception {
    await(message, condition, 20);
  }

  private static void await(
      String message, java.util.concurrent.Callable<Boolean> condition, long seconds)
      throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
    while (!condition.call()) {
      assertTrue(System.nanoTime() < end, message);
      Thread.sleep(50);
    }
  }

  @Test
  @Timeout(value = 60, threadMode = SEPARATE_THREAD)
  public void missedWritesAreRecordedOnceAndTheOtherNodeIsTold() throws Exception {
    List<String> seen = new CopyOnWriteArrayList<>();
    second.registerStorageUnitChangeHook((id, unit) -> seen.add(id + " " + unit.state()));
    String replica = addMasterAndReplica(first)[1];
    String clean = stored(replica);
    assertFalse(clean.contains("state"));

    EnumSet<StorageUnitState> writable =
        EnumSet.of(StorageUnitState.SYNCED, StorageUnitState.REPAIRING);
    assertTrue(change(first, replica, writable, StorageUnitState.STALE));
    assertEquals(clean.length() + 16, stored(replica).length());
    await("the other node was not told", () -> seen.contains(replica + " STALE"));
    // the other node sees the same stored state and does not write it again
    assertFalse(change(second, replica, writable, StorageUnitState.STALE));

    assertTrue(
        change(second, replica, EnumSet.of(StorageUnitState.STALE), StorageUnitState.REPAIRING));
    assertEquals(clean.length() + 20, stored(replica).length());
    // a write missed the replica meanwhile: the repair must not complete
    assertTrue(change(first, replica, writable, StorageUnitState.STALE));
    assertFalse(
        change(second, replica, EnumSet.of(StorageUnitState.REPAIRING), StorageUnitState.SYNCED));

    assertTrue(
        change(second, replica, EnumSet.of(StorageUnitState.STALE), StorageUnitState.REPAIRING));
    assertTrue(
        change(second, replica, EnumSet.of(StorageUnitState.REPAIRING), StorageUnitState.SYNCED));
    assertEquals(clean, stored(replica)); // as if it had never missed a write
    await("the other node was not told of the repair", () -> seen.contains(replica + " SYNCED"));
  }

  /** The record of a repair must not be taken for a storage unit by a node that loads them. */
  @Test
  @Timeout(value = 60, threadMode = SEPARATE_THREAD)
  public void repairIsRunByOneNodeAndDoesNotDisturbTheStorageUnits() throws Exception {
    String[] units = addMasterAndReplica(first);
    String replica = units[1];
    assertNull(first.getStorageUnitRepair(replica));
    assertTrue(first.beginStorageUnitRepair(replica, node));
    assertFalse(second.beginStorageUnitRepair(replica, node + 1));
    assertEquals(Long.valueOf(node), second.getStorageUnitRepair(replica).k);
    assertTrue(second.listStorageUnitRepairs().contains(replica));

    first.ackStorageUnitRepair(replica, node);
    second.ackStorageUnitRepair(replica, node + 1);
    second.ackStorageUnitRepair(replica, node + 1);
    assertEquals(
        new HashSet<>(Arrays.asList(node, node + 1)), first.getStorageUnitRepair(replica).v);

    // a node that starts now loads the storage units: the repair keys are not among them
    Map<String, StorageUnitMeta> loaded = second.loadStorageUnit();
    assertTrue(loaded.containsKey(units[0]));
    assertTrue(loaded.containsKey(replica));
    for (String id : loaded.keySet()) assertTrue(id.startsWith("unit"), id);

    first.endStorageUnitRepair(replica);
    assertNull(second.getStorageUnitRepair(replica));
    assertFalse(second.listStorageUnitRepairs().contains(replica));
    first.endStorageUnitRepair(replica); // nothing to end
    assertTrue(second.beginStorageUnitRepair(replica, node + 1)); // the next repair may begin
    second.endStorageUnitRepair(replica);
  }

  private long repairKeys(String unit) throws Exception {
    ByteSequence prefix = ByteSequence.from("/repair/unit/" + unit, StandardCharsets.UTF_8);
    return secondClient
        .getKVClient()
        .get(prefix, io.etcd.jetcd.options.GetOption.newBuilder().withPrefix(prefix).build())
        .get(10, TimeUnit.SECONDS)
        .getCount();
  }

  /**
   * With etcd a node never leaves the member list, so the record itself must go when the node that
   * runs the repair dies, and what the others said to that repair with it.
   */
  @Test
  @Timeout(value = 90, threadMode = SEPARATE_THREAD)
  public void recordOfARepairAndItsAcknowledgementsGoWithTheNode() throws Exception {
    String replica = addMasterAndReplica(first)[1];
    assertTrue(first.beginStorageUnitRepair(replica, node));
    second.ackStorageUnitRepair(replica, node + 1);
    assertEquals(Collections.singleton(node + 1), second.getStorageUnitRepair(replica).v);
    Thread.sleep(25000); // longer than the lease: the node keeps it alive
    assertEquals(Long.valueOf(node), second.getStorageUnitRepair(replica).k);

    firstClient.close(); // the node dies
    firstClient = null;
    await("the record outlived its node", () -> second.getStorageUnitRepair(replica) == null, 40);
    assertEquals(0, repairKeys(replica));
    second.ackStorageUnitRepair(replica, node + 1); // nothing to answer any more
    assertEquals(0, repairKeys(replica));
    assertTrue(second.beginStorageUnitRepair(replica, node + 1));
    assertTrue(second.getStorageUnitRepair(replica).v.isEmpty());
    second.endStorageUnitRepair(replica);
  }

  /** What was said to an earlier repair of the unit does not count for the one that runs now. */
  @Test
  @Timeout(value = 60, threadMode = SEPARATE_THREAD)
  public void anAcknowledgementAnswersOneRepairOnly() throws Exception {
    String replica = addMasterAndReplica(first)[1];
    assertTrue(first.beginStorageUnitRepair(replica, node));
    // as an acknowledgement that arrives after the repair it was meant for has ended
    secondClient
        .getKVClient()
        .put(
            ByteSequence.from("/repair/unit/" + replica + "." + (node + 5), StandardCharsets.UTF_8),
            ByteSequence.from("1", StandardCharsets.UTF_8))
        .get(10, TimeUnit.SECONDS);
    second.ackStorageUnitRepair(replica, node + 1);
    assertEquals(Collections.singleton(node + 1), first.getStorageUnitRepair(replica).v);
    first.endStorageUnitRepair(replica);
    assertEquals(0, repairKeys(replica));
  }

  @Test
  @Timeout(value = 60, threadMode = SEPARATE_THREAD)
  public void lostStorageConnectionLeavesTheRecordOfTheNode() throws Exception {
    long engine = first.addStorageEngine(node, engine(6001));
    long other = first.addStorageEngine(node, engine(6002));
    assertEquals(
        new HashSet<>(Arrays.asList(engine, other)),
        second.refreshClusterStorageConnections().get(node));

    first.removeStorageConnection(node, engine);
    assertEquals(Collections.singleton(other), second.refreshClusterStorageConnections().get(node));
    first.removeStorageConnection(node, engine); // already out
    first.removeStorageConnection(node, other);
    assertNull(second.refreshClusterStorageConnections().get(node));
    first.removeStorageConnection(node, other); // nothing left at all

    StorageEngineMeta back = engine(6001);
    back.setId(engine);
    first.addStorageConnection(node, Collections.singletonList(back));
    assertEquals(
        Collections.singleton(engine), second.refreshClusterStorageConnections().get(node));
    first.removeStorageConnection(node, engine);
  }

  @Test
  @Timeout(value = 60, threadMode = SEPARATE_THREAD)
  public void reachablePeersAreReplacedNotAccumulated() throws Exception {
    IginxMeta self = new IginxMeta(node, "127.0.0.1", 6888, new HashMap<>());
    first.updateAchievableIginx(self, new HashSet<>(Arrays.asList(3L, 2L)));
    assertEquals(
        new HashSet<>(Arrays.asList(2L, 3L)), second.refreshClusterIginxConnectivity().get(node));
    first.updateAchievableIginx(self, Collections.singleton(2L));
    assertEquals(Collections.singleton(2L), second.refreshClusterIginxConnectivity().get(node));
    first.updateAchievableIginx(self, Collections.emptySet());
    Set<Long> none = second.refreshClusterIginxConnectivity().get(node);
    assertTrue(none == null || none.isEmpty());
  }

  private static StorageEngineMeta engine(int port) {
    return new StorageEngineMeta(
        0, "127.0.0.1", port, new HashMap<>(), StorageEngineType.filesystem, 0);
  }
}
