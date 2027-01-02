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
package cn.edu.tsinghua.iginx.metadata.storage.zk;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitState;
import cn.edu.tsinghua.iginx.metadata.exception.MetaStorageException;
import cn.edu.tsinghua.iginx.security.SecurityConfig;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import cn.edu.tsinghua.iginx.utils.ServerFolder;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.concurrent.TimeUnit;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.data.Stat;
import org.apache.zookeeper.server.ServerCnxnFactory;
import org.apache.zookeeper.server.ZooKeeperServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

/** The state of a replica and the storage connections of a node, as ZooKeeper holds them. */
public class ZooKeeperReplicaStateTest {
  @RegisterExtension public ServerFolder temp = new ServerFolder();

  private ZooKeeperServer server;
  private ServerCnxnFactory factory;
  private CuratorFramework client;
  private ZooKeeperMetaStorage storage;

  @BeforeEach
  public void start() throws Exception {
    Path directory = temp.getRoot();
    server =
        new ZooKeeperServer(
            directory.resolve("snap").toFile(), directory.resolve("log").toFile(), 2000);
    factory = ServerCnxnFactory.createFactory(new InetSocketAddress("127.0.0.1", 0), 100);
    factory.startup(server);
    client =
        CuratorFrameworkFactory.newClient(
            "127.0.0.1:" + factory.getLocalPort(), new ExponentialBackoffRetry(20, 2));
    client.start();
    assertTrue(client.blockUntilConnected(5, TimeUnit.SECONDS));
    storage = new ZooKeeperMetaStorage(client);
  }

  @AfterEach
  public void stop() throws Exception {
    client.close();
    factory.shutdown();
    server.shutdown();
    server.getZKDatabase().close(); // shutdown() leaves the transaction log open
  }

  private String addReplica() throws Exception {
    storage.lockStorageUnit();
    try {
      String master = storage.addStorageUnit();
      storage.updateStorageUnit(new StorageUnitMeta(master, 1, master, true));
      String replica = storage.addStorageUnit();
      storage.updateStorageUnit(new StorageUnitMeta(replica, 2, master, false));
      return replica;
    } finally {
      storage.releaseStorageUnit();
    }
  }

  private boolean change(String unit, EnumSet<StorageUnitState> from, StorageUnitState to)
      throws Exception {
    storage.lockStorageUnit();
    try {
      return storage.changeStorageUnitState(unit, from, to);
    } finally {
      storage.releaseStorageUnit();
    }
  }

  private Stat stat(String unit) throws Exception {
    return client.checkExists().forPath("/unit/" + unit);
  }

  private String stored(String unit) throws Exception {
    return new String(client.getData().forPath("/unit/" + unit), "UTF-8");
  }

  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void missedWritesAreRecordedOnceAndCostSixteenBytes() throws Exception {
    String replica = addReplica();
    Stat before = stat(replica);
    assertFalse(stored(replica).contains("state"));

    EnumSet<StorageUnitState> writable =
        EnumSet.of(StorageUnitState.SYNCED, StorageUnitState.REPAIRING);
    assertTrue(change(replica, writable, StorageUnitState.STALE));
    Stat stale = stat(replica);
    assertEquals(before.getDataLength() + 16, stale.getDataLength());
    assertEquals(before.getVersion() + 1, stale.getVersion());

    // a thousand more writes that miss the replica do not touch the record
    for (int i = 0; i < 1000; i++) {
      assertFalse(change(replica, writable, StorageUnitState.STALE));
    }
    assertEquals(stale.getVersion(), stat(replica).getVersion());
    assertEquals(stale.getDataLength(), stat(replica).getDataLength());
  }

  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void repairedReplicaIsStoredAsIfItHadNeverMissedAWrite() throws Exception {
    String replica = addReplica();
    String clean = stored(replica);
    assertTrue(change(replica, EnumSet.of(StorageUnitState.SYNCED), StorageUnitState.STALE));
    assertTrue(change(replica, EnumSet.of(StorageUnitState.STALE), StorageUnitState.REPAIRING));
    assertEquals(clean.length() + 20, stored(replica).length());
    assertTrue(change(replica, EnumSet.of(StorageUnitState.REPAIRING), StorageUnitState.SYNCED));
    assertEquals(clean, stored(replica));
  }

  /** The check is made on what is stored: a repair must not hide a write missed meanwhile. */
  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void repairThatWasOvertakenByAMissedWriteDoesNotComplete() throws Exception {
    String replica = addReplica();
    assertTrue(change(replica, EnumSet.of(StorageUnitState.SYNCED), StorageUnitState.STALE));
    assertTrue(change(replica, EnumSet.of(StorageUnitState.STALE), StorageUnitState.REPAIRING));
    // another node: a write did not reach the replica while it was being repaired
    assertTrue(
        change(
            replica,
            EnumSet.of(StorageUnitState.SYNCED, StorageUnitState.REPAIRING),
            StorageUnitState.STALE));
    assertFalse(change(replica, EnumSet.of(StorageUnitState.REPAIRING), StorageUnitState.SYNCED));
    assertTrue(stored(replica).contains("\"state\":\"STALE\""));
  }

  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void unknownUnitChangesNothing() throws Exception {
    addReplica();
    try {
      assertFalse(
          change("unit9999999999", EnumSet.allOf(StorageUnitState.class), StorageUnitState.STALE));
    } catch (Exception missing) {
      // refusing is as good as changing nothing
    }
    assertNull(stat("unit9999999999"));
  }

  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void lostStorageConnectionLeavesTheRecordOfTheNode() throws Exception {
    long node = 0;
    long first = storage.addStorageEngine(node, engine(6001));
    long second = storage.addStorageEngine(node, engine(6002));
    assertEquals(
        new HashSet<>(Arrays.asList(first, second)),
        storage.refreshClusterStorageConnections().get(node));

    storage.removeStorageConnection(node, first);
    assertEquals(
        Collections.singleton(second), storage.refreshClusterStorageConnections().get(node));
    storage.removeStorageConnection(node, first); // already out
    storage.removeStorageConnection(node, second);
    assertNull(storage.refreshClusterStorageConnections().get(node));
    storage.removeStorageConnection(node, second); // nothing left at all

    // it comes back when the engine does
    StorageEngineMeta back = engine(6001);
    back.setId(first);
    storage.addStorageConnection(node, Collections.singletonList(back));
    assertEquals(
        Collections.singleton(first), storage.refreshClusterStorageConnections().get(node));
  }

  private static StorageEngineMeta engine(int port) {
    return new StorageEngineMeta(
        0, "127.0.0.1", port, new HashMap<>(), StorageEngineType.filesystem, 0);
  }
  /** One node repairs a unit at a time, and the record leaves nothing behind. */
  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void repairIsRunByOneNodeAndItsRecordLeavesNothingBehind() throws Exception {
    String replica = addReplica();
    assertNull(storage.getStorageUnitRepair(replica));
    assertTrue(storage.listStorageUnitRepairs().isEmpty());
    assertTrue(storage.beginStorageUnitRepair(replica, 1));
    assertEquals(Collections.singleton(replica), storage.listStorageUnitRepairs());
    assertFalse(storage.beginStorageUnitRepair(replica, 2));
    assertEquals(Long.valueOf(1), storage.getStorageUnitRepair(replica).k);
    assertTrue(storage.getStorageUnitRepair(replica).v.isEmpty());

    storage.ackStorageUnitRepair(replica, 1);
    storage.ackStorageUnitRepair(replica, 3);
    storage.ackStorageUnitRepair(replica, 3); // twice is as good as once
    assertEquals(new HashSet<>(Arrays.asList(1L, 3L)), storage.getStorageUnitRepair(replica).v);
    // the acknowledgements of another unit do not count
    storage.ackStorageUnitRepair("unit9999999999", 2);
    assertEquals(2, storage.getStorageUnitRepair(replica).v.size());
    // acknowledgements are not repairs
    assertEquals(Collections.singleton(replica), storage.listStorageUnitRepairs());

    storage.endStorageUnitRepair(replica);
    assertNull(storage.getStorageUnitRepair(replica));
    assertTrue(storage.listStorageUnitRepairs().isEmpty());
    storage.endStorageUnitRepair("unit9999999999");
    assertTrue(client.getChildren().forPath("/unit_repair").isEmpty());
    storage.endStorageUnitRepair(replica); // nothing to end
    assertTrue(storage.beginStorageUnitRepair(replica, 2)); // the next repair may begin
  }

  /**
   * The node that ran a repair died, and what the others had said to it is still there: it must not
   * count for the repair that another node begins next.
   */
  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void anAcknowledgementAnswersOneRepairOnly() throws Exception {
    String replica = addReplica();
    CuratorFramework other =
        CuratorFrameworkFactory.newClient(
            "127.0.0.1:" + factory.getLocalPort(), new ExponentialBackoffRetry(20, 2));
    other.start();
    assertTrue(other.blockUntilConnected(5, TimeUnit.SECONDS));
    assertTrue(new ZooKeeperMetaStorage(other).beginStorageUnitRepair(replica, 7));
    storage.ackStorageUnitRepair(replica, 3);
    assertEquals(Collections.singleton(3L), storage.getStorageUnitRepair(replica).v);
    other.close();
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (storage.getStorageUnitRepair(replica) != null) {
      assertTrue(System.nanoTime() < end, "the record outlived its node");
      Thread.sleep(20);
    }
    storage.ackStorageUnitRepair(replica, 4); // nothing to answer any more
    assertEquals(
        Collections.singletonList(replica + ".3"), client.getChildren().forPath("/unit_repair"));

    assertTrue(storage.beginStorageUnitRepair(replica, 8));
    assertTrue(storage.getStorageUnitRepair(replica).v.isEmpty());
    storage.ackStorageUnitRepair(replica, 3);
    assertEquals(Collections.singleton(3L), storage.getStorageUnitRepair(replica).v);
    storage.endStorageUnitRepair(replica);
    assertTrue(client.getChildren().forPath("/unit_repair").isEmpty());
  }

  /** The record of a repair goes with the node that ran it. */
  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void recordOfARepairEndsWithTheSessionOfItsNode() throws Exception {
    String replica = addReplica();
    CuratorFramework other =
        CuratorFrameworkFactory.newClient(
            "127.0.0.1:" + factory.getLocalPort(), new ExponentialBackoffRetry(20, 2));
    other.start();
    assertTrue(other.blockUntilConnected(5, TimeUnit.SECONDS));
    assertTrue(new ZooKeeperMetaStorage(other).beginStorageUnitRepair(replica, 7));
    assertEquals(Long.valueOf(7), storage.getStorageUnitRepair(replica).k);
    other.close();
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (storage.getStorageUnitRepair(replica) != null) {
      assertTrue(System.nanoTime() < end, "the record outlived its node");
      Thread.sleep(20);
    }
  }

  private SecurityConfig security(String acl) throws Exception {
    Path file = temp.getRoot().resolve("security-" + acl + ".properties");
    Files.write(
        file,
        ("zookeeper.user=meta\nzookeeper.password=test-only-password-123456789\nzookeeper.acl="
                + acl)
            .getBytes(StandardCharsets.UTF_8));
    if (Files.getFileStore(file).supportsFileAttributeView("posix"))
      Files.setPosixFilePermissions(
          file, EnumSet.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE));
    return SecurityConfig.load(file);
  }

  /** The client of a node that has the metadata account configured. */
  private CuratorFramework account(SecurityConfig security) throws Exception {
    CuratorFramework account =
        ZooKeeperSecurity.configure(
                CuratorFrameworkFactory.builder()
                    .connectString("127.0.0.1:" + factory.getLocalPort())
                    .retryPolicy(new ExponentialBackoffRetry(20, 2)),
                security)
            .build();
    account.start();
    assertTrue(account.blockUntilConnected(5, TimeUnit.SECONDS));
    return account;
  }

  private static void repair(ZooKeeperMetaStorage storage, String unit) throws Exception {
    assertTrue(storage.beginStorageUnitRepair(unit, 1));
    storage.ackStorageUnitRepair(unit, 1);
    assertEquals(Collections.singleton(1L), storage.getStorageUnitRepair(unit).v);
    storage.endStorageUnitRepair(unit);
    assertTrue(storage.listStorageUnitRepairs().isEmpty());
  }

  /** A repair ran before the ACLs were applied: nobody else may write its records afterwards. */
  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void applyClosesTheRepairRecordsToOthers() throws Exception {
    repair(storage, "unit0000000001");
    SecurityConfig security = security("creator");
    try (CuratorFramework account = account(security)) {
      assertEquals(1, ZooKeeperAclMigration.run(account, security, "check"));
      assertEquals(0, ZooKeeperAclMigration.run(account, security, "apply"));
      assertEquals(0, ZooKeeperAclMigration.run(account, security, "check"));
      MetaStorageException denied =
          assertThrows(
              MetaStorageException.class, () -> storage.beginStorageUnitRepair("unit1", 9));
      assertTrue(denied.getCause() instanceof KeeperException.NoAuthException, denied.toString());
      repair(new ZooKeeperMetaStorage(account), "unit0000000001");
    }
  }

  /** The records were created with the ACL of the account, which is then given up. */
  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void revertOpensTheRepairRecordsAgain() throws Exception {
    SecurityConfig security = security("creator");
    try (CuratorFramework account = account(security)) {
      repair(new ZooKeeperMetaStorage(account), "unit0000000001");
      assertEquals(0, ZooKeeperAclMigration.run(account, security, "revert"));
    }
    repair(storage, "unit0000000001");
  }
}
