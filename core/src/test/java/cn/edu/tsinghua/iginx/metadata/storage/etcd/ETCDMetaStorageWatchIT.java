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

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.metadata.entity.UserMeta;
import cn.edu.tsinghua.iginx.metadata.exception.MetaStorageException;
import cn.edu.tsinghua.iginx.security.SecurityConfig;
import cn.edu.tsinghua.iginx.thrift.AuthType;
import cn.edu.tsinghua.iginx.thrift.UserType;
import cn.edu.tsinghua.iginx.utils.ServerFolder;
import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.options.OptionsUtil;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Two {@link ETCDMetaStorage} instances (two IGinX nodes) on one private etcd with authentication:
 * the metadata one node writes must keep reaching the other one. Starts an etcd 3.5 process; select
 * explicitly with {@code IGINX_TEST_ETCD=/path/to/etcd mvn test -Dtest=ETCDMetaStorageWatchIT}.
 */
public class ETCDMetaStorageWatchIT {

  @RegisterExtension public static ServerFolder temp = new ServerFolder();

  private static final String PASSWORD = "test-only-password-123456789";

  private static final long WAIT_SECONDS = 20;

  private static String executable;

  private static Path directory;

  private static int clientPort;

  private static int peerPort;

  private static Process etcd;

  private static SecurityConfig security;

  private static long nextKey = 1000;

  private ETCDMetaStorage reader;

  private ETCDMetaStorage writer;

  private final List<String> received = new CopyOnWriteArrayList<>();

  private static ByteSequence b(String value) {
    return ByteSequence.from(value, StandardCharsets.UTF_8);
  }

  private static <T> T waitFor(CompletableFuture<T> future) throws Exception {
    return future.get(10, TimeUnit.SECONDS);
  }

  private static int port() throws Exception {
    try (ServerSocket s = new ServerSocket(0)) {
      return s.getLocalPort();
    }
  }

  private static String endpoint() {
    return "http://127.0.0.1:" + clientPort;
  }

  private static void startEtcd() throws Exception {
    String peer = "http://127.0.0.1:" + peerPort;
    etcd =
        new ProcessBuilder(
                executable,
                "--data-dir",
                directory.resolve("data").toString(),
                "--listen-client-urls",
                endpoint(),
                "--advertise-client-urls",
                endpoint(),
                "--listen-peer-urls",
                peer,
                "--initial-advertise-peer-urls",
                peer,
                "--initial-cluster",
                "default=" + peer)
            .redirectErrorStream(true)
            .redirectOutput(
                ProcessBuilder.Redirect.appendTo(directory.resolve("etcd.log").toFile()))
            .start();
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
    while (System.nanoTime() < end && etcd.isAlive()) {
      try (Socket ignored = new Socket("127.0.0.1", clientPort)) {
        return;
      } catch (java.io.IOException retry) {
        Thread.sleep(50);
      }
    }
    // The log is deleted with the directory, so report its content.
    throw new AssertionError(
        "etcd not ready:\n"
            + new String(
                Files.readAllBytes(directory.resolve("etcd.log")), StandardCharsets.UTF_8));
  }

  private static void stopEtcd() throws Exception {
    etcd.destroy();
    if (!etcd.waitFor(10, TimeUnit.SECONDS)) {
      etcd.destroyForcibly();
      assertTrue(etcd.waitFor(10, TimeUnit.SECONDS));
    }
  }

  private static Client root() {
    return Client.builder().endpoints(endpoint()).user(b("root")).password(b(PASSWORD)).build();
  }

  private static Client iginx() {
    return Client.builder().endpoints(endpoint()).user(b("iginx")).password(b(PASSWORD)).build();
  }

  @BeforeAll
  public static void startCluster() throws Exception {
    executable = System.getProperty("iginx.test.etcd", System.getenv("IGINX_TEST_ETCD"));
    assertNotNull(executable, "Set IGINX_TEST_ETCD to an etcd 3.5 executable");
    directory = temp.getRoot();
    clientPort = port();
    peerPort = port();
    startEtcd();
    Path file = directory.resolve("security.properties");
    Files.write(
        file, ("etcd.user=iginx\netcd.password=" + PASSWORD).getBytes(StandardCharsets.UTF_8));
    if (Files.getFileStore(file).supportsFileAttributeView("posix")) {
      Files.setPosixFilePermissions(
          file, EnumSet.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE));
    }
    security = SecurityConfig.load(file);
    try (Client open = Client.builder().endpoints(endpoint()).build()) {
      waitFor(open.getAuthClient().userAdd(b("root"), b(PASSWORD)));
      waitFor(open.getAuthClient().userGrantRole(b("root"), b("root")));
      // The same least-privilege account as a migrated deployment (SecurityMode.md).
      assertEquals(0, EtcdAuthMigration.run(open.getAuthClient(), security, "apply"));
      waitFor(open.getAuthClient().authEnable());
    }
  }

  @AfterAll
  public static void stopCluster() throws Exception {
    if (etcd != null) {
      stopEtcd();
    }
  }

  @BeforeEach
  public void openNodes() {
    reader = new ETCDMetaStorage(iginx());
    writer = new ETCDMetaStorage(iginx());
    reader.registerStorageUnitChangeHook((id, unit) -> received.add("unit " + id));
    reader.registerFragmentChangeHook(
        (create, fragment) ->
            received.add(
                (create ? "create " : "update ") + fragment.getKeyInterval().getStartKey()));
    reader.registerUserChangeHook(
        (name, user, revision) -> received.add((user == null ? "drop " : "user ") + name));
  }

  @AfterEach
  public void closeNodes() throws Exception {
    reader.close();
    writer.close();
  }

  /** What resharding writes: a new storage unit, then a fragment on it. Returns the start key. */
  private long reshard() throws Exception {
    writer.lockStorageUnit();
    String id;
    try {
      id = writer.addStorageUnit();
      StorageUnitMeta unit = new StorageUnitMeta(id, 0, id, true, false);
      unit.setCreatedBy(2);
      writer.updateStorageUnit(unit);
    } finally {
      writer.releaseStorageUnit();
    }
    long start = nextKey++;
    FragmentMeta fragment = new FragmentMeta("a", "b", start, Long.MAX_VALUE);
    fragment.setMasterStorageUnitId(id);
    fragment.setCreatedBy(2);
    fragment.setInitialFragment(false);
    writer.addFragment(fragment);
    return start;
  }

  private void expect(String what) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
    while (System.nanoTime() < end) {
      if (received.contains(what)) {
        return;
      }
      Thread.sleep(50);
    }
    fail("the other node did not receive \"" + what + "\" within " + WAIT_SECONDS + " s");
  }

  @Test
  public void failingHookDoesNotStopLaterChangesAndIsRetried() throws Exception {
    AtomicBoolean failed = new AtomicBoolean(false);
    reader.registerFragmentChangeHook(
        (create, fragment) -> {
          // Like DefaultMetaManager when a fragment's storage unit is not known yet.
          if (failed.compareAndSet(false, true)) {
            received.add("hook failed");
            throw new NullPointerException("storage unit of the fragment is not known");
          }
          received.add("create " + fragment.getKeyInterval().getStartKey());
        });
    long failedStart = reshard();
    expect("hook failed");
    expect("create " + reshard());
    expect("create " + failedStart);
  }

  @Test
  public void changesArriveWhileAuthenticationIsToggled() throws Exception {
    expect("create " + reshard());
    try (Client root = root()) {
      waitFor(root.getAuthClient().authDisable());
    }
    try {
      expect("create " + reshard());
    } finally {
      try (Client open = Client.builder().endpoints(endpoint()).build()) {
        waitFor(open.getAuthClient().authEnable());
      }
    }
    expect("create " + reshard());
  }

  @Test
  public void watchesRecoverAfterEtcdRestartAndReplayMissedChanges() throws Exception {
    UserMeta user =
        new UserMeta(
            "watch_it_user", "unused", UserType.OrdinaryUser, Collections.singleton(AuthType.Read));
    writer.addUser(user);
    expect("user watch_it_user");
    expect("create " + reshard());

    // Simple tokens live in etcd memory: after a restart every re-created watch stream of the
    // reader carries a token the server no longer knows and is rejected.
    stopEtcd();
    startEtcd();

    long start = reshard();
    writer.removeUser("watch_it_user");
    expect("create " + start);
    expect("drop watch_it_user");
    expect("create " + reshard());
  }

  /** One repair of a replica as two nodes record it, both with the account of IGinX. */
  private void repair(String unit) throws Exception {
    assertTrue(writer.beginStorageUnitRepair(unit, 1));
    assertFalse(reader.beginStorageUnitRepair(unit, 2));
    writer.ackStorageUnitRepair(unit, 1);
    reader.ackStorageUnitRepair(unit, 2);
    assertEquals(Long.valueOf(1), reader.getStorageUnitRepair(unit).k);
    assertEquals(new HashSet<>(Arrays.asList(1L, 2L)), writer.getStorageUnitRepair(unit).v);
    assertEquals(Collections.singleton(unit), reader.listStorageUnitRepairs());
    writer.endStorageUnitRepair(unit);
    assertNull(reader.getStorageUnitRepair(unit));
    assertTrue(reader.listStorageUnitRepairs().isEmpty());
  }

  @Test
  public void replicaRepairIsRecordedWithTheDedicatedAccount() throws Exception {
    try (Client root = root()) {
      assertEquals(0, EtcdAuthMigration.run(root.getAuthClient(), security, "check"));
    }
    repair("unit0000000001");
  }

  /**
   * An account that was provisioned before the replica repair existed: check reports it, and apply
   * completes it while the nodes are running.
   */
  @Test
  public void repeatedApplyCompletesAnEarlierGrant() throws Exception {
    ByteSequence role = b("iginx_iginx_metadata");
    ByteSequence prefix = b("/repair");
    expect("create " + reshard());
    try (Client root = root()) {
      waitFor(
          root.getAuthClient().roleRevokePermission(role, prefix, OptionsUtil.prefixEndOf(prefix)));
      MetaStorageException denied =
          assertThrows(
              MetaStorageException.class, () -> writer.beginStorageUnitRepair("unit0000000002", 1));
      assertEquals(
          io.grpc.Status.Code.PERMISSION_DENIED, io.grpc.Status.fromThrowable(denied).getCode());
      assertEquals(1, EtcdAuthMigration.run(root.getAuthClient(), security, "check"));
      assertEquals(0, EtcdAuthMigration.run(root.getAuthClient(), security, "apply"));
      assertEquals(0, EtcdAuthMigration.run(root.getAuthClient(), security, "check"));
    }
    repair("unit0000000002");
    expect("create " + reshard());
  }
}
