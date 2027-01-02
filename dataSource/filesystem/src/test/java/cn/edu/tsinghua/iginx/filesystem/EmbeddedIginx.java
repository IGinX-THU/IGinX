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
package cn.edu.tsinghua.iginx.filesystem;

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.IginxWorker;
import cn.edu.tsinghua.iginx.conf.Config;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.engine.physical.PhysicalEngineImpl;
import cn.edu.tsinghua.iginx.filesystem.security.ServerFolder;
import cn.edu.tsinghua.iginx.metadata.DefaultMetaManager;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.security.SecurityConfig;
import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.utils.RpcUtils;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.*;
import org.apache.zookeeper.server.ServerCnxnFactory;
import org.apache.zookeeper.server.ZooKeeperServer;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * An IGinX on an empty FileSystem engine in this process. Use it in a fresh JVM: the worker,
 * configuration and metadata clients are process singletons.
 */
public class EmbeddedIginx implements BeforeAllCallback, AfterAllCallback {

  private static final String HOST = "127.0.0.1";
  private Path home;
  private final Map<String, String> previousProperties = new HashMap<>();
  private ZooKeeperServer zk;
  private ServerCnxnFactory factory;
  private IginxWorker worker;
  private long session;

  private void property(String name, String value) {
    previousProperties.put(name, System.setProperty(name, value));
  }

  private static void writeConfig(Path file, Properties properties) throws IOException {
    if (Files.getFileStore(file.getParent()).supportsFileAttributeView("posix")) {
      Files.createFile(
          file, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
    }
    try (OutputStream out = Files.newOutputStream(file)) {
      properties.store(out, "EmbeddedIginx");
    }
  }

  @Override
  public void beforeAll(ExtensionContext context) throws Exception {
    home = Files.createTempDirectory("iginx").toAbsolutePath();
    property("IGINX_HOME", home.toString());
    property("IGINX_CONF", home.resolve("config.properties").toString());
    property("IGINX_DRIVER", home.resolve("driver").toString());
    property("zookeeper.sasl.client", "false");
    Files.createDirectories(home.resolve("driver/filesystem"));

    zk = new ZooKeeperServer(home.resolve("snap").toFile(), home.resolve("log").toFile(), 2000);
    factory = ServerCnxnFactory.createFactory(new InetSocketAddress(HOST, 0), 100);
    factory.startup(zk);

    Properties security = new Properties();
    security.setProperty("zookeeper.user", "projection");
    security.setProperty("zookeeper.password", UUID.randomUUID().toString());
    security.setProperty("zookeeper.acl", "creator");
    security.setProperty("internal.secret", UUID.randomUUID().toString());
    security.setProperty("internal.auth", "required");
    writeConfig(home.resolve("security.properties"), security);

    String zkAddress = HOST + ":" + factory.getLocalPort();
    boolean useStreamExecutor = Boolean.getBoolean("useStreamExecutor");
    Properties config = new Properties();
    config.setProperty("ip", HOST);
    config.setProperty("username", "projection");
    config.setProperty("password", UUID.randomUUID().toString());
    config.setProperty("enableEnvParameter", "false");
    config.setProperty("enableRestService", "false");
    config.setProperty("metaStorage", "zookeeper");
    config.setProperty("zookeeperConnectionString", zkAddress);
    config.setProperty("databaseClassNames", "filesystem=" + FileSystemStorage.class.getName());
    InetAddress loopback = InetAddress.getByName(HOST);
    try (ServerSocket rpc = new ServerSocket(0, 1, loopback);
        ServerSocket fs = new ServerSocket(0, 1, loopback)) {
      config.setProperty("port", String.valueOf(rpc.getLocalPort()));
      config.setProperty(
          "storageEngineList",
          HOST
              + "#"
              + fs.getLocalPort()
              + "#filesystem#iginx_port="
              + rpc.getLocalPort()
              + "#dir="
              + home.resolve("data").toString().replace('\\', '/'));
    }
    config.setProperty("replicaNum", "0");
    config.setProperty("queryOptimizer", "rbo");
    config.setProperty("useStreamExecutor", String.valueOf(useStreamExecutor));
    config.setProperty("pythonCMD", "python");
    config.setProperty("needInitBasicUDFFunctions", "false");
    config.setProperty("enableMemoryControl", "false");
    config.setProperty("memoryTaskThreadPoolSize", "4");
    config.setProperty("physicalTaskThreadPoolSizePerStorage", "4");
    config.setProperty("defaultUDFDir", home.resolve("udf").toString());
    config.setProperty("defaultScheduledTransformJobDir", home.resolve("jobs").toString());
    writeConfig(home.resolve("config.properties"), config);

    // Fail before worker initialization if another test already loaded a different environment.
    Config loaded = ConfigDescriptor.getInstance().getConfig();
    assertTrue(
        zkAddress.equals(loaded.getZookeeperConnectionString()), "Expected the embedded ZooKeeper");
    assertTrue(
        config.getProperty("storageEngineList").equals(loaded.getStorageEngineList()),
        "Expected only the temporary FileSystem");
    assertEquals("zookeeper", loaded.getMetaStorage());
    assertEquals(useStreamExecutor, loaded.isUseStreamExecutor());
    assertEquals("creator", SecurityConfig.getInstance().get("zookeeper.acl"));
    assertEquals("required", SecurityConfig.getInstance().get("internal.auth"));
    worker = IginxWorker.getInstance();
    OpenSessionResp opened =
        worker.openSession(
            new OpenSessionReq()
                .setUsername(config.getProperty("username"))
                .setPassword(config.getProperty("password"))
                .setProtocolVersion(rpcConstants.PROTOCOL_VERSION));
    assertOk(opened.getStatus());
    session = opened.getSessionId();
    assertNotEquals(0L, session);
  }

  @Override
  public void afterAll(ExtensionContext context) throws Exception {
    try {
      stop();
    } finally {
      ServerFolder.delete(home);
    }
  }

  private void stop() throws Exception {
    try {
      if (worker != null) {
        try {
          if (session != 0) assertOk(worker.closeSession(new CloseSessionReq(session)));
        } finally {
          for (StorageEngineMeta meta : DefaultMetaManager.getInstance().getStorageEngineList()) {
            assertTrue(PhysicalEngineImpl.getInstance().getStorageManager().releaseStorage(meta));
          }
        }
      }
    } finally {
      if (factory != null) factory.shutdown();
      if (zk != null) {
        zk.shutdown();
        // shutdown() leaves the transaction log open, and Windows cannot delete an open file.
        zk.getZKDatabase().close();
      }
      previousProperties.forEach(
          (name, value) -> {
            if (value == null) System.clearProperty(name);
            else System.setProperty(name, value);
          });
    }
  }

  public IginxWorker getWorker() {
    return worker;
  }

  public long getSession() {
    return session;
  }

  public ExecuteSqlResp execute(String statement) {
    return worker.executeSql(new ExecuteSqlReq(session, statement));
  }

  public ExecuteSqlResp query(String statement) {
    ExecuteSqlResp response = execute(statement);
    Status status = response.getStatus();
    assertEquals(RpcUtils.SUCCESS.code, status.code, statement + " " + status);
    return response;
  }

  private static void assertOk(Status status) {
    assertEquals(RpcUtils.SUCCESS.code, status.code, status.toString());
  }
}
