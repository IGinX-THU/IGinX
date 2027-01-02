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
package cn.edu.tsinghua.iginx.metadata.utils;

import static cn.edu.tsinghua.iginx.metadata.utils.MetaStorageInfoUtils.fromEtcdEndpoints;
import static cn.edu.tsinghua.iginx.metadata.utils.MetaStorageInfoUtils.fromZooKeeperConnectString;
import static org.junit.Assert.assertEquals;

import cn.edu.tsinghua.iginx.thrift.MetaStorageInfo;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.Assume;
import org.junit.Test;

public class MetaStorageInfoUtilsTest {

  private static MetaStorageInfo zookeeper(String ip, int port) {
    return new MetaStorageInfo(ip, port, "zookeeper");
  }

  private static MetaStorageInfo etcd(String ip, int port) {
    return new MetaStorageInfo(ip, port, "etcd");
  }

  @Test
  public void zooKeeperServersWithoutRootPath() {
    assertEquals(
        Collections.singletonList(zookeeper("127.0.0.1", 2181)),
        fromZooKeeperConnectString("127.0.0.1:2181"));
    assertEquals(
        Arrays.asList(zookeeper("zk1", 2181), zookeeper("zk2", 2182)),
        fromZooKeeperConnectString("zk1:2181,zk2:2182"));
  }

  @Test
  public void zooKeeperRootPathIsNotPartOfThePort() {
    List<MetaStorageInfo> single = Collections.singletonList(zookeeper("127.0.0.1", 2181));
    assertEquals(single, fromZooKeeperConnectString("127.0.0.1:2181/xxx"));
    assertEquals(single, fromZooKeeperConnectString("127.0.0.1:2181/xxx/yyy"));
    assertEquals(single, fromZooKeeperConnectString("127.0.0.1:2181/"));
    assertEquals(
        Arrays.asList(zookeeper("zk1", 2181), zookeeper("zk2", 2182)),
        fromZooKeeperConnectString("zk1:2181,zk2:2182/xxx"));
  }

  @Test
  public void zooKeeperPortIsOptional() {
    assertEquals(
        Arrays.asList(zookeeper("zk1", 2181), zookeeper("zk2", 2182)),
        fromZooKeeperConnectString("zk1,zk2:2182/xxx"));
  }

  @Test
  public void zooKeeperIpv6Server() {
    assertEquals(
        Collections.singletonList(zookeeper("::1", 2181)),
        fromZooKeeperConnectString("[::1]:2181/xxx"));
  }

  @Test
  public void etcdEndpoints() {
    assertEquals(
        Arrays.asList(etcd("localhost", 2379), etcd("etcd2", 2380)),
        fromEtcdEndpoints("http://localhost:2379,https://etcd2:2380"));
  }

  @Test
  public void etcdPathIsNotPartOfThePort() {
    assertEquals(
        Arrays.asList(etcd("etcd1", 2379), etcd("etcd2", 2380)),
        fromEtcdEndpoints("http://etcd1:2379/,http://etcd2:2380/xxx"));
  }

  @Test
  public void dockerHostIsReplacedOnlyWhenItsAddressIsKnown() {
    String zookeeper = "host.docker.internal:2181/xxx";
    String etcd = "http://host.docker.internal:2379";
    String configured = System.getProperty("ip");
    try {
      System.setProperty("ip", "192.168.0.8");
      assertEquals(
          Collections.singletonList(zookeeper("192.168.0.8", 2181)),
          fromZooKeeperConnectString(zookeeper));
      assertEquals(Collections.singletonList(etcd("192.168.0.8", 2379)), fromEtcdEndpoints(etcd));

      System.clearProperty("ip");
      Assume.assumeTrue(System.getenv("ip") == null);
      assertEquals(
          Collections.singletonList(zookeeper("host.docker.internal", 2181)),
          fromZooKeeperConnectString(zookeeper));
      assertEquals(
          Collections.singletonList(etcd("host.docker.internal", 2379)), fromEtcdEndpoints(etcd));
    } finally {
      if (configured == null) {
        System.clearProperty("ip");
      } else {
        System.setProperty("ip", configured);
      }
    }
  }
}
