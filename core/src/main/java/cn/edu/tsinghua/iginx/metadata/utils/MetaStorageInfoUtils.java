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

import static cn.edu.tsinghua.iginx.utils.HostUtils.toShownHost;

import cn.edu.tsinghua.iginx.conf.Constants;
import cn.edu.tsinghua.iginx.thrift.MetaStorageInfo;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import org.apache.zookeeper.client.ConnectStringParser;

/**
 * Lists the servers in the configured address of the meta storage.
 *
 * <p>The addresses are read the way the client of the meta storage reads them, so an address IGinX
 * can start with can also be shown.
 */
public class MetaStorageInfoUtils {

  private MetaStorageInfoUtils() {}

  /**
   * @param connectString comma separated servers, whose port is optional, followed by an optional
   *     root path that applies to all of them, such as {@code zk1:2181,zk2:2181/iginx}
   */
  public static List<MetaStorageInfo> fromZooKeeperConnectString(String connectString) {
    List<MetaStorageInfo> infos = new ArrayList<>();
    for (InetSocketAddress server : new ConnectStringParser(connectString).getServerAddresses()) {
      infos.add(
          new MetaStorageInfo(
              toShownHost(server.getHostString()), server.getPort(), Constants.ZOOKEEPER_META));
    }
    return infos;
  }

  /**
   * @param endpoints comma separated URIs, of which only the host and the port are used, such as
   *     {@code http://etcd1:2379,http://etcd2:2379/}
   */
  public static List<MetaStorageInfo> fromEtcdEndpoints(String endpoints) {
    List<MetaStorageInfo> infos = new ArrayList<>();
    for (String endpoint : endpoints.split(",")) {
      URI uri = URI.create(endpoint);
      infos.add(
          new MetaStorageInfo(toShownHost(uri.getHost()), uri.getPort(), Constants.ETCD_META));
    }
    return infos;
  }
}
