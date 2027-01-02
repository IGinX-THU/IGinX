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
package cn.edu.tsinghua.iginx.vectordb.pool;

import io.milvus.v2.client.ConnectConfig;
import io.milvus.v2.client.MilvusClientV2;

/**
 * 连接池中的 Milvus 客户端，记住连接当前在哪个库上。
 *
 * <p>SDK 的 {@link MilvusClientV2#useDatabase} 每次都会关闭连接再重新建立，即使库没有变化。归还后的客户端仍停留在上次使用的库上，
 * 所以借出后要先确认库名，相同时才能省去切换。
 */
public class PooledMilvusClient extends MilvusClientV2 {

  /** 连接当前所在的库，null 表示不确定：还没有选过库，或者上次切换中途失败。 */
  private String currentDatabase;

  public PooledMilvusClient(ConnectConfig connectConfig) {
    super(connectConfig);
  }

  @Override
  public void useDatabase(String databaseName) throws InterruptedException {
    currentDatabase = null;
    super.useDatabase(databaseName);
    currentDatabase = databaseName;
  }

  /** 连接是否确定在该库上。不访问服务端，因此不表示库仍然存在。 */
  public boolean isUsing(String databaseName) {
    return databaseName.equals(currentDatabase);
  }
}
