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
package cn.edu.tsinghua.iginx.vectordb.tools;

import static cn.edu.tsinghua.iginx.vectordb.tools.Constants.MILVUS_DATA_FIELD_NAME;
import static cn.edu.tsinghua.iginx.vectordb.tools.Constants.QUOTA;

import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import cn.edu.tsinghua.iginx.vectordb.MilvusStorage;
import cn.edu.tsinghua.iginx.vectordb.support.PathSystem;
import cn.edu.tsinghua.iginx.vectordb.support.impl.MilvusPathSystem;
import io.milvus.v2.client.MilvusClientV2;
import java.io.UnsupportedEncodingException;
import java.util.List;
import java.util.Map;

public class PathUtils {

  public static PathSystem getPathSystem(MilvusClientV2 client, PathSystem pathSystem)
      throws UnsupportedEncodingException {
    return getPathSystem(client, pathSystem, null);
  }

  public static PathSystem getPathSystem(
      MilvusClientV2 client, PathSystem pathSystem, CollectionLoads loads)
      throws UnsupportedEncodingException {
    if (!pathSystem.inited()) {
      synchronized (pathSystem.getDatabaseName().intern()) {
        if (!pathSystem.inited()) {
          init(client, pathSystem, loads);
        }
      }
    }

    return pathSystem;
  }

  private static void initDatabase(
      MilvusClientV2 client, String databaseName, PathSystem pathSystem, CollectionLoads loads)
      throws UnsupportedEncodingException {
    final String escapedDatabaseName = NameUtils.escape(databaseName);
    try {
      client.useDatabase(escapedDatabaseName);
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(
          "Interrupted initializing Milvus database " + databaseName, ex);
    } catch (RuntimeException ex) {
      // A new managed unit may not exist until its first write. Never mark a
      // partially discovered historical catalog as initialized after an RPC failure.
      if (!MilvusClientUtils.isDummy(databaseName)
          && !client.listDatabases().getDatabaseNames().contains(escapedDatabaseName)) return;
      throw ex;
    }
    for (String collectionName : client.listCollections().getCollectionNames()) {
      Map<String, DataType> paths =
          MilvusClientUtils.getCollectionPaths(client, escapedDatabaseName, collectionName, loads);
      paths
          .keySet()
          .forEach(
              path ->
                  pathSystem.addPath(
                      path, MilvusClientUtils.isDummy(databaseName), paths.get(path)));
    }
  }

  private static void init(MilvusClientV2 client, PathSystem pathSystem, CollectionLoads loads)
      throws UnsupportedEncodingException {
    if (!"".equals(pathSystem.getDatabaseName())) {
      String databaseName = pathSystem.getDatabaseName();
      initDatabase(client, databaseName, pathSystem, loads);
    } else {
      for (String databaseName : MilvusClientUtils.listDatabase(client)) {
        if (databaseName.startsWith(Constants.DATABASE_PREFIX)) {
          continue;
        }
        initDatabase(client, databaseName, pathSystem, loads);
      }
    }
    pathSystem.setInited(true);
  }

  public static void initStorage(
      MilvusClientV2 client, MilvusStorage storage, CollectionLoads loads) {
    for (String databaseName : MilvusClientUtils.listDatabase(client)) {
      try {
        PathSystem pathSystem;
        if (databaseName.startsWith(Constants.DATABASE_PREFIX)) {
          pathSystem =
              storage
                  .getPathSystemMap()
                  .computeIfAbsent(databaseName, s -> new MilvusPathSystem(databaseName));
        } else {
          pathSystem =
              storage.getPathSystemMap().computeIfAbsent("", s -> new MilvusPathSystem(""));
        }
        PathUtils.getPathSystem(client, pathSystem, loads);
      } catch (UnsupportedEncodingException e) {
        throw new IllegalStateException("Cannot discover Milvus database " + databaseName, e);
      }
    }
  }

  //    public static synchronized void initDummy(){
  //        if (dummyPathSystem != null) return;
  //        dummyPathSystem = new MilvusPathSystem();
  //    }

  public static String getPathEscaped(
      String databaseName, String collectionName, String fieldName) {
    StringBuilder path = new StringBuilder();
    if (!databaseName.startsWith(Constants.DATABASE_PREFIX)) {
      path.append(NameUtils.unescape(databaseName)).append(Constants.PATH_SEPARATOR);
    }
    if (org.apache.commons.lang3.StringUtils.isNotEmpty(fieldName)
        && !MILVUS_DATA_FIELD_NAME.equals(fieldName)) {
      return path.append(NameUtils.unescape(collectionName))
          .append(Constants.PATH_SEPARATOR)
          .append(NameUtils.unescape(fieldName))
          .toString();
    } else {
      return path.append(NameUtils.unescape(collectionName)).toString();
    }
  }

  public static String getPathUnescaped(
      String databaseName, String collectionName, String fieldName) {
    StringBuilder path = new StringBuilder();
    if (!databaseName.startsWith(Constants.DATABASE_PREFIX)) {
      path.append(databaseName).append(Constants.PATH_SEPARATOR);
    }
    if (org.apache.commons.lang3.StringUtils.isNotEmpty(fieldName)
        && !MILVUS_DATA_FIELD_NAME.equals(fieldName)) {
      return path.append(collectionName)
          .append(Constants.PATH_SEPARATOR)
          .append(fieldName)
          .toString();
    } else {
      return path.append(collectionName).toString();
    }
  }

  public static String findPath(
      String path, Map<String, String> tags, MilvusPathSystem pathSystem) {
    if (pathSystem == null) {
      return null;
    }
    return pathSystem.findPath(path, tags);
  }

  public static Pair<String, String> getCollectionAndFieldByPath(
      String path, Map<String, String> tags, boolean isDummy) {
    VectorDBSchema schema = new VectorDBSchema(path, isDummy, QUOTA);
    String collectionName = schema.getCollectionName();
    String fieldName = schema.getFieldName();
    fieldName = TagKVUtils.toFullName(fieldName, tags);
    return new Pair<>(collectionName, fieldName);
    //        return new Pair<>(NameUtils.escape(collectionName),NameUtils.escape(fieldName));
  }

  public static boolean match(String path, List<String> patterns) {
    for (String pattern : patterns) {
      if (path.equals(pattern)) {
        return true;
      } else if (path.contains("*") && pattern.matches(StringUtils.reformatPath(path))) {
        return true;
      } else if (pattern.contains("*") && path.matches(StringUtils.reformatPath(pattern))) {
        return true;
      } else if (path.matches(StringUtils.toRegexExpr(pattern + ".*"))) {
        return true;
      }
    }
    return false;
  }
}
