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
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.metadata.storage.constant.Constant;
import cn.edu.tsinghua.iginx.metadata.storage.zk.ZooKeeperMetaStorage;
import cn.edu.tsinghua.iginx.metadata.storage.zk.ZooKeeperSecurity;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * The account of IGinX may only use the paths that the migration tools know. A path constant that
 * is added to a metadata store without them works until authentication is turned on, so every such
 * constant is compared with the tools here.
 */
public class MetadataRootsTest {

  /** Path constants of the package of the given class, and the field each of them is in. */
  private static Map<String, String> paths(Class<?> store) throws Exception {
    Path classes =
        Paths.get(store.getResource(store.getSimpleName() + ".class").toURI()).getParent();
    List<String> names;
    try (Stream<Path> files = Files.list(classes)) {
      names =
          files
              .map(file -> file.getFileName().toString())
              .filter(name -> name.endsWith(".class"))
              .map(name -> name.substring(0, name.length() - ".class".length()))
              .collect(Collectors.toList());
    }
    Map<String, String> paths = new TreeMap<>();
    for (String name : names) {
      Class<?> type = Class.forName(store.getPackage().getName() + "." + name);
      for (Field field : type.getDeclaredFields()) {
        if (field.getType() != String.class || !Modifier.isStatic(field.getModifiers())) continue;
        field.setAccessible(true);
        String value = (String) field.get(null);
        if (value != null && value.startsWith("/")) paths.put(value, name + "." + field.getName());
      }
    }
    return paths;
  }

  @Test
  public void etcdAccountIsGrantedEveryPathOfTheStore() throws Exception {
    Map<String, String> paths = paths(ETCDMetaStorage.class);
    assertTrue(paths.containsKey("/id/iginx"), "the constants were not found: " + paths);
    paths.putAll(paths(Constant.class));
    Set<String> roots = EtcdAuthMigration.metadataRoots();
    // a grant covers the keys that begin with these bytes
    paths.keySet().removeIf(path -> roots.stream().anyMatch(path::startsWith));
    assertEquals(new TreeMap<>(), paths, "add the roots of these to EtcdAuthMigration");
  }

  @Test
  public void zooKeeperMigrationVisitsEveryPathOfTheStore() throws Exception {
    Map<String, String> paths = paths(ZooKeeperMetaStorage.class);
    assertTrue(paths.containsKey("/policy/leader"), "the constants were not found: " + paths);
    paths.putAll(paths(Constant.class));
    Set<String> roots = ZooKeeperSecurity.metadataRoots();
    // here a root is a node, and /unit does not stand for /unit_repair
    paths.keySet().removeIf(path -> roots.contains("/" + path.split("/")[1]));
    assertEquals(new TreeMap<>(), paths, "add the roots of these to ZooKeeperSecurity");
  }
}
