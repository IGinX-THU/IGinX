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
package cn.edu.tsinghua.iginx.conf;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

public class Constants {

  public static final int MAX_REDIRECT_TIME = 5;

  public static final String IGINX_HOME = "IGINX_HOME";

  public static final String CONF = "IGINX_CONF";

  public static final String DRIVER = "IGINX_DRIVER";

  public static final String UDF_LIST = "IGINX_UDF_LIST";

  public static final String CONFIG_FILE = "conf/config.properties";

  public static final String UDF_LIST_FILE = "udf_list";

  public static final String DRIVER_DIR = "driver";

  public static final String FILE_META = "file";

  public static final String ZOOKEEPER_META = "zookeeper";

  public static final String ETCD_META = "etcd";

  public static final String LEVEL_SEPARATOR = ".";

  public static final String LEVEL_PLACEHOLDER = "*";

  // set in GitHub Actions env
  public static final String PROJECT_ROOT = "PROJECT_ROOT";

  // engine params in sql
  public static final String IP = "ip";
  public static final String PORT = "port";

  public static final String HAS_DATA = "has_data";

  // dummy dir path for embedded storage engines
  public static final String DUMMY_DIR = "dummy_dir";

  public static final String IS_READ_ONLY = "is_read_only";

  public static final String DATA_PREFIX = "data_prefix";

  // especially for embedded storage engines: filesystem
  public static final String EMBEDDED_PREFIX = "embedded_prefix";

  public static final String SCHEMA_PREFIX = "schema_prefix";

  /** Relational backend engine type in extra params (e.g. mysql, oracle, postgres). */
  public static final String ENGINE = "engine";

  /**
   * ALTER STORAGEENGINE: these option keys cannot be modified (structural/identity). Stored in
   * lowercase; comparison with user-provided keys is case-insensitive. - ip, port, data_prefix,
   * schema_prefix: address and data layout - has_data, is_read_only: meta semantics (policy,
   * routing) - engine: relational backend type (driver/strategy choice)
   */
  public static final Set<String> ALTER_ENGINE_IMMUTABLE_PARAMS =
      Collections.unmodifiableSet(
          new HashSet<>(
              Arrays.asList(
                  IP,
                  PORT,
                  DATA_PREFIX,
                  SCHEMA_PREFIX,
                  HAS_DATA,
                  IS_READ_ONLY,
                  ENGINE,
                  "data.struct",
                  "dummy.struct",
                  "data.config.db.storage.fileformat",
                  "dummy.config.formats.rawchunk.pagesize",
                  "dummy.config.dot")));

  // These options bind a filesystem mount to its roots and serving node.
  public static final Set<String> ALTER_FILESYSTEM_IMMUTABLE_PARAMS =
      Collections.unmodifiableSet(
          new HashSet<>(Arrays.asList("dir", DUMMY_DIR, EMBEDDED_PREFIX, "iginx_port")));

  public static final String DUMMY = "dummy";

  public static final String UDAF = "udaf";

  public static final String UDTF = "udtf";

  public static final String UDSF = "udsf";

  public static final String TRANSFORM = "transform";

  // for ZooKeeper
  // The sequence number is always fixed length of 10 digits, 0 padded.
  public static int LENGTH_OF_SEQUENCE_NUMBER = 10;
}
