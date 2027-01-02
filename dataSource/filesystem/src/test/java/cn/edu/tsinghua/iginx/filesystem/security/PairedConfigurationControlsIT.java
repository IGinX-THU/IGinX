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
package cn.edu.tsinghua.iginx.filesystem.security;

import static cn.edu.tsinghua.iginx.filesystem.security.SecurityTestEnvironment.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

public class PairedConfigurationControlsIT {
  @Test
  @Timeout(value = 240, threadMode = SEPARATE_THREAD)
  public void everyInvalidSecurityConfigurationRejectsStartup() throws Exception {
    List<String> invalid =
        Arrays.asList(
            "zookeeper.user=u",
            "zookeeper.password=" + SECRET,
            "zookeeper.acl=open",
            "etcd.user=u",
            "internal.secret=" + SECRET,
            "internal.auth=required",
            "zookeeper.user=u\nzookeeper.password=short\nzookeeper.acl=open",
            "zookeeper.user=u\nzookeeper.password=" + SECRET,
            "zookeeper.user=u\nzookeeper.password=" + SECRET + "\nzookeeper.acl=typo",
            "internal.secret=" + SECRET + "\ninternal.auth=typo",
            "internal.secret=short\ninternal.auth=optional",
            "reserved.prefixes=indagent",
            "reserved.prefxies=indagent",
            "reserved.accounts=",
            "reserved.accounts=x,,y");
    try (PairedControlReport report = new PairedControlReport("configuration")) {
      for (int i = 0; i < invalid.size(); i++)
        try (SecurityTestEnvironment env = new SecurityTestEnvironment()) {
          SecurityTestEnvironment.Node node = env.node(0, invalid.get(i));
          String outcome = "started";
          try {
            node.start();
          } catch (AssertionError failure) {
            if (report.baseline || node.process == null || node.process.isAlive()) throw failure;
            assertTrue(node.logs().contains("SecurityConfig"), node.logs());
            assertFalse(node.logs().contains(SECRET));
            outcome = "rejected";
          }
          report.check("CONFIG/invalid/" + i, outcome, "rejected", true);
        }
    }
  }
}
