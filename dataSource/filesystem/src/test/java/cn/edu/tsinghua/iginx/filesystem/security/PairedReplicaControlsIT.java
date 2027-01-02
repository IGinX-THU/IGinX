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
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.thrift.Status;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

public class PairedReplicaControlsIT {
  @Test
  @Timeout(value = 60, threadMode = SEPARATE_THREAD)
  public void insufficientEnginesCannotSilentlyReduceConfiguredCopies() throws Exception {
    try (SecurityTestEnvironment env = new SecurityTestEnvironment();
        PairedControlReport report = new PairedControlReport("replicas")) {
      SecurityTestEnvironment.Node node = env.node(1, secure("creator", "required"));
      node.start();
      report.check(
          "REPLICA/configured-total-copies",
          node.admin.execute("SHOW REPLICA NUMBER;").replicaNum,
          2,
          true);
      Status status = node.admin.sql("INSERT INTO replica (key,a) VALUES (1,1);").status;
      report.check(
          "REPLICA/insufficient-engines",
          status.code,
          500,
          node.admin.execute("SHOW COLUMNS;").paths.isEmpty());
      if (!report.baseline)
        org.junit.jupiter.api.Assertions.assertTrue(
            status.message.contains("not enough storage engines"), status.toString());
    }
  }
}
