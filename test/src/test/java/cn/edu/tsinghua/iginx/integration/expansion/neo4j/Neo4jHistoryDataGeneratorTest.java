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
package cn.edu.tsinghua.iginx.integration.expansion.neo4j;

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.Collections;
import org.junit.jupiter.api.Test;
import org.neo4j.driver.Driver;
import org.neo4j.driver.exceptions.ServiceUnavailableException;

public class Neo4jHistoryDataGeneratorTest {

  @Test
  public void seedFailureMustFailTheFixtureAndKeepTheCause() {
    ServiceUnavailableException failure = new ServiceUnavailableException("database unavailable");
    Neo4jHistoryDataGenerator generator =
        new Neo4jHistoryDataGenerator() {
          @Override
          Driver createBoltDriver(int port) {
            throw failure;
          }
        };
    try {
      generator.writeHistoryData(
          7688,
          Collections.singletonList("d1.s1"),
          Collections.singletonList(DataType.LONG),
          Collections.singletonList(1L),
          Collections.singletonList(Collections.<Object>singletonList(10L)));
      fail("Failed fixture initialization must not be reported as success");
    } catch (IllegalStateException error) {
      assertSame(failure, error.getCause());
      assertTrue(error.getMessage().contains("7688"));
    }
  }
}
