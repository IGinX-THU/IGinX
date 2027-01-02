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
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class ResultMetadataTest {

  private ResultSet resultSet;

  @BeforeEach
  public void before() {
    resultSet = TestUtils.buildMockResultSet();
  }

  @AfterEach
  public void after() {
    resultSet = null;
  }

  @Test
  public void testMetaDataColumnName() throws SQLException {
    ResultSetMetaData metaData = resultSet.getMetaData();
    Assertions.assertEquals("key", metaData.getColumnName(1));
    Assertions.assertEquals("test.result.set.boolean", metaData.getColumnName(2));
    Assertions.assertEquals("test.result.set.int", metaData.getColumnName(3));
    Assertions.assertEquals("test.result.set.long", metaData.getColumnName(4));
    Assertions.assertEquals("test.result.set.float", metaData.getColumnName(5));
    Assertions.assertEquals("test.result.set.double", metaData.getColumnName(6));
    Assertions.assertEquals("test.result.set.string", metaData.getColumnName(7));
  }

  @Test
  public void testMetaDataColumnType() throws SQLException {
    ResultSetMetaData metaData = resultSet.getMetaData();
    Assertions.assertEquals(Types.TIMESTAMP, metaData.getColumnType(1));
    Assertions.assertEquals(Types.BOOLEAN, metaData.getColumnType(2));
    Assertions.assertEquals(Types.INTEGER, metaData.getColumnType(3));
    Assertions.assertEquals(Types.BIGINT, metaData.getColumnType(4));
    Assertions.assertEquals(Types.FLOAT, metaData.getColumnType(5));
    Assertions.assertEquals(Types.DOUBLE, metaData.getColumnType(6));
    Assertions.assertEquals(Types.VARCHAR, metaData.getColumnType(7));
  }

  @Test
  public void testMetaDataColumnCount() throws SQLException {
    ResultSetMetaData metaData = resultSet.getMetaData();
    Assertions.assertEquals(7, metaData.getColumnCount());
  }
}
