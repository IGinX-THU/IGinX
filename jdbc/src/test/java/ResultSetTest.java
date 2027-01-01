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
import cn.edu.tsinghua.iginx.constant.GlobalConstant;
import java.sql.ResultSet;
import java.sql.SQLException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class ResultSetTest {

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
  public void testFindColumn() throws SQLException {
    Assertions.assertEquals(1, resultSet.findColumn(GlobalConstant.KEY_NAME));
    Assertions.assertEquals(2, resultSet.findColumn("test.result.set.boolean"));
    Assertions.assertEquals(3, resultSet.findColumn("test.result.set.int"));
    Assertions.assertEquals(4, resultSet.findColumn("test.result.set.long"));
    Assertions.assertEquals(5, resultSet.findColumn("test.result.set.float"));
    Assertions.assertEquals(6, resultSet.findColumn("test.result.set.double"));
    Assertions.assertEquals(7, resultSet.findColumn("test.result.set.string"));
  }

  @Test
  public void testGetFirstLine() throws SQLException {
    if (resultSet.next()) {
      // get by index
      Assertions.assertEquals(1, resultSet.getLong(1));
      Assertions.assertTrue(resultSet.getBoolean(2));
      Assertions.assertEquals(1, resultSet.getInt(3));
      Assertions.assertEquals(100000L, resultSet.getLong(4));
      Assertions.assertEquals(10.1f, resultSet.getFloat(5), 0.0001);
      Assertions.assertEquals(100.5, resultSet.getDouble(6), 0.000000001);
      Assertions.assertEquals("one", resultSet.getString(7));
      // get by label
      Assertions.assertEquals(1, resultSet.getLong(GlobalConstant.KEY_NAME));
      Assertions.assertTrue(resultSet.getBoolean("test.result.set.boolean"));
      Assertions.assertEquals(1, resultSet.getInt("test.result.set.int"));
      Assertions.assertEquals(100000L, resultSet.getLong("test.result.set.long"));
      Assertions.assertEquals(10.1f, resultSet.getFloat("test.result.set.float"), 0.0001);
      Assertions.assertEquals(100.5, resultSet.getDouble("test.result.set.double"), 0.000000001);
      Assertions.assertEquals("one", resultSet.getString("test.result.set.string"));
      // different type getString
      Assertions.assertEquals("1", resultSet.getString(1));
      Assertions.assertEquals("true", resultSet.getString(2));
      Assertions.assertEquals("1", resultSet.getString(3));
      Assertions.assertEquals("100000", resultSet.getString(4));
      Assertions.assertEquals("10.1", resultSet.getString(5));
      Assertions.assertEquals("100.5", resultSet.getString(6));
      Assertions.assertEquals("one", resultSet.getString(7));
    }
  }

  @Test
  public void testGetNull() throws SQLException {
    if (resultSet.first()) resultSet.next(); // test null value which start from second line.

    // null boolean value will return false.
    Assertions.assertFalse(resultSet.getBoolean("test.result.set.boolean"));

    if (resultSet.next()) // null integer value will return 0.
    Assertions.assertEquals(0, resultSet.getInt("test.result.set.int"));

    if (resultSet.next()) // null long value will return 0.
    Assertions.assertEquals(0, resultSet.getLong("test.result.set.long"));

    if (resultSet.next()) // null float value will return 0.
    Assertions.assertEquals(0, resultSet.getFloat("test.result.set.float"), 0.0001);

    if (resultSet.next()) // null double value will return 0.
    Assertions.assertEquals(0, resultSet.getDouble("test.result.set.double"), 0.000000001);

    if (resultSet.next()) // null string value will return null.
    Assertions.assertEquals(null, resultSet.getString("test.result.set.string"));
  }
}
