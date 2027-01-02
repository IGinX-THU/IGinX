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
package cn.edu.tsinghua.iginx.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;

import cn.edu.tsinghua.iginx.sql.statement.ChangePasswordStatement;
import cn.edu.tsinghua.iginx.sql.statement.CreateUserStatement;
import cn.edu.tsinghua.iginx.sql.statement.DropUserStatement;
import cn.edu.tsinghua.iginx.sql.statement.GrantUserStatement;
import cn.edu.tsinghua.iginx.sql.statement.ShowUserStatement;
import cn.edu.tsinghua.iginx.thrift.AuthType;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import org.junit.jupiter.api.Test;

public class UserStatementParseTest {
  @Test
  public void userGuideStatementsUseTheSameUserName() {
    checkStatements("root1", "root1", "password1", "password1");
  }

  @Test
  public void quotedNamesAndPasswordsAreDecodedConsistently() {
    checkStatements("`sql-user`", "sql-user", "`first-password`", "first-password");
  }

  private void checkStatements(String userSql, String user, String passwordSql, String password) {
    CreateUserStatement create =
        (CreateUserStatement)
            TestUtils.buildStatement(
                "CREATE USER " + userSql + " IDENTIFIED BY " + passwordSql + ";");
    assertEquals(user, create.getUsername());
    assertEquals(password, create.getPassword());
    GrantUserStatement grant =
        (GrantUserStatement) TestUtils.buildStatement("GRANT WRITE, READ TO USER " + userSql + ";");
    assertEquals(create.getUsername(), grant.getUsername());
    assertEquals(new HashSet<>(Arrays.asList(AuthType.Write, AuthType.Read)), grant.getAuthTypes());
    ChangePasswordStatement change =
        (ChangePasswordStatement)
            TestUtils.buildStatement(
                "ALTER USER " + userSql + " IDENTIFIED BY " + passwordSql + ";");
    assertEquals(user, change.getUsername());
    assertEquals(password, change.getPassword());
    DropUserStatement drop =
        (DropUserStatement) TestUtils.buildStatement("DROP USER " + userSql + ";");
    assertEquals(user, drop.getUsername());
    ShowUserStatement show =
        (ShowUserStatement) TestUtils.buildStatement("SHOW USER root, " + userSql + ";");
    assertEquals(Arrays.asList("root", user), show.getUsers());
    ShowUserStatement all = (ShowUserStatement) TestUtils.buildStatement("SHOW USER;");
    assertEquals(Collections.emptyList(), all.getUsers());
  }
}
