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
import static org.junit.jupiter.api.Assertions.assertThrows;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.operator.Rename;
import cn.edu.tsinghua.iginx.engine.shared.source.EmptySource;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.statement.frompart.FromPart;
import cn.edu.tsinghua.iginx.sql.statement.select.UnarySelectStatement;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

public class SubQueryAliasTest {

  /** The names that the first source of the query gives to the listed columns of its subquery. */
  private static String names(String sql, String... columns) throws PhysicalException {
    UnarySelectStatement select = (UnarySelectStatement) TestUtils.buildStatement(sql + ";");
    FromPart part = select.getFromPart(0);
    List<Field> fields =
        Arrays.stream(columns)
            .map(name -> new Field(name, DataType.LONG))
            .collect(Collectors.toList());
    Rename rename =
        new Rename(
            EmptySource.EMPTY_SOURCE, part.getAliasList(), new ArrayList<>(), part.getReferences());
    return rename.rename(new Header(Field.KEY, fields)).getFields().stream()
        .map(Field::getName)
        .collect(Collectors.joining(" "));
  }

  @Test
  public void theAliasReplacesTheNameOfTheSource() throws PhysicalException {
    assertEquals("p.v p.w", names("SELECT * FROM (SELECT v, w FROM n) AS p", "n.v", "n.w"));
    assertEquals("p.v p.x.y", names("SELECT * FROM (SELECT * FROM n) AS p", "n.v", "n.x.y"));
    assertEquals("p.b.v", names("SELECT * FROM (SELECT b.v FROM a) AS p", "a.b.v"));
    assertEquals("p.b.v", names("SELECT * FROM (SELECT *.v FROM a) AS p", "a.b.v"));
    assertEquals("p.v", names("SELECT * FROM (SELECT v FROM a.b) AS p", "a.b.v"));
    assertEquals("p.v p.w", names("SELECT * FROM (SELECT n.v, m.w FROM n, m) AS p", "n.v", "m.w"));
    assertEquals("p.v p.w", names("SELECT * FROM (SELECT * FROM n, m) AS p", "n.v", "m.w"));
    assertEquals("q.v", names("SELECT * FROM (SELECT * FROM (SELECT v FROM n) AS p) AS q", "p.v"));
    assertEquals("q.v", names("SELECT * FROM (SELECT * FROM (SELECT v FROM n)) AS q", "n.v"));
    assertEquals("p.v", names("SELECT * FROM (SELECT v FROM n UNION SELECT w FROM m) AS p", "n.v"));
    // the longest name wins if one source is below another
    assertEquals("p.v", names("SELECT * FROM (SELECT n.b.v FROM n, n.b) AS p", "n.b.v"));
  }

  @Test
  public void otherNamesOnlyGetTheAliasInFront() throws PhysicalException {
    assertEquals("p.x", names("SELECT * FROM (SELECT v AS x FROM n) AS p", "x"));
    assertEquals("p.max(n.v)", names("SELECT * FROM (SELECT max(v) FROM n) AS p", "max(n.v)"));
    assertEquals("p.(n.v + 1)", names("SELECT * FROM (SELECT v + 1 FROM n) AS p", "n.v + 1"));
    // several sources match, and only their full names tell the columns apart
    assertEquals(
        "p.us.a.v p.us.b.v", names("SELECT * FROM (SELECT v FROM us.*) AS p", "us.a.v", "us.b.v"));
  }

  @Test
  public void anAliasThatTwoSourcesHaveGetsTheNameOfItsSource() throws PhysicalException {
    String query = "SELECT * FROM (SELECT v AS s, w AS x, u FROM n) %s";
    for (String join :
        new String[] {
          ", (SELECT v AS s FROM m)",
          "CROSS JOIN (SELECT * FROM (SELECT v AS s FROM m))",
          "CROSS JOIN m CROSS JOIN (SELECT max(v) AS s FROM m)",
          "CROSS JOIN (SELECT m.v AS s FROM m JOIN k ON m.v = k.v)",
          "JOIN m USING s"
        }) {
      assertEquals("n.s x n.u", names(String.format(query, join), "s", "x", "n.u"), join);
    }
    for (String join :
        new String[] {
          "",
          ", (SELECT v AS t FROM m)",
          ", (SELECT v AS s FROM m) AS s",
          "CROSS JOIN m",
          "JOIN m ON s = m.s",
          "CROSS JOIN m JOIN k USING s",
          "CROSS JOIN (SELECT s FROM (SELECT v AS s FROM m) AS p)"
        }) {
      UnarySelectStatement select =
          (UnarySelectStatement) TestUtils.buildStatement(String.format(query, join) + ";");
      assertEquals(Collections.emptyList(), select.getFromPart(0).getAliasList(), join);
    }
  }

  @Test
  public void anAliasMayBeWrittenWithItsSource() {
    String query = "SELECT n.s, max(n.s) FROM (SELECT v AS s FROM n)";
    for (String[] expected :
        new String[][] {
          {query, "s", "max(s)"},
          {query + " CROSS JOIN (SELECT v AS t FROM m)", "s", "max(s)"},
          {query + " CROSS JOIN (SELECT v AS s FROM m)", "n.s", "max(n.s)"},
          {query + " CROSS JOIN n", "n.s", "max(n.s)"}
        }) {
      UnarySelectStatement select =
          (UnarySelectStatement) TestUtils.buildStatement(expected[0] + " GROUP BY n.s;");
      assertEquals(
          Arrays.asList(expected[1], expected[2]),
          select.getExpressions().stream()
              .map(Expression::getColumnName)
              .collect(Collectors.toList()),
          expected[0]);
    }
  }

  @Test
  public void anAliasWithoutItsSourceIsAmbiguous() {
    String from = " FROM (SELECT v AS s FROM n) CROSS JOIN (SELECT v AS s FROM m)";
    for (String query :
        new String[] {
          "SELECT s" + from,
          "SELECT n.s" + from + " WHERE s > 1",
          "SELECT n.s" + from + " ORDER BY s",
          "SELECT max(n.s)" + from + " GROUP BY s",
          "SELECT *" + from.replace("CROSS JOIN", "JOIN") + " ON s = 1",
          "SELECT *" + from + " WHERE EXISTS (SELECT * FROM (SELECT v AS t FROM k) WHERE t = s)"
        }) {
      rejected(query, "Column 's' is ambiguous.");
    }
    rejected(
        "SELECT * FROM (SELECT v AS s FROM n), (SELECT w AS s FROM n)",
        "The select list has more than one column 'n.s'. Give them different names with AS.");
  }

  private static void rejected(String sql, String message) {
    Exception e =
        assertThrows(SQLParserException.class, () -> TestUtils.buildStatement(sql + ";"), sql);
    assertEquals(message, e.getMessage(), sql);
  }

  private static void rejectedByData(String sql, String message, String... columns) {
    Exception e = assertThrows(PhysicalException.class, () -> names(sql, columns), sql);
    assertEquals(message, e.getMessage(), sql);
  }

  private static String missing(String path, String alias, String instead) {
    return String.format(
        "Column '%s' does not exist. The alias '%s' replaces the name of the source, use '%s'"
            + " instead.",
        path, alias, instead);
  }

  @Test
  public void aReferenceThatNamesTheSourceIsReported() throws PhysicalException {
    String message = missing("p.n.v", "p", "p.v");
    for (String use :
        new String[] {
          "SELECT p.n.v FROM %s",
          "SELECT max(p.n.v) FROM %s",
          "SELECT p.v FROM %s WHERE p.n.v > 1",
          "SELECT p.v FROM %s WHERE p.n.v IN (1, 2)",
          "SELECT p.v FROM %s WHERE p.v + p.n.v > 1",
          "SELECT p.v FROM %s ORDER BY p.n.v",
          "SELECT p.v FROM %s JOIN m ON p.n.v = m.v"
        }) {
      rejected(String.format(use, "(SELECT v FROM n) AS p"), message);
    }
    rejected("WITH p AS (SELECT v FROM n) SELECT n.v FROM p", message);
    rejected(
        "WITH p AS (SELECT v FROM n) SELECT x.n.v FROM p AS x, p AS y",
        missing("x.n.v", "x", "x.v"));
    // a wildcard may select a column n.n.v, which then is p.n.v
    String wildcard = "SELECT p.n.v FROM (SELECT * FROM n) AS p";
    rejectedByData(wildcard, message, "n.v");
    assertEquals("p.n.v", names(wildcard, "n.n.v"));
    rejectedByData("SELECT p.n.* FROM (SELECT * FROM n) AS p", missing("p.n.*", "p", "p.*"), "n.v");
    // any other missing column has no values, as everywhere else
    assertEquals("p.v", names("SELECT p.x FROM (SELECT * FROM n) AS p", "n.v"));
  }

  @Test
  public void aReferenceToOneOfSeveralColumnsIsReported() throws PhysicalException {
    String message =
        "Column 'p.v' is ambiguous. Give the columns of the subquery different names with AS.";
    rejected("SELECT p.v FROM (SELECT n.v, m.v FROM n, m) AS p", message);
    rejected("SELECT p.w FROM (SELECT n.v, m.v, m.w FROM n, m) AS p WHERE p.v > 1", message);
    rejected("SELECT p.v FROM (SELECT w AS v, v FROM n) AS p", message);
    String wildcard = "SELECT p.w FROM (SELECT * FROM n, m) AS p WHERE p.v > 1";
    rejectedByData(wildcard, message, "n.v", "m.v", "m.w");
    assertEquals("p.v p.w", names(wildcard, "n.v", "m.w"));
    assertEquals("p.v p.v", names("SELECT * FROM (SELECT n.v, m.v FROM n, m) AS p", "n.v", "m.v"));
  }
}
