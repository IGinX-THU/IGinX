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
package cn.edu.tsinghua.iginx.sql.key;

import static org.junit.Assert.assertEquals;

import cn.edu.tsinghua.iginx.engine.StatementBuilder;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.Trees;
import org.junit.Test;

public class KeyBindingTest {

  private static void requiresBinding(boolean expected, String... queries) {
    for (String sql : queries) {
      ParseTree select =
          Trees.findAllRuleNodes(
                  StatementBuilder.parse(sql + ";"),
                  sql.startsWith("INSERT")
                      ? SqlParser.RULE_insertValuesSpec
                      : SqlParser.RULE_statement)
              .iterator()
              .next();
      assertEquals(sql, expected, KeyBinding.requiresBinding(select));
    }
  }

  @Test
  public void simpleBoundsOnAStoredPathAreOrdinaryAnywhereInAQuery() {
    requiresBinding(
        false,
        "SELECT v FROM n WHERE KEY < 0 OR KEY == 0 OR KEY > 0",
        "SELECT v FROM n WHERE v > 1 AND (KEY <= -1 OR (w = 2 AND KEY >= 10))",
        "SELECT count(*) FROM (SELECT * FROM * WHERE key < 1000) GROUP BY n.v",
        "SELECT * FROM (SELECT v FROM (SELECT v, w FROM n) WHERE key > 1) AS p JOIN m ON p.n.v = m.v",
        "SELECT v FROM n WHERE key < 3 UNION SELECT v FROM m WHERE key >= 3",
        "WITH p(a) AS (SELECT v FROM n WHERE key < 100) SELECT * FROM p AS x, p AS y WHERE x.a = y.a",
        "SELECT v FROM n WHERE EXISTS (SELECT * FROM m WHERE key = 1)",
        "SELECT v FROM n WHERE v NOT IN (SELECT v FROM m WHERE key = 1)",
        "SELECT v FROM n WHERE v > ALL (SELECT v FROM m WHERE key < 10 AND v > 2)");
  }

  @Test
  public void derivedTablesAndCtesPassTheRowKeyOfTheirPathThrough() {
    requiresBinding(
        false,
        "SELECT * FROM (SELECT v FROM n) AS p WHERE key < 3 ORDER BY KEY DESC",
        "WITH p AS (SELECT v FROM n WHERE v > 1) SELECT * FROM p WHERE key < 3",
        "WITH r AS (SELECT v FROM n), p(a) AS (SELECT * FROM r) SELECT * FROM p ORDER BY KEY");
    requiresBinding(
        true,
        "SELECT * FROM (SELECT max(v) AS v FROM n) AS p WHERE key < 3",
        "SELECT * FROM (SELECT DISTINCT v FROM n) AS p ORDER BY KEY",
        "WITH p AS (SELECT max(v) AS v FROM n) SELECT * FROM p WHERE key < 3",
        "WITH p AS (SELECT n.v FROM n JOIN m ON n.v = m.v) SELECT * FROM p ORDER BY KEY",
        "WITH p AS (SELECT v, w AS KEY FROM n) SELECT * FROM p WHERE key < 3");
  }

  @Test
  public void boundsInACorrelatedSubqueryAreBound() {
    requiresBinding(
        true,
        "SELECT v FROM n WHERE EXISTS (SELECT * FROM m WHERE key = 1 AND m.v = n.v)",
        "SELECT v FROM n WHERE w > (SELECT avg(w) FROM m WHERE m.v = n.v AND key < 10)",
        "SELECT v FROM n WHERE EXISTS (SELECT * FROM (SELECT * FROM m WHERE key < 9) WHERE m.v = n.v)");
  }

  @Test
  public void otherUsesOfTheRowKeyAreBound() {
    requiresBinding(
        true,
        "SELECT KEY, v FROM n",
        "SELECT v FROM n WHERE KEY != 1",
        "SELECT v FROM n WHERE KEY < v",
        "SELECT v FROM n WHERE NOT (KEY < 3)",
        "SELECT v FROM n WHERE v > 1 AND !(KEY < 3 OR w = 1)",
        "SELECT * FROM n JOIN m USING KEY",
        "SELECT * FROM n JOIN m ON n.v = m.v WHERE KEY < 3",
        "SELECT v FROM (SELECT v FROM n WHERE key < 3) WHERE `key` = 1",
        "SELECT VALUE2META(SELECT 'KEY' FROM m WHERE KEY = 2) FROM n",
        "INSERT INTO t (KEY, a) VALUES (SELECT v FROM n WHERE key < 3)");
  }
}
