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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.engine.StatementBuilder;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.SqlParser.SelectContext;
import org.antlr.v4.runtime.tree.Trees;
import org.junit.jupiter.api.Test;

public class CommaSourcesTest {

  private static boolean aligned(String sql, int select) {
    return CommaSources.alignedByKey(
        (SelectContext)
            Trees.findAllRuleNodes(StatementBuilder.parse(sql + ";"), SqlParser.RULE_select)
                .toArray()[select]);
  }

  private static void aligned(String... queries) {
    for (String sql : queries) assertTrue(aligned(sql, 0), sql);
  }

  private static void product(String... queries) {
    for (String sql : queries) assertFalse(aligned(sql, 0), sql);
  }

  @Test
  public void sourcesWithRowKeysAreAligned() {
    aligned(
        "SELECT * FROM n, m",
        "SELECT * FROM n AS a, n AS b, root.x",
        "SELECT n.v + m.v FROM n, m",
        "SELECT KEY, sum(n.v) FROM n, m GROUP BY KEY",
        "SELECT max(n.v), max(m.v) FROM n, m",
        "SELECT * FROM n, m JOIN k USING KEY",
        "SELECT * FROM n LEFT JOIN k USING (KEY, v), m",
        "SELECT * FROM n, (SELECT v AS x FROM m WHERE m.v > 1 ORDER BY m.v LIMIT 3)",
        "SELECT * FROM n, (SELECT v * 2 AS x FROM m) AS t",
        "SELECT * FROM n, (SELECT avg(v) FROM m OVER WINDOW (SIZE 10 IN [0, 100))) AS t",
        "SELECT * FROM n, (SELECT * FROM a, b) AS t",
        "SELECT * FROM n, (SELECT a.v FROM a JOIN b USING KEY) AS t");
  }

  @Test
  public void aSourceWithoutRowKeyMakesEveryCommaAProduct() {
    product(
        "SELECT * FROM n CROSS JOIN m",
        "SELECT * FROM n, m CROSS JOIN k",
        "SELECT * FROM n JOIN m ON n.v = m.v, k",
        "SELECT * FROM n, m, (SELECT max(v) AS x FROM k)",
        "SELECT * FROM (SELECT max(v) AS x FROM k), n, m",
        "SELECT * FROM n, (SELECT v FROM m GROUP BY v)",
        "SELECT * FROM n, (SELECT DISTINCT v FROM m)",
        "SELECT * FROM n, (SELECT v FROM m UNION ALL SELECT v FROM k)",
        "SELECT * FROM n, (SELECT first(v) FROM m)",
        "SELECT * FROM n, (SELECT a.v FROM a CROSS JOIN b) AS t",
        "SELECT * FROM n, (SELECT a.v FROM a, b WHERE a.v = b.v) AS t",
        "SELECT * FROM n, (SHOW COLUMNS)");
  }

  @Test
  public void conditionsOnOneSourceOnlyFilterAlignedRows() {
    aligned(
        "SELECT * FROM n, m WHERE n.v > 1",
        "SELECT * FROM n, m WHERE n.v > n.w AND (m.v < 2 OR n.w = 3)",
        "SELECT * FROM n, m WHERE NOT (n.v = 1 OR m.v = 1)",
        "SELECT * FROM n, m WHERE KEY < 10 AND KEY > n.v",
        "SELECT * FROM n, m WHERE n.v IN (SELECT v FROM k)",
        "SELECT * FROM n, m WHERE n.v IN (SELECT n.v FROM n JOIN m ON n.v = m.v)",
        "SELECT * FROM n, m WHERE EXISTS (SELECT v FROM k WHERE k.v = n.v)",
        "SELECT (SELECT max(k.v) FROM k WHERE k.v < n.v) FROM n, m");
  }

  @Test
  public void aQueryThatRelatesItsSourcesIsAJoin() {
    product(
        "SELECT * FROM n, m WHERE n.v = m.v",
        "SELECT * FROM n AS a, m AS b WHERE a.w > 1 AND (a.v < 3 OR a.v = b.v)",
        "SELECT * FROM n, m, k WHERE NOT (n.v = m.v)",
        "SELECT * FROM n, m WHERE NOT NOT (n.v = m.v)",
        "SELECT * FROM n, m WHERE n.v + m.v > 3",
        "SELECT * FROM n, (SELECT v AS x FROM m) WHERE n.v = x",
        "SELECT * FROM n, (SELECT v FROM m) WHERE n.v = m.v",
        "SELECT * FROM n, m WHERE n.v > (SELECT max(k.v) FROM k WHERE k.w = m.v)",
        "SELECT * FROM n, m WHERE EXISTS (SELECT v FROM k WHERE k.v = n.v AND k.w = m.w)",
        "SELECT (SELECT max(k.v) FROM k WHERE k.v = n.v AND k.w = m.w) FROM n, m",
        "SELECT * FROM n, (SELECT v FROM m WHERE m.v < n.v)");
  }

  @Test
  public void referencesToAnEnclosingQueryRelateSourcesToo() {
    String correlated = "SELECT * FROM o WHERE EXISTS (SELECT * FROM n, m WHERE ";
    assertFalse(aligned(correlated + "n.v = o.v AND m.v = o.v)", 1));
    assertTrue(aligned(correlated + "n.v = 1 AND m.v = 1)", 1));
    String lateral =
        "SELECT * FROM a, (SELECT * FROM (SELECT v FROM b WHERE b.v < a.v), (SELECT w FROM c))";
    assertFalse(aligned(lateral, 0));
    assertFalse(aligned(lateral, 1));
  }

  @Test
  public void innerNamesDoNotReferToOuterSources() {
    aligned(
        // n.v is a column of p here
        "SELECT * FROM n, m WHERE m.v IN (SELECT n.v FROM p)",
        "SELECT * FROM n, (SELECT n.v FROM p)",
        // the inner n hides the outer one
        "SELECT * FROM n, m WHERE m.v IN (SELECT v FROM n WHERE n.v > 1)");
  }

  @Test
  public void onlyEarlierDefinitionsHideAPath() {
    String keyless = "WITH m AS (SELECT max(v) AS v FROM m)";
    assertFalse(aligned(keyless + " SELECT * FROM n, m", 1));
    assertTrue(aligned("WITH m AS (SELECT v FROM m) SELECT * FROM n, m", 1));
    assertTrue(
        aligned("WITH t AS (SELECT * FROM n, u), u AS (SELECT max(v) FROM m) SELECT * FROM t", 0));
    assertFalse(
        aligned("INSERT INTO t (KEY, a, b) VALUES (" + keyless + " SELECT * FROM n, m)", 1));
  }
}
