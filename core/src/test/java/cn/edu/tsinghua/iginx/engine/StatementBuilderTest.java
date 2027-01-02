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
package cn.edu.tsinghua.iginx.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.sql.SQLParseError;
import cn.edu.tsinghua.iginx.sql.SqlLexer;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import java.util.Arrays;
import java.util.List;
import org.antlr.v4.runtime.BailErrorStrategy;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.atn.DecisionInfo;
import org.antlr.v4.runtime.atn.PredictionMode;
import org.antlr.v4.runtime.misc.ParseCancellationException;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.Trees;
import org.junit.jupiter.api.Test;

public class StatementBuilderTest {

  private static final List<String> CASE_WHEN_SQLS =
      Arrays.asList(
          "SELECT CASE WHEN a > 100 THEN 1 ELSE 0 END FROM t;",
          "SELECT SUM(CASE WHEN a = 'x' OR a = 'y' THEN 1 ELSE 0 END) AS cnt FROM t GROUP BY b;",
          "SELECT 100.00 * SUM(CASE WHEN a LIKE 'P.*' THEN b * (1 - c) ELSE 0.0 END) / SUM(b) FROM t;",
          "SELECT CASE a WHEN 1 THEN 'one' WHEN 0 THEN 'zero' ELSE 'other' END AS r FROM t;",
          "SELECT CASE WHEN when > 1 THEN 2 END FROM t;",
          "SELECT CASE case WHEN 1 THEN 2 ELSE 3 END FROM t;");

  private static final List<String> OTHER_VALID_SQLS =
      Arrays.asList(
          // every alternative of the predicate rule
          "SELECT a FROM t WHERE key >= 10 AND key < 20 AND 5 < a AND a = b AND a + 1 > b * 2;",
          "SELECT a FROM t WHERE a IN (1, 2, 3) OR b NOT IN ('x', 'y') OR a LIKE '^s.*';",
          "SELECT a FROM t WHERE !(a > 1 AND (b < 2 OR (c = 3))) AND ((a + 1)) > 2;",
          "SELECT a FROM t WHERE EXISTS (SELECT b FROM s) AND a IN (SELECT b FROM s WHERE b > 1);",
          "SELECT a FROM t WHERE a > ALL (SELECT b FROM s) AND (SELECT MAX(b) FROM s) > a;",
          "SELECT AVG(a) FROM t GROUP BY b, c HAVING AVG(a) > 3 AND MAX(b) < 2;",
          // keywords, including the udfType and jobStatus ones, used as names
          "SELECT case, when, end FROM t WHERE case = 1 AND when = 2;",
          "SELECT FROM t;", // column "from" with alias "t"
          "SELECT t.insert, t.options, t.udaf, t.transform, t.running, t.closed FROM t;",
          // common table expressions with and without ORDER BY ... LIMIT
          "WITH x AS (SELECT a FROM t) SELECT * FROM x;",
          "WITH x(m) AS (SELECT a FROM t ORDER BY a DESC LIMIT 3), y AS (SELECT b FROM s)"
              + " SELECT * FROM x, y ORDER BY m LIMIT 5 OFFSET 1;",
          // other statements
          "SELECT a FROM t JOIN s ON t.a = s.a LEFT JOIN u USING a WHERE t.a > 1 ORDER BY t.a, s.b;",
          "SELECT MAX(a) FROM t OVER WINDOW (SIZE 100 IN [0, 1000) SLIDE 50);",
          "(SELECT a FROM t) UNION ALL (SELECT b FROM s) ORDER BY a;",
          "INSERT INTO t (key, a, b) VALUES (1, 1.5, 'x'), (2020-01-01 00:00:00, -2, NULL);",
          "DELETE FROM t.a WHERE key > 1 AND key < 10;",
          "SHOW COLUMNS t.* LIMIT 10;");

  @Test
  public void parseReturnsTheSameTreeAsFullLL() {
    for (List<String> sqls : Arrays.asList(CASE_WHEN_SQLS, OTHER_VALID_SQLS)) {
      for (String sql : sqls) {
        assertEquals(toString(parseWithLL(sql)), toString(StatementBuilder.parse(sql)), sql);
      }
    }
  }

  @Test
  public void validSqlDoesNotNeedTheSlowStage() {
    for (List<String> sqls : Arrays.asList(CASE_WHEN_SQLS, OTHER_VALID_SQLS)) {
      for (String sql : sqls) {
        SqlParser parser = newParser(sql);
        parser.setErrorHandler(new BailErrorStrategy());
        parser.getInterpreter().setPredictionMode(PredictionMode.SLL);
        try {
          parser.sqlStatement();
        } catch (ParseCancellationException e) {
          throw new AssertionError("SLL prediction can not parse: " + sql, e);
        }
      }
    }
  }

  /** The parser has to look far ahead to find out that two alternatives accept the same input. */
  @Test
  public void conditionsAndColumnListsAreNotAmbiguous() {
    String sql =
        "SELECT a FROM t WHERE key > 1 AND 5 < a AND a = b AND a IN (1, 2) AND a NOT LIKE 'x'"
            + " AND a + 1 LIKE 'y' GROUP BY a, b + 1 ORDER BY a DESC, b + 1;";
    SqlParser parser = newParser(sql);
    parser.setProfile(true);
    parser.sqlStatement();
    for (DecisionInfo decision : parser.getParseInfo().getDecisionInfo()) {
      assertTrue(decision.ambiguities.isEmpty(), decision.toString());
    }
  }

  @Test
  public void lexicalErrorBehindACompleteStatementIsRejected() {
    for (String sql : Arrays.asList("SELECT a FROM t; '", "SELECT a FROM t; \"abc")) {
      assertSameError(sql);
    }
  }

  @Test
  public void syntaxErrorIsReportedAsByFullLL() {
    for (String sql :
        Arrays.asList(
            "SELECT a FROM t",
            "SELECT a FROM t WHERE a >;",
            "SELECT a FROM t WHERE (a > 1;",
            "SELECT CASE WHEN a > 1 THEN 2 FROM t;",
            "SELECT a FROM t; SELECT b FROM t;",
            "INSERT INTO t (key, a) VALUES (1, 'x;",
            "")) {
      assertSameError(sql);
    }
  }

  private static void assertSameError(String sql) {
    String expected =
        assertThrows(ParseCancellationException.class, () -> parseWithLL(sql), sql).getMessage();
    String actual =
        assertThrows(ParseCancellationException.class, () -> StatementBuilder.parse(sql), sql)
            .getMessage();
    assertEquals(expected, actual, sql);
  }

  private static ParseTree parseWithLL(String sql) {
    return newParser(sql).sqlStatement();
  }

  private static SqlParser newParser(String sql) {
    SqlLexer lexer = new SqlLexer(CharStreams.fromString(sql));
    lexer.removeErrorListeners();
    lexer.addErrorListener(SQLParseError.INSTANCE);
    SqlParser parser = new SqlParser(new CommonTokenStream(lexer));
    parser.removeErrorListeners();
    parser.addErrorListener(SQLParseError.INSTANCE);
    return parser;
  }

  private static String toString(ParseTree tree) {
    return Trees.toStringTree(tree, Arrays.asList(SqlParser.ruleNames));
  }
}
