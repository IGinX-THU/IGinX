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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.statement.frompart.join.JoinCondition;
import cn.edu.tsinghua.iginx.sql.statement.frompart.join.JoinType;
import cn.edu.tsinghua.iginx.sql.statement.select.UnarySelectStatement;
import java.util.Arrays;
import java.util.Collections;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.misc.ParseCancellationException;
import org.junit.Test;

public class JoinParserValidationTest {

  private UnarySelectStatement parse(String sql) {
    // Use the same fail-fast listeners as StatementBuilder, not ANTLR's default recovery.
    SqlLexer lexer = new SqlLexer(CharStreams.fromString(sql));
    lexer.removeErrorListeners();
    lexer.addErrorListener(SQLParseError.INSTANCE);
    SqlParser parser = new SqlParser(new CommonTokenStream(lexer));
    parser.removeErrorListeners();
    parser.addErrorListener(SQLParseError.INSTANCE);
    return (UnarySelectStatement) new IginXSqlVisitor().visit(parser.sqlStatement());
  }

  private JoinCondition join(String from) {
    UnarySelectStatement statement = parse("SELECT * FROM " + from + ";");
    assertEquals(2, statement.getFromParts().size());
    return statement.getFromPart(1).getJoinCondition();
  }

  @Test
  public void naturalJoinTypes() {
    assertTrue(JoinType.isNaturalJoin(JoinType.FullNaturalJoin));
    JoinCondition full = new JoinCondition(JoinType.FullNaturalJoin, null);
    assertEquals(full, join("a NATURAL FULL JOIN b"));
    assertEquals(full, join("a NATURAL FULL OUTER JOIN b"));
    assertEquals(JoinType.InnerNaturalJoin, join("a NATURAL JOIN b").getJoinType());
    assertEquals(JoinType.LeftNaturalJoin, join("a NATURAL LEFT OUTER JOIN b").getJoinType());
    assertEquals(JoinType.RightNaturalJoin, join("a NATURAL RIGHT JOIN b").getJoinType());
    assertEquals(JoinType.FullOuterJoin, join("a FULL JOIN b").getJoinType());
  }

  @Test
  public void usingPreservesColumnOrderAndRelativePaths() {
    JoinCondition expected =
        new JoinCondition(JoinType.InnerJoin, null, Arrays.asList("x", "v", "p.z"));
    assertEquals(expected, join("a JOIN b USING x, v, p.z"));
    assertEquals(expected, join("a JOIN b USING (x, v, p.z)"));
    assertEquals(join("a LEFT JOIN b USING v"), join("a LEFT JOIN b USING (v)"));
  }

  @Test
  public void usingDistinguishesSystemKeyFromQuotedColumn() {
    JoinCondition systemKey =
        new JoinCondition(JoinType.InnerJoin, null, Collections.emptyList(), true);
    assertEquals(systemKey, join("a JOIN b USING KEY"));
    assertEquals(systemKey, join("a JOIN b USING (key)"));
    JoinCondition column =
        new JoinCondition(JoinType.InnerJoin, null, Collections.singletonList("key"));
    assertEquals(column, join("a JOIN b USING `key`"));
    assertEquals(column, join("a JOIN b USING (`key`)"));
    assertEquals(Arrays.asList("v", "key"), join("a JOIN b USING (v, `key`)").getJoinColumns());
  }

  @Test
  public void naturalAndCrossJoinRejectExplicitConditions() {
    for (String type :
        Arrays.asList("NATURAL", "NATURAL LEFT", "NATURAL RIGHT", "NATURAL FULL OUTER", "CROSS")) {
      for (String condition : Arrays.asList("ON a.v = b.v", "USING v", "USING KEY", "USING (v)")) {
        String from = "a " + type + " JOIN b " + condition;
        if (type.equals("CROSS")) {
          assertThrows(from, ParseCancellationException.class, () -> join(from));
        } else {
          assertThrows(from, SQLParserException.class, () -> join(from));
        }
      }
    }
  }

  @Test
  public void usingRejectsMissingColumnsAndUnbalancedParentheses() {
    for (String list : Arrays.asList("()", "(v,)", "(v", "v)")) {
      assertThrows(list, ParseCancellationException.class, () -> join("a JOIN b USING " + list));
    }
  }

  @Test
  public void usingRejectsDuplicateColumnsAfterDecodingIdentifiers() {
    for (String list : Arrays.asList("v,v", "(v, x, `v`)", "(p.v, `p`.v)")) {
      assertThrows(list, SQLParserException.class, () -> join("a JOIN b USING " + list));
    }
  }

  @Test
  public void repeatedUsingColumnInDifferentJoinsIsAllowed() {
    UnarySelectStatement statement = parse("SELECT * FROM a JOIN b USING v JOIN c USING (v);");
    assertEquals(3, statement.getFromParts().size());
    assertEquals(
        statement.getFromPart(1).getJoinCondition(), statement.getFromPart(2).getJoinCondition());
  }

  @Test
  public void fromRejectsRepeatedVisiblePrefixes() {
    for (String from :
        Arrays.asList(
            "a INNER JOIN a ON a.v = a.v",
            "a, `a`",
            "p.a JOIN p.b JOIN p.a",
            "a AS t CROSS JOIN b AS `t`",
            "a NATURAL JOIN b AS a",
            "a JOIN (SELECT * FROM b) AS a")) {
      assertThrows(from, SQLParserException.class, () -> parse("SELECT * FROM " + from + ";"));
    }
    assertThrows(
        SQLParserException.class,
        () -> parse("WITH t AS (SELECT * FROM a) SELECT * FROM t JOIN t;"));
  }

  @Test
  public void distinctAliasesAndNestedScopesAreAllowed() {
    assertEquals(JoinType.InnerJoin, join("a AS t1 JOIN a AS t2 ON t1.v = t2.v").getJoinType());
    assertEquals(JoinType.InnerJoin, join("a JOIN a AS t USING v").getJoinType());
    assertTrue(join("a, (SELECT * FROM a) AS t").isJoinByKey());
    assertEquals(JoinType.CrossJoin, join("p.a CROSS JOIN p.b").getJoinType());
    assertEquals(JoinType.CrossJoin, join("(SELECT 1) CROSS JOIN (SELECT 2)").getJoinType());
  }
}
