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

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.shared.operator.JoinLogicalSchema;
import cn.edu.tsinghua.iginx.engine.shared.operator.JoinLogicalSchema.Origin;
import cn.edu.tsinghua.iginx.sql.statement.select.UnarySelectStatement;
import java.util.Arrays;
import java.util.Collections;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.junit.Test;

public class JoinLogicalSchemaTest {
  private static UnarySelectStatement parse(String sql) {
    SqlLexer lexer = new SqlLexer(CharStreams.fromString(sql));
    lexer.removeErrorListeners();
    lexer.addErrorListener(SQLParseError.INSTANCE);
    SqlParser parser = new SqlParser(new CommonTokenStream(lexer));
    parser.removeErrorListeners();
    parser.addErrorListener(SQLParseError.INSTANCE);
    return (UnarySelectStatement) new IginXSqlVisitor().visit(parser.sqlStatement());
  }

  @Test
  public void bothSourcesAreScannedEvenWhenProjectionOmitsOneOrBothJoinKeys() {
    for (String sql :
        Arrays.asList(
            "SELECT v, a.x, b.y FROM a FULL JOIN b USING v;",
            "SELECT a.x, b.y FROM a NATURAL JOIN b;",
            "SELECT a.x FROM a CROSS JOIN b;",
            "SELECT a.v FROM a JOIN b USING KEY;",
            "SELECT a.x FROM a JOIN b ON 1 = 1;")) {
      UnarySelectStatement statement = parse(sql);
      assertTrue(sql, statement.getPathSet().containsAll(Arrays.asList("a.*", "b.*")));
      JoinLogicalSchema schema = statement.getJoinLogicalSchema(1);
      assertTrue(schema.isLeftPath());
      assertTrue(schema.isRightPath());
    }
    assertEquals(Collections.singleton("a.x"), parse("SELECT x FROM a;").getPathSet());
  }

  @Test
  public void scansUseStorageNamesAndIncludeLaterPredicates() {
    UnarySelectStatement query =
        parse(
            "SELECT t.x, g.y FROM a t JOIN b ON t.v = b.v JOIN g ON t.id = g.id "
                + "WHERE b.z > 0 ORDER BY t.p;");
    JoinLogicalSchema first = query.getJoinLogicalSchema(1);
    assertEquals(Arrays.asList("a.id", "a.p", "a.v", "a.x"), first.getInputScan(true).paths);
    assertEquals(Arrays.asList("b.v", "b.z"), first.getInputScan(false).paths);
    assertEquals(
        Arrays.asList("g.id", "g.y"), query.getJoinLogicalSchema(2).getInputScan(false).paths);
  }

  @Test
  public void onlyMandatoryEqualitiesPermitPruningNonPreservedInputs() {
    String sql = "SELECT a.x FROM a %s JOIN b ON b.v = a.v";
    for (String type : Arrays.asList("INNER", "LEFT", "RIGHT", "FULL")) {
      JoinLogicalSchema schema = parse(String.format(sql, type) + ";").getJoinLogicalSchema(1);
      assertEquals(
          type, type.equals("INNER") || type.equals("RIGHT"), schema.getInputScan(true).isNarrow());
      assertEquals(
          type, type.equals("INNER") || type.equals("LEFT"), schema.getInputScan(false).isNarrow());
    }
    for (String query :
        Arrays.asList(
            String.format(sql, "INNER") + " OR a.x = 1;",
            String.format(sql, "INNER") + " NATURAL JOIN g;",
            String.format(sql, "INNER") + " JOIN g USING v;",
            "SELECT a.x FROM a JOIN b ON a.v = a.x;",
            "SELECT COUNT(*) FROM a JOIN b ON a.v = b.v;",
            "SELECT * FROM a JOIN b ON a.v = b.v;")) {
      JoinLogicalSchema schema = parse(query).getJoinLogicalSchema(1);
      assertFalse(query, schema.getInputScan(true).isNarrow());
      assertFalse(query, schema.getInputScan(false).isNarrow());
    }
  }

  @Test
  public void mergedAndDeferredNamesAreScopedToTheirJoin() {
    UnarySelectStatement statement = parse("SELECT * FROM a JOIN b USING v WHERE v = 30;");
    statement.initFreeVariables();
    assertTrue(statement.getFreeVariables().isEmpty());
    assertFalse(statement.hasAttribute("v", 1));
    assertEquals(Origin.MERGED, statement.getJoinLogicalSchema(1).originOf("v"));
    assertTrue(statement.isFreeVariable("missing"));

    statement = parse("SELECT v FROM a NATURAL FULL JOIN b WHERE v = 30;");
    statement.initFreeVariables();
    assertTrue(statement.getFreeVariables().isEmpty());
    JoinLogicalSchema schema = statement.getJoinLogicalSchema(1);
    assertEquals(Origin.DEFERRED, schema.originOf("v"));
    assertEquals(Collections.singleton("v"), schema.getDeferredColumns());
    assertTrue(statement.isFreeVariable("unknown.v"));
  }

  @Test
  public void wildcardScanAndSelectStarDoNotRequestOriginals() {
    UnarySelectStatement statement =
        parse("SELECT * FROM a AS t1 FULL JOIN b AS t2 USING v ORDER BY t1.v;");
    JoinLogicalSchema schema = statement.getJoinLogicalSchema(1);
    assertTrue(statement.getPathSet().containsAll(Arrays.asList("a.*", "b.*")));
    assertTrue(schema.needsOriginal("t1.v"));
    assertFalse(schema.needsOriginal("t2.v"));
    assertFalse(schema.needsOriginal("a.v"));
    assertEquals(Origin.LEFT, schema.originOf("t1.v"));
    assertEquals(Origin.UNKNOWN, schema.originOf("a.v"));
    assertEquals(Origin.DOWNGRADED_KEY, schema.originOf("t1.key"));
  }

  @Test
  public void qualifiedStarAndWhereRequestOnlyTheirRespectiveOriginals() {
    JoinLogicalSchema schema =
        parse("SELECT a.* FROM a FULL JOIN b USING v WHERE b.v = 30;").getJoinLogicalSchema(1);
    assertTrue(schema.needsOriginal("a.v"));
    assertTrue(schema.needsOriginal("b.v"));
    assertFalse(schema.needsOriginal("b.x"));
  }

  @Test
  public void aLaterOnCanReadAnOriginalWithoutPromotingTheIntermediateToAPath() {
    UnarySelectStatement statement = parse("SELECT * FROM a JOIN b USING v JOIN g ON b.v = g.v;");
    JoinLogicalSchema first = statement.getJoinLogicalSchema(1);
    JoinLogicalSchema second = statement.getJoinLogicalSchema(2);
    assertTrue(first.needsOriginal("b.v"));
    assertFalse(first.needsOriginal("a.v"));
    assertFalse(second.needsOriginal("b.v"));
    assertTrue(second.getOnPaths().containsAll(Arrays.asList("b.v", "g.v")));
    assertFalse(second.isLeftPath());
    assertTrue(second.isRightPath());
    assertEquals(Origin.MERGED, second.originOf("v"));
    assertEquals(Origin.LEFT, second.originOf("a.x"));
    assertEquals("v", second.getLeftRelativePath("v"));
    assertEquals("y", second.getLeftRelativePath("b.y"));
    assertEquals("v", second.getLeftRelativePath("a.v"));
    assertEquals("v", second.getLeftRelativePath("b.v"));
  }

  @Test
  public void sharedKeyIsDemotedWithoutAcquiringTheLastSourcePrefix() {
    UnarySelectStatement statement =
        parse("SELECT * FROM a LEFT JOIN b USING KEY JOIN g ON a.v = g.v;");
    JoinLogicalSchema second = statement.getJoinLogicalSchema(2);
    assertTrue(second.hasAttribute("key"));
    assertEquals(Origin.DOWNGRADED_KEY, second.originOf("key"));
    assertEquals(Origin.DOWNGRADED_KEY, second.originOf("g.key"));
    assertEquals(Origin.LEFT, second.originOf("b.key"));
  }

  @Test
  public void anonymousSharedKeyIsAvailableToTheOuterFilterOnlyWhenRetained() {
    String sql =
        "SELECT * FROM (SELECT * FROM a JOIN b USING KEY) JOIN g ON b.v = g.v WHERE `key` = 2;";
    UnarySelectStatement query = parse(sql);
    query.initFreeVariables();
    assertTrue(query.getFreeVariables().isEmpty());
    assertEquals(Origin.DOWNGRADED_KEY, query.getJoinLogicalSchema(1).originOf("key"));
    assertEquals(
        Origin.UNKNOWN,
        parse(sql.replace("SELECT * FROM a", "SELECT DISTINCT a.v FROM a"))
            .getJoinLogicalSchema(1)
            .originOf("key"));
    assertEquals(
        Origin.UNKNOWN,
        parse(sql.replace("SELECT * FROM a JOIN b USING KEY", "SELECT v FROM a GROUP BY v"))
            .getJoinLogicalSchema(1)
            .originOf("key"));
  }

  @Test
  public void anonymousProjectionPreservesOnlyTheActualKeyOfItsInput() {
    String sql = "SELECT * FROM (SELECT * FROM %s) JOIN g ON a.v = g.v;";
    JoinLogicalSchema single = parse(String.format(sql, "a")).getJoinLogicalSchema(1);
    assertEquals(Origin.DOWNGRADED_KEY, single.originOf("a.key"));
    assertFalse(single.hasAttribute("key"));

    JoinLogicalSchema shared =
        parse(String.format(sql, "(SELECT * FROM a JOIN b USING KEY)")).getJoinLogicalSchema(1);
    assertEquals(Origin.DOWNGRADED_KEY, shared.originOf("key"));
    assertTrue(shared.hasAttribute("key"));

    JoinLogicalSchema unkeyed =
        parse(String.format(sql, "(SELECT * FROM a JOIN b ON a.v = b.v)")).getJoinLogicalSchema(1);
    assertFalse(unkeyed.hasAttribute("key"));
  }

  @Test
  public void naturalJoinDoesNotValidateOutputNamesAsInputs() {
    JoinLogicalSchema schema =
        parse("SELECT a.v AS my_alias FROM a NATURAL JOIN b ORDER BY my_alias;")
            .getJoinLogicalSchema(1);
    assertTrue(schema.needsOriginal("a.v"));
    assertTrue(schema.getDeferredColumns().isEmpty());
    schema =
        parse("SELECT a.v AS my_alias FROM a NATURAL JOIN b WHERE my_alias > 0;")
            .getJoinLogicalSchema(1);
    assertEquals(Collections.singleton("my_alias"), schema.getDeferredColumns());
  }

  @Test
  public void derivedInputsAreNotMissingPathsAndStripAtMostOnePrefix() {
    JoinLogicalSchema schema =
        parse("SELECT * FROM (SELECT * FROM a) AS s1 JOIN b USING v;").getJoinLogicalSchema(1);
    assertFalse(schema.isLeftPath());
    assertEquals("a.v", schema.getLeftRelativePath("s1.a.v"));
    assertEquals("v", schema.getLeftRelativePath("s1.v"));
    assertEquals(Origin.LEFT, schema.originOf("s1.a.v"));
    assertEquals(Origin.UNKNOWN, schema.originOf("a.v"));
    schema =
        parse("SELECT * FROM (SELECT * FROM a) JOIN (SELECT * FROM b) USING v;")
            .getJoinLogicalSchema(1);
    assertEquals("v", schema.getLeftRelativePath("a.v"));
    assertFalse(schema.isLeftPath());
    assertFalse(schema.isRightPath());
    schema =
        parse("SELECT * FROM (SELECT v AS v FROM a GROUP BY v) JOIN b USING v;")
            .getJoinLogicalSchema(1);
    assertFalse(schema.isLeftPath());
    assertEquals("v", schema.getLeftRelativePath("v"));
    assertEquals("a.v", schema.getLeftRelativePath("a.v"));
    schema =
        parse("WITH t(v,x) AS (SELECT v,x FROM a) SELECT * FROM t JOIN b USING v;")
            .getJoinLogicalSchema(1);
    assertFalse(schema.isLeftPath());
    assertEquals("v", schema.getLeftRelativePath("t.v"));
  }
}
