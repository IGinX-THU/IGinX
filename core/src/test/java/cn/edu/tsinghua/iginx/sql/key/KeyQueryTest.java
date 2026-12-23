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

import static cn.edu.tsinghua.iginx.thrift.ColumnRole.ROW_KEY;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.SOURCE_KEY;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.VALUE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import cn.edu.tsinghua.iginx.engine.StatementBuilder;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.sql.SQLParseError;
import cn.edu.tsinghua.iginx.sql.SqlLexer;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.TestUtils;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.thrift.ColumnRole;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.SnowFlakeUtils;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.misc.ParseCancellationException;
import org.junit.Test;

/** SELECT contract from the KEY design, sections 8.1–8.8, without a storage engine. */
public class KeyQueryTest {
  private static final String[] SPELLINGS = {
    "key", "keY", "kEy", "kEY", "Key", "KeY", "KEy", "KEY"
  };

  @Test
  public void queryPredictionPreservesKeyBindingAndOriginalErrors() {
    SnowFlakeUtils.init(0);
    RequestContext ctx =
        new RequestContext(1L, "SELECT `KEY`, KeY FROM a WHERE key IN (SELECT `keY` FROM b);");
    StatementBuilder.getInstance().buildFromSQL(ctx);
    assertTrue(ctx.getStatement() instanceof KeyQuery);

    for (String sql :
        Arrays.asList(
            "SELECT KEY FROM a WHERE KEY IN (SELECT v FROM b;",
            "SELECT KEY FROM a; SELECT `key` FROM b;",
            "SELECT KEY FROM a WHERE KEY > 1 AND < 3 AND v = \\'bad\\';",
            "WITH t AS (SELECT KEY FROM a) SELECT KEY FROM t WHERE KEY > ;")) {
      SqlLexer lexer = new SqlLexer(CharStreams.fromString(sql));
      lexer.removeErrorListeners();
      lexer.addErrorListener(SQLParseError.INSTANCE);
      SqlParser parser = new SqlParser(new CommonTokenStream(lexer));
      parser.removeErrorListeners();
      parser.addErrorListener(SQLParseError.INSTANCE);
      String expected =
          assertThrows(ParseCancellationException.class, parser::sqlStatement).getMessage();
      assertEquals(
          sql,
          expected,
          assertThrows(
                  ParseCancellationException.class,
                  () -> StatementBuilder.getInstance().buildFromSQL(new RequestContext(1L, sql)))
              .getMessage());
    }
  }

  private static Object[] row(Object... cells) {
    for (int i = 0; i < cells.length; i++) {
      if (cells[i] instanceof Integer) {
        cells[i] = ((Integer) cells[i]).longValue();
      }
    }
    return cells;
  }

  private static Table table(String path, String names, Object[]... data) {
    List<Field> fields = new ArrayList<>();
    for (String name : names.split(" ")) {
      fields.add(new Field(path + "." + name, DataType.LONG));
    }
    Header header = new Header(Field.KEY, fields);
    List<Row> rows = new ArrayList<>();
    for (Object[] record : data) {
      assertEquals(path, fields.size() + 1, record.length);
      rows.add(new Row(header, (Long) record[0], Arrays.copyOfRange(record, 1, record.length)));
    }
    return new Table(header, rows);
  }

  // A Table is a cursor. Each scan (including another reference to the same path) gets its own.
  private static Table scan(String path) {
    switch (path) {
      case "numeric":
        return table(path, "1 7", row(1, 100, 200), row(2, 300, 400));
      case "a":
        return table(
            path,
            "key KEY KeY v g",
            row(1, 4, 41, 401, 10, 1),
            row(2, 7, 42, 402, 10, 1),
            row(4, 1, 44, 404, 20, 2),
            row(7, 2, 47, 407, 10, 2));
      case "b":
        return table(
            path, "key p g", row(2, 1, 1, 1), row(4, 4, 7, 9), row(6, 7, 7, 2), row(8, 8, 9, 2));
      case "plain":
        return table(path, "v", row(1, 10), row(2, 10), row(4, 20), row(7, 10));
      case "us.d1":
        return table(path, "s1 s2", row(0, 0, 1), row(1, 1, 2));
      case "test.a":
        return table(path, "b", row(1, 31), row(2, 11));
      case "test.b":
        return table(path, "b", row(1, 21), row(2, 31), row(3, 41));
      case "sparse":
        return table(path, "x y", row(1, 10, null), row(2, 20, 30), row(3, null, 40));
      case "ka":
        return table(
            path,
            "key keY KEY KeY",
            row(1, 2, 3, 8, 12),
            row(2, 1, 6, 7, 11),
            row(3, 11, 1, 7, 14),
            row(4, 14, 6, 1, 15),
            row(5, 15, 13, 17, 1));
      case "kb":
        return table(
            path,
            "key keY KEY KeY",
            row(2, 2, 6, 7, 12),
            row(4, 11, 6, 8, 14),
            row(6, 4, 5, 3, 1),
            row(8, 20, 20, 20, 21));
      case "kn":
        return table(path, "keY KEY", row(1, null, 1), row(2, 1, null), row(3, 3, 2));
      case "kp.key":
        return table(path, "keY KEY", row(1, 31, 41));
      case "wide":
      case "shifted":
        return eightSpellings(path);
      case "big":
        return table(
            path,
            "v",
            row(Long.MIN_VALUE + 1, 1),
            row(0, 2),
            row(9007199254740992L, 3),
            row(9007199254740993L, 4),
            row(Long.MAX_VALUE - 1, 5));
      default:
        throw new AssertionError("Unexpected scan: " + path);
    }
  }

  // §8.8.8: every ordinary field contains exactly one 1, with a different shift on the right.
  private static Table eightSpellings(String path) {
    Object[][] data = new Object[9][9];
    for (int r = 1; r <= 9; r++) {
      data[r - 1][0] = (long) r;
      for (int i = 1; i <= 8; i++) {
        int source = path.equals("wide") ? r : 1 + (r + 2 * i - 1) % 9;
        data[r - 1][i] = source == i + 1 ? 1L : 100L * i + source;
      }
    }
    return table(path, String.join(" ", SPELLINGS), data);
  }

  private static Table query(String sql) throws Exception {
    SqlLexer lexer = new SqlLexer(CharStreams.fromString(sql + ";"));
    SqlParser parser = new SqlParser(new CommonTokenStream(lexer));
    SqlParser.StatementContext statement = parser.sqlStatement().statement();
    assertEquals(sql, 0, parser.getNumberOfSyntaxErrors());
    assertTrue(sql, statement instanceof SqlParser.SelectStatementContext);
    KeyQuery query = KeyQuery.compile((SqlParser.SelectStatementContext) statement);
    return query.execute((path, tagFilter) -> scan(path));
  }

  // K: independent key. S:name: nullable source key. Bare labels (even "key"): ordinary fields.
  private static List<List<Object>> result(String sql, String layout) throws Exception {
    Table table;
    try {
      table = query(sql);
    } catch (Exception e) {
      throw new AssertionError(sql, e);
    }
    Header header = table.getHeader();
    List<ColumnRole> roles = new ArrayList<>();
    List<Field> fields = new ArrayList<>();
    for (String label : layout.split(" ")) {
      if (label.equals("K")) {
        roles.add(ROW_KEY);
      } else {
        boolean source = label.startsWith("S:");
        roles.add(source ? SOURCE_KEY : VALUE);
        String[] parts = (source ? label.substring(2) : label).split(":");
        DataType type = parts.length == 1 ? DataType.LONG : DataType.valueOf(parts[1]);
        fields.add(source ? Field.sourceKey("").renamed(parts[0]) : new Field(parts[0], type));
      }
    }
    assertEquals(sql, roles, header.getColumnRoles());
    assertEquals(sql, roles.contains(ROW_KEY), header.hasKey());
    assertEquals(sql, header.hasKey() ? Field.KEY : null, header.getKey());
    assertEquals(sql, fields, header.getFields());
    List<List<Object>> rows = new ArrayList<>();
    for (Row row : table.getRows()) {
      assertEquals(sql, fields.size(), row.getValues().length);
      List<Object> visible = new ArrayList<>();
      int field = 0;
      for (ColumnRole role : header.getColumnRoles()) {
        visible.add(role == ROW_KEY ? row.getKey() : row.getValues()[field++]);
      }
      rows.add(visible);
    }
    return rows;
  }

  private static List<List<Object>> records(Object[][] data) {
    List<List<Object>> rows = new ArrayList<>();
    for (Object[] cells : data) {
      rows.add(Arrays.asList(cells));
    }
    return rows;
  }

  private static Map<List<Object>, Integer> counts(List<List<Object>> rows) {
    Map<List<Object>, Integer> counts = new LinkedHashMap<>();
    for (List<Object> row : rows) {
      counts.merge(row, 1, Integer::sum);
    }
    return counts;
  }

  private static void check(String sql, String layout, Object[]... expected) throws Exception {
    assertEquals(sql, counts(records(expected)), counts(result(sql, layout)));
  }

  private static void ordered(String sql, String layout, Object[]... expected) throws Exception {
    assertEquals(sql, records(expected), result(sql, layout));
  }

  private static Object[][] keyRows(long[] keys) {
    Object[][] rows = new Object[keys.length][];
    for (int i = 0; i < keys.length; i++) {
      rows[i] = row(keys[i]);
    }
    return rows;
  }

  private static void keys(String sql, long... expected) throws Exception {
    check(sql, "K", keyRows(expected));
  }

  private static void sortedKeys(String sql, long... expected) throws Exception {
    ordered(sql, "K", keyRows(expected));
  }

  private static void rejected(String sql, String... diagnostics) {
    SQLParserException error = assertThrows(sql, SQLParserException.class, () -> query(sql));
    for (String diagnostic : diagnostics) {
      assertTrue(sql + ": " + error.getMessage(), error.getMessage().contains(diagnostic));
    }
  }

  @Test
  public void ordinaryRangePlansArePreservedUnlessAnotherReferenceRequiresBinding() {
    for (String sql :
        Arrays.asList(
            "SELECT AVG(s1)+SUM(s2) FROM us.d1 WHERE KEY < 10;",
            "EXPLAIN SELECT s1 FROM us.d1 JOIN us.d2 WHERE key < 100;",
            "SELECT x FROM (SELECT x FROM (SELECT s1 AS x FROM us.d1)) WHERE KEY > 0;",
            "EXPLAIN SELECT avg(bb) FROM (SELECT a AS aa,b AS bb FROM us.d2) WHERE KeY > 2 GROUP BY aa;")) {
      assertFalse(sql, TestUtils.buildStatement(sql) instanceof KeyQuery);
    }
    for (String sql :
        Arrays.asList(
            "SELECT KEY,s1 FROM us.d1 WHERE key < 10;",
            "SELECT MAX(`keY`) FROM us.d1 WHERE KEY < 10;",
            "SELECT s1 FROM us.d1 WHERE KEY < 10 AND `KEY` = 1;",
            "SELECT s1 FROM us.d1 WHERE KeY IN (SELECT s2 FROM us.d2);")) {
      assertTrue(sql, TestUtils.buildStatement(sql) instanceof KeyQuery);
    }
  }

  @Test
  public void simpleRangeRequiresAnActualRowKeyFromTheDerivedTable() {
    for (String inner :
        Arrays.asList(
            "SELECT COUNT(s1) AS n FROM us.d1",
            "SELECT DISTINCT s1 AS n FROM us.d1",
            "SELECT s1 AS n FROM us.d1 GROUP BY s1",
            "SELECT n FROM (SELECT COUNT(s1) AS n FROM us.d1)")) {
      String sql = "SELECT n FROM (" + inner + ") WHERE KeY > 0;";
      Object statement = TestUtils.buildStatement(sql);
      assertTrue(sql, statement instanceof KeyQuery);
      SQLParserException error =
          assertThrows(
              sql,
              SQLParserException.class,
              () -> ((KeyQuery) statement).execute((path, tags) -> scan(path)));
      assertTrue(
          sql + ": " + error.getMessage(), error.getMessage().contains("does not have a row key"));
    }
  }

  @Test
  public void defaultLabelsPreserveReferenceRoles() throws Exception {
    check("SELECT MIN(keY),MAX(`KEY`) FROM a", "min(KEY) max(a.`KEY`)", row(1, 47));
    check("SELECT kEy+1 FROM a WHERE KEY=1", "K KEY+1", row(1, 2));
  }

  @Test
  public void clockAndIntegerRangeAreStableBeforePredicateReduction() throws Exception {
    keys("SELECT KEY FROM a WHERE NOW()=NOW()", 1, 2, 4, 7);
    rejected("SELECT SUM(KEY) FROM big WHERE KEY>0", "LONG");
    rejected("SELECT KEY FROM a WHERE KEY IN (SELECT KEY+2 FROM big)", "overflow");
    keys("SELECT KEY FROM a WHERE KEY IN (SELECT b.p FROM b)", 1, 7);
  }

  @Test
  public void metadataUsesExplicitValuesRatherThanImplicitOrParsedKeys() throws Exception {
    check(
        "SELECT VALUE2META(SELECT KEY FROM a WHERE KEY=7) FROM numeric",
        "K numeric.7",
        row(1, 200),
        row(2, 400));
    check(
        "SELECT VALUE2META(SELECT 'key' FROM a WHERE KEY=7) FROM a",
        "K a.key",
        row(1, 4),
        row(2, 7),
        row(4, 1),
        row(7, 2));
    rejected("SELECT a.v,b.p FROM a CROSS JOIN b WHERE KEY=1");
    rejected("SELECT a.v,b.p FROM a CROSS JOIN b WHERE (KEY)=1");
    check("SELECT s.KEY FROM (SELECT KEY,v AS KEY FROM a WHERE KEY=1) AS s", "K", row(10));
  }

  @Test
  public void keySpellingsAreIndependentOfColumnPresenceAndProjectionOrder() throws Exception {
    for (String first : SPELLINGS) {
      keys("SELECT " + first + " FROM plain", 1, 2, 4, 7);
      keys("SELECT ((a." + first + ")) FROM a WHERE KEY=1", 1);
      keys("SELECT KEY FROM ka WHERE " + first + "=1", 1);
      for (String second : SPELLINGS) {
        check(
            "SELECT `key`, " + first + ", `key`, " + second + " FROM a WHERE KEY=1",
            "a.key K a.key K",
            row(4, 1, 4, 1));
      }
    }
    check("SELECT v FROM a WHERE KEY=1", "K a.v", row(1, 10));
    check("SELECT key,v FROM a WHERE KEY=1", "K a.v", row(1, 10));
    check("SELECT v,v,(KeY) FROM a WHERE KEY=1", "a.v a.v K", row(10, 10, 1));
    check("SELECT `key`,`KEY`,`KeY` FROM a WHERE KEY=1", "K a.key a.KEY a.KeY", row(1, 4, 41, 401));
    check("SELECT `key`,key,`key`,KEY FROM a WHERE KEY<0", "a.key K a.key K");
    check(
        "SELECT key,KEY,keY,`key`,`keY`,`KEY`,`KeY` FROM ka WHERE KeY=1",
        "K K K ka.key ka.keY ka.KEY ka.KeY",
        row(1, 1, 1, 2, 3, 8, 12));
  }

  @Test
  public void wildcardExpandsAtItsWrittenPosition() throws Exception {
    String fields = "a.key a.KEY a.KeY a.v a.g";
    String from = " FROM a WHERE KEY=1";
    check("SELECT *" + from, "K " + fields, row(1, 4, 41, 401, 10, 1));
    check("SELECT KEY,*" + from, "K " + fields, row(1, 4, 41, 401, 10, 1));
    check("SELECT *,KEY" + from, fields + " K", row(4, 41, 401, 10, 1, 1));
    check("SELECT KEY,*,KeY" + from, "K " + fields + " K", row(1, 4, 41, 401, 10, 1, 1));
  }

  @Test
  public void aliasSourceAndTargetBindIndependently() throws Exception {
    for (int i = 0; i < SPELLINGS.length; i++) {
      String source = SPELLINGS[i];
      long ordinary = 100L * (i + 1) + 1;
      String from = " FROM wide WHERE KEY=1";
      for (String target : SPELLINGS) {
        check("SELECT " + source + " AS " + target + from, "K", row(1));
        check("SELECT " + source + " AS `" + target + "`" + from, target, row(1));
        check("SELECT `" + source + "` AS " + target + from, "K", row(ordinary));
        check(
            "SELECT `" + source + "` AS `" + target + "`" + from, "K " + target, row(1, ordinary));
      }
    }
  }

  @Test
  public void aliasingConvertingAndReplacingTheKeyHaveDifferentRoles() throws Exception {
    String from = " FROM a WHERE KEY=1";
    check("SELECT KEY AS `KEY`,KeY AS `KeY`" + from, "KEY KeY", row(1, 1));
    check("SELECT key AS `key`,`key` AS KEY" + from, "key K", row(1, 4));
    check("SELECT key AS KEY,v AS `key`" + from, "K key", row(1, 10));
    check("SELECT v,KeY,(KEY) AS k" + from, "a.v K k", row(10, 1, 1));
    check("SELECT v `key`" + from, "K key", row(1, 10));
    check("SELECT KeY `key`" + from, "key", row(1));
    check("SELECT ((KeY)) AS k" + from, "k", row(1));
    check("SELECT KEY,v AS KEY" + from, "S:key K", row(1, 10));
    check("SELECT v,`key` AS KeY" + from, "a.v K", row(10, 4));
    check("SELECT KEY+1 AS k,-KEY AS n,(+KEY) AS `key`" + from, "K k n key", row(1, 2, -1, 1));
    check("SELECT v AS `key` FROM a", "K key", row(1, 10), row(2, 10), row(4, 20), row(7, 10));
    rejected(
        "SELECT `key` AS KEY,`KEY` AS key FROM a",
        "Only one 'AS KEY' can be used in each select at most.");
    rejected("SELECT v AS KEY FROM a", "10");
    rejected("SELECT KEY FROM b WHERE EXISTS (SELECT v AS KEY FROM a)", "10");
    rejected("SELECT CASE WHEN KEY=1 THEN KEY END AS KEY FROM a");
  }

  @Test
  public void directKeysAndHiddenSortSlotsDoNotWidenSparseValueProjections() throws Exception {
    sortedKeys("SELECT KEY FROM sparse ORDER BY KEY", 1, 2, 3);
    ordered("SELECT KEY,KeY FROM sparse ORDER BY KEY", "K K", row(1, 1), row(2, 2), row(3, 3));
    for (String items : Arrays.asList("x", "KEY,x", "((sparse.KeY)),x")) {
      ordered(
          "SELECT " + items + " FROM sparse ORDER BY KEY", "K sparse.x", row(1, 10), row(2, 20));
    }
    ordered(
        "SELECT x,KeY,x,KEY FROM sparse ORDER BY KEY",
        "sparse.x K sparse.x K",
        row(10, 1, 10, 1),
        row(20, 2, 20, 2));
    check("SELECT x,KEY,x,KEY FROM sparse WHERE KEY<0", "sparse.x K sparse.x K");
    ordered(
        "SELECT x FROM sparse WHERE KEY IN (1,2,3) ORDER BY y,KEY",
        "K sparse.x",
        row(2, 20),
        row(1, 10));
    check("SELECT KEY AS k FROM sparse", "k", row(1), row(2), row(3));
    check("SELECT KEY+1 AS k FROM sparse", "K k", row(1, 2), row(2, 3), row(3, 4));
  }

  @Test
  public void quotedPredicateOperandsPreserveCaseAcrossExpressionForms() throws Exception {
    String[] refs = {"key", "`key`", "`keY`", "`KEY`", "`KeY`"};
    for (int i = 0; i < refs.length; i++) {
      String ref = "t." + refs[i];
      String select = "SELECT t.KEY FROM ka AS t WHERE ";
      keys(select + ref + "=1", i + 1);
      keys(select + "1=((" + ref + "))", i + 1);
      keys(select + ref + "+0=1", i + 1);
      keys(select + ref + " IN (1)", i + 1);
      keys(select + "NOT (" + ref + "<>1)", i + 1);
    }
    for (int i = 0; i < SPELLINGS.length; i++) {
      String ref = "`" + SPELLINGS[i] + "`";
      keys("SELECT KEY FROM wide WHERE " + ref + "=1", i + 2);
      keys("SELECT KEY FROM shifted WHERE " + ref + "=1", 9 - i);
    }
    keys("SELECT KEY FROM ka WHERE `keY`+KEY=4", 1, 3);
    keys("SELECT KEY FROM ka WHERE `KEY`+key=4");
    keys("SELECT KEY FROM ka WHERE `keY`>`KEY`", 4);
    keys("SELECT KEY FROM ka WHERE KEY>`keY`", 3);
    keys("SELECT KEY FROM ka WHERE KEY>`KEY`", 4);
    keys("SELECT KEY FROM ka WHERE `keY` &IN (6) AND `KEY` |IN (7)", 2);
    keys("SELECT KEY FROM ka WHERE NOT (`KEY`=7 OR key=1)", 4, 5);
    keys("SELECT KEY FROM a WHERE KEY=1 AND `key` IN (4)", 1);
    keys("SELECT KEY FROM a WHERE `KEY`=42 OR `KeY`=404", 2, 4);
    keys("SELECT KEY FROM a WHERE (KEY+1) IN (2,3,3,8)", 1, 2, 7);
    keys("SELECT KEY FROM a WHERE NOT KEY=1", 2, 4, 7);
    rejected("SELECT KEY FROM a WHERE KEY IN ()");
    rejected("SELECT KEY FROM a WHERE KEY LIKE '1%'");
    for (String path : Arrays.asList("kp.key", "kp.`key`")) {
      check("SELECT key,`keY`,`KEY` FROM " + path, "K kp.key.keY kp.key.KEY", row(1, 31, 41));
    }
  }

  @Test
  public void comparisonDirectionPrefixesAndParenthesesAreIndependent() throws Exception {
    String[] operators = {"=", "==", "!=", "<>", "<", "<=", ">", ">="};
    String[] reversed = {"=", "==", "!=", "<>", ">", ">=", "<", "<="};
    long[][] matches = {{2}, {2}, {1, 4, 7}, {1, 4, 7}, {1}, {1, 2}, {4, 7}, {2, 4, 7}};
    String select = "SELECT KEY FROM a WHERE ";
    for (String prefix : Arrays.asList("", "&", "|")) {
      keys(select + "KEY " + prefix + "NOT IN (1,4)", 2, 7);
      for (String ref : Arrays.asList("KEY", "(kEy)", "(((KeY)))")) {
        for (int i = 0; i < operators.length; i++) {
          keys(select + ref + " " + prefix + operators[i] + " 2", matches[i]);
          keys(select + "2 " + prefix + reversed[i] + " " + ref, matches[i]);
        }
      }
    }
  }

  @Test
  public void longComparisonsAndSortDoNotRoundOrOverflow() throws Exception {
    keys("SELECT KEY FROM big WHERE KEY=9007199254740993", 9007199254740993L);
    keys("SELECT KEY FROM big WHERE KEY IN (9007199254740992)", 9007199254740992L);
    sortedKeys(
        "SELECT KEY FROM big ORDER BY KEY DESC",
        Long.MAX_VALUE - 1,
        9007199254740993L,
        9007199254740992L,
        0,
        Long.MIN_VALUE + 1);
  }

  @Test
  public void keyConditionsRetainUnknownUntilTheFinalPredicate() throws Exception {
    keys("SELECT KEY FROM a WHERE KEY NOT IN (2,NULL)");
    keys("SELECT KEY FROM a WHERE NOT (KEY IN (1,NULL)) OR KEY=4", 4);
    keys("SELECT KEY FROM sparse WHERE NOT (x=10 AND KEY=3)", 1, 2);
    keys("SELECT KEY FROM kn WHERE KEY NOT IN (SELECT `keY` FROM kn)", 2);
    keys(
        "SELECT KEY FROM kn WHERE KEY NOT IN"
            + " (SELECT CASE WHEN KEY=1 THEN NULL ELSE `keY` END FROM kn)");
    String nullable = "(SELECT CASE WHEN KEY=8 THEN NULL ELSE p END FROM b)";
    keys("SELECT KEY FROM a WHERE KEY IN " + nullable, 1, 7);
    keys("SELECT KEY FROM a WHERE KEY NOT IN " + nullable);
    keys("SELECT KEY FROM a WHERE v NOT IN " + nullable);
    keys("SELECT KEY FROM a WHERE KEY <> ALL " + nullable);
    keys("SELECT KEY FROM a WHERE KEY NOT IN (SELECT p FROM b WHERE KEY<0)", 1, 2, 4, 7);
  }

  @Test
  public void caseEvaluatesOnlyTheSelectedBranchAndKeepsNullComputations() throws Exception {
    ordered(
        "SELECT CASE `keY` WHEN 1 THEN `KEY` ELSE KEY END AS r,"
            + " CASE WHEN `KEY`=1 THEN `keY` ELSE key END AS s FROM ka ORDER BY KEY",
        "K r s",
        row(1, 1, 1),
        row(2, 2, 2),
        row(3, 7, 3),
        row(4, 4, 6),
        row(5, 5, 5));
    ordered(
        "SELECT CASE KEY WHEN > 2 THEN KEY ELSE 0 END AS r,"
            + " CASE WHEN KEY IN (SELECT p FROM b) THEN KEY ELSE 0 END AS s FROM a ORDER BY KEY",
        "K r s",
        row(1, 0, 1),
        row(2, 0, 0),
        row(4, 4, 0),
        row(7, 7, 7));
    check(
        "SELECT KEY,(CASE WHEN KEY=1 THEN KEY END)+1 AS r FROM a",
        "K r",
        row(1, 2),
        row(2, null),
        row(4, null),
        row(7, null));
    check(
        "SELECT CASE WHEN KEY>0 THEN KEY ELSE (SELECT KEY FROM b) END AS r FROM a",
        "K r",
        row(1, 1),
        row(2, 2),
        row(4, 4),
        row(7, 7));
  }

  @Test
  public void orderByUsesTheDeclaredPriorityAndThePreReplacementKey() throws Exception {
    sortedKeys("SELECT KEY FROM a ORDER BY v,KEY DESC", 7, 2, 1, 4);
    sortedKeys("SELECT KEY FROM a ORDER BY g DESC,KEY,v DESC", 4, 7, 1, 2);
    sortedKeys("SELECT KEY FROM a ORDER BY KEY%3,KEY DESC,KEY", 7, 4, 1, 2);
    sortedKeys("SELECT KEY FROM sparse ORDER BY x DESC,KEY", 3, 2, 1);
    sortedKeys("SELECT KEY FROM a LEFT JOIN b USING KEY ORDER BY b.KEY,KEY", 2, 4, 1, 7);
    ordered(
        "SELECT KEY AS k,v FROM a ORDER BY v,KeY DESC LIMIT 2 OFFSET 1",
        "k a.v",
        row(2, 10),
        row(1, 10));
    ordered(
        "SELECT `key` AS KEY,v FROM a ORDER BY v,KEY DESC",
        "K a.v",
        row(2, 10),
        row(7, 10),
        row(4, 10),
        row(1, 20));
    sortedKeys("SELECT v AS KEY FROM a ORDER BY KEY DESC LIMIT 1", 10);
    sortedKeys("(SELECT KEY FROM a ORDER BY KEY LIMIT 2) ORDER BY KEY DESC LIMIT 1", 2);
    sortedKeys("SELECT KEY FROM a ORDER BY KEY LIMIT 1 OFFSET 4");
  }

  @Test
  public void sortResolvesUnqualifiedAliasesBeforeInputFields() throws Exception {
    sortedKeys("SELECT KEY FROM ka ORDER BY `key`,KEY", 2, 1, 3, 4, 5);
    sortedKeys("SELECT KEY FROM ka ORDER BY `keY`,KEY", 3, 1, 2, 4, 5);
    sortedKeys("SELECT KEY FROM ka ORDER BY `KEY`,KEY", 4, 2, 3, 1, 5);
    sortedKeys("SELECT KEY FROM ka ORDER BY `KeY`,KEY", 5, 2, 1, 3, 4);
    sortedKeys("SELECT KEY FROM ka ORDER BY `keY`,KeY DESC LIMIT 2 OFFSET 2", 4, 2);
    sortedKeys("SELECT KEY FROM kn ORDER BY `keY`,KEY", 2, 3, 1);
    sortedKeys("SELECT KEY FROM kn ORDER BY `KEY`,KEY", 1, 3, 2);
    String prefix = "SELECT KEY,`keY` AS `KEY` FROM ka ORDER BY ";
    ordered(prefix + "`KEY`,key", "K KEY", row(3, 1), row(1, 3), row(2, 6), row(4, 6), row(5, 13));
    ordered(
        prefix + "ka.`KEY`,key", "K KEY", row(4, 6), row(2, 6), row(3, 1), row(1, 3), row(5, 13));
    rejected("SELECT `key`,v AS `key` FROM a ORDER BY `key`");
    ordered(
        "SELECT `key`,v AS `key` FROM a ORDER BY a.`key`",
        "K a.key key",
        row(4, 1, 20),
        row(7, 2, 10),
        row(1, 4, 10),
        row(2, 7, 10));
  }

  @Test
  public void membershipUsesOneExplicitPositionAndNeverMultipliesOuterRows() throws Exception {
    String select = "SELECT KEY FROM a WHERE ";
    keys(select + "KEY IN (SELECT p FROM b)", 1, 7);
    keys(select + "KEY IN (SELECT KEY FROM b)", 2, 4);
    keys(select + "`key` IN (SELECT KEY FROM b)", 1, 7);
    keys(select + "KEY IN (SELECT `key` FROM b)", 1, 4, 7);
    keys(select + "(KEY) NOT IN (SELECT p AS z FROM b)", 2, 4);
    keys(select + "KEY IN (SELECT KEY AS `key` FROM b)", 2, 4);
    keys(select + "KEY IN (SELECT p FROM b WHERE KEY IN (SELECT KEY FROM a))", 1, 7);
    keys(select + "KEY IN (SELECT MIN(KEY) FROM a OVER WINDOW (SIZE 4 IN [0,8)))", 1, 4);
    rejected(select + "KEY IN (SELECT KEY,p FROM b)");
    rejected(select + "KEY IN (SELECT KEY,KEY FROM b)");
    rejected(select + "KEY IN (SELECT * FROM b)");
    select = "SELECT KEY FROM ka WHERE ";
    keys(select + "key IN (SELECT `keY` FROM kb)", 5);
    keys(select + "key IN (SELECT `KEY` FROM kb)", 3);
    keys(select + "`keY` IN (SELECT KEY FROM kb)", 2, 4);
    keys(select + "`keY` IN (SELECT `keY` FROM kb)", 2, 4);
    keys(select + "`KEY` IN (SELECT KEY FROM kb)", 1);
    keys(select + "`keY` IN (SELECT `KEY` FROM kb)", 1);
    keys(select + "`KEY` IN (SELECT `keY` FROM kb)");
  }

  @Test
  public void scalarAndQuantifiedComparisonsRespectCardinalityAndDirection() throws Exception {
    String select = "SELECT KEY FROM a WHERE ";
    keys(select + "KEY = SOME (SELECT p FROM b)", 1, 7);
    keys(select + "KEY < ANY (SELECT KEY FROM b)", 1, 2, 4, 7);
    keys(select + "KEY < ALL (SELECT KEY FROM b)", 1);
    keys(select + "KEY > ALL (SELECT p FROM b WHERE KEY<0)", 1, 2, 4, 7);
    keys(select + "(SELECT MIN(KEY) FROM b) < KEY", 4, 7);
    keys(select + "KEY=(SELECT KEY FROM b ORDER BY KEY LIMIT 1)", 2);
    keys(select + "KEY=(SELECT KEY FROM b WHERE KEY<0)");
    keys(
        select
            + "(SELECT KEY FROM a ORDER BY KEY DESC LIMIT 1)"
            + " > (SELECT KEY FROM b ORDER BY KEY LIMIT 1)",
        1,
        2,
        4,
        7);
    rejected(select + "KEY=(SELECT p FROM b WHERE p=7)");
    rejected(select + "KEY=(SELECT KEY,p FROM b WHERE KEY=2)");
    check(
        "SELECT KEY,(SELECT `keY` FROM kb WHERE key=6) AS `KEY`,"
            + " (SELECT `KEY` FROM kb WHERE KEY=6) AS `keY` FROM ka WHERE key=1",
        "K KEY keY",
        row(1, 5, 3));
    check(
        "SELECT KEY,KEY+(SELECT KEY FROM b WHERE KEY<0) AS r FROM a",
        "K r",
        row(1, null),
        row(2, null),
        row(4, null),
        row(7, null));
  }

  @Test
  public void singleRowSubqueryExpandsOnlyExplicitItemsAndNeverReplacesTheOuterKey()
      throws Exception {
    check(
        "SELECT KEY,(SELECT KEY,p FROM b WHERE KEY=2) FROM a WHERE KEY=7",
        "K key_value b.p",
        row(7, 2, 1));
    check(
        "SELECT KEY,(SELECT KEY,p FROM b WHERE KEY<0) FROM a WHERE KEY=7",
        "K key_value b.p",
        row(7, null, null));
    check("SELECT KEY,(SELECT p FROM b WHERE KEY=2) FROM a WHERE KEY=7", "K b.p", row(7, 1));
  }

  @Test
  public void correlatedSubqueriesBindEachOuterFrameBeforeOrderingAndLimiting() throws Exception {
    String outer = "SELECT x.KEY FROM a AS x WHERE ";
    keys(outer + "EXISTS (SELECT y.KEY FROM b AS y WHERE y.KEY=x.KEY)", 2, 4);
    keys(outer + "NOT EXISTS (SELECT y.KEY FROM b AS y WHERE y.KEY=x.KEY)", 1, 7);
    keys(outer + "x.KEY IN (SELECT y.p FROM b AS y WHERE y.g=x.g AND y.KEY>x.KEY)", 1);
    keys(outer + "x.KEY IN (SELECT y.p FROM b AS y WHERE y.g=x.g ORDER BY y.KEY LIMIT 1)", 1, 7);
    ordered(
        "SELECT x.KEY,(SELECT y.KEY FROM b AS y WHERE y.KEY>x.KEY ORDER BY y.KEY LIMIT 1)"
            + " AS next_k FROM a AS x ORDER BY x.KEY",
        "K next_k",
        row(1, 2),
        row(2, 4),
        row(4, 6),
        row(7, 8));
    String exists = "SELECT x.KEY FROM ka AS x WHERE EXISTS (SELECT y.KEY FROM kb AS y WHERE ";
    keys(exists + "y.`keY`=x.KEY)", 5);
    keys(exists + "y.KEY=x.`keY`)", 2, 4);
  }

  @Test
  public void aggregatesReadEachInputSlotAndDoNotExportAnImplicitKey() throws Exception {
    check(
        "SELECT MIN(KEY) AS lo,MAX(`key`) AS hi,SUM(KeY) AS total,AVG(KEY) AS mean FROM a",
        "lo hi total mean:DOUBLE",
        row(1, 7, 14, 3.5));
    check("SELECT SUM(DISTINCT KEY)+1 AS x,SUM(ALL KEY+1) AS y FROM a", "x y", row(15, 18));
    check(
        "SELECT COUNT((KEY)) AS n,COUNT(x) AS nx,COUNT(y) AS ny FROM sparse",
        "n nx ny",
        row(3, 2, 2));
    check("SELECT COUNT(KEY) AS n,MAX(KEY) AS m FROM a WHERE KEY<0", "n m", row(0, null));
    check(
        "SELECT SUM(key) AS a1,SUM(KEY) AS a2,SUM(`key`) AS a3,SUM(`keY`) AS a4,"
            + " SUM(`KEY`) AS a5,SUM(`KeY`) AS a6 FROM ka",
        "a1 a2 a3 a4 a5 a6",
        row(15, 15, 43, 29, 40, 53));
    check("SELECT SUM(KEY+`keY`) AS x,SUM(key+`KEY`) AS y FROM ka", "x y", row(44, 55));
    check("SELECT DISTINCT `keY` FROM ka", "ka.keY", row(1), row(3), row(6), row(13));
    check("SELECT DISTINCT `KEY` FROM ka", "ka.KEY", row(1), row(7), row(8), row(17));
    check("SELECT DISTINCT v FROM a", "a.v", row(10), row(20));
    check("SELECT DISTINCT KEY,v FROM a", "K a.v", row(1, 10), row(2, 10), row(4, 20), row(7, 10));
  }

  @Test
  public void groupAndHavingBindKeysAtTheirOwnStage() throws Exception {
    check("SELECT KEY,SUM(v) AS s FROM a GROUP BY KeY HAVING KEY>2", "K s", row(4, 20), row(7, 10));
    ordered(
        "SELECT KEY%2 AS r,SUM(KEY) AS s FROM a GROUP BY KEY%2 ORDER BY r",
        "r s", row(0, 6), row(1, 8));
    check(
        "SELECT g,MAX(KEY) AS m FROM a GROUP BY g HAVING MAX(KEY) IN (SELECT p FROM b)",
        "a.g m",
        row(2, 7));
    String grouped = "SELECT `keY`,SUM(KEY) AS s FROM ka GROUP BY `keY`";
    check(grouped, "ka.keY s", row(1, 3), row(3, 1), row(6, 6), row(13, 5));
    check(grouped + " HAVING MAX(`KEY`)=7", "ka.keY s", row(1, 3), row(6, 6));
    check(grouped + " HAVING MAX(key)=3", "ka.keY s", row(1, 3));
    check(grouped + " HAVING MAX(KEY)=(SELECT `keY` FROM kb WHERE key=6)", "ka.keY s", row(13, 5));
    rejected("SELECT `KEY`,SUM(KEY) FROM ka GROUP BY `keY`");
    rejected("SELECT KEY,SUM(v) FROM a");
    rejected("SELECT SUM(v) FROM a ORDER BY KEY");
    rejected("SELECT DISTINCT v FROM a ORDER BY KEY");
  }

  @Test
  public void windowOutputKeysAreStartsButAggregateInputsAreSampleKeys() throws Exception {
    check(
        "SELECT KEY,MIN(KEY) AS m FROM a OVER WINDOW (SIZE 4 IN [0,8))",
        "K window_start window_end m",
        row(0, 0, 3, 1),
        row(4, 4, 7, 4));
    check(
        "SELECT SUM(KEY) AS s FROM a OVER WINDOW (SIZE 4 IN [0,8) SLIDE 2)",
        "K window_start window_end s",
        row(0, 0, 3, 3),
        row(2, 2, 5, 6),
        row(4, 4, 7, 11));
    check(
        "SELECT KEY,SUM(key) AS x,SUM(`keY`) AS y,SUM(`KEY`) AS z"
            + " FROM ka OVER WINDOW (SIZE 3 IN [0,6))",
        "K window_start window_end x y z",
        row(0, 0, 2, 3, 9, 15),
        row(3, 3, 5, 12, 20, 25));
  }

  @Test
  public void ordinaryJoinsExposeNullableSourceKeysNotAnIndependentKey() throws Exception {
    String select = "SELECT a.KEY,b.KEY FROM a JOIN b ";
    check(select + "USING `key`", "S:a.key S:b.key", row(4, 2), row(1, 4), row(2, 6));
    check(select + "ON a.KEY=b.KEY", "S:a.key S:b.key", row(2, 2), row(4, 4));
    check(select + "ON a.KEY=b.p", "S:a.key S:b.key", row(1, 2), row(7, 4), row(7, 6));
    check(
        "SELECT a.KEY,a.`key`,b.KEY FROM a JOIN b ON a.KEY=b.KEY",
        "S:a.key a.key S:b.key",
        row(2, 7, 2),
        row(4, 1, 4));
    String on = "SELECT x.KEY,y.KEY FROM ka AS x JOIN kb AS y ON ";
    check(on + "x.KEY=y.`keY`", "S:x.key S:y.key", row(5, 6));
    check(on + "x.`keY`=y.KEY", "S:x.key S:y.key", row(2, 6), row(4, 6));
    check(on + "x.`keY`=y.`KEY`", "S:x.key S:y.key", row(1, 6));
    check(on + "x.`KEY`=y.`keY`", "S:x.key S:y.key");
    rejected("SELECT KEY FROM a JOIN b ON a.KEY=b.KEY");
  }

  @Test
  public void usingBindsEachItemByRoleAndExactCase() throws Exception {
    for (String spelling : SPELLINGS) {
      keys("SELECT KEY FROM ka JOIN kb USING " + spelling, 2, 4);
    }
    String select = "SELECT ka.KEY,kb.KEY FROM ka JOIN kb USING ";
    String layout = "S:ka.key S:kb.key";
    check(select + "`key`", layout, row(1, 2), row(3, 4));
    check(select + "`keY`", layout, row(2, 2), row(2, 4), row(4, 2), row(4, 4));
    check(select + "`KEY`", layout, row(1, 4), row(2, 2), row(3, 2));
    check(select + "`KeY`", layout, row(1, 2), row(3, 4), row(5, 6));
    check(select + "(`keY`,`KEY`)", layout, row(2, 2));
    String merged = "SELECT KEY FROM ka JOIN kb USING ";
    keys(merged + "(keY,`keY`)", 2, 4);
    keys(merged + "keY,`keY`", 2, 4);
    keys(merged + "key,`KEY`", 2);
    rejected(merged + "KEY,key");
    keys(merged + "(key,`KEY`)", 2);
    keys(merged + "(key,`key`)");
    keys(merged + "(`KEY`,KEY,`keY`)", 2);
    keys(merged + "(`KEY`,KEY,`key`)");
    rejected(merged + "(KEY,key)");
    rejected(select + "(`keY`,`keY`)");
    rejected(select + "`kEY`");
  }

  @Test
  public void joinAndMembershipBindAllSixteenOperandsIndependently() throws Exception {
    // Slot 0 is the row key. Among different slots the only shared value is 1.
    Map<String, Integer> refs = new LinkedHashMap<>();
    for (int i = 0; i < SPELLINGS.length; i++) {
      refs.put(SPELLINGS[i], 0);
      refs.put("`" + SPELLINGS[i] + "`", i + 1);
    }
    for (String lhs : refs.keySet()) {
      for (String rhs : refs.keySet()) {
        int i = refs.get(lhs);
        int j = refs.get(rhs);
        String join =
            "SELECT wide.KEY,shifted.KEY FROM wide JOIN shifted ON wide." + lhs + "=shifted." + rhs;
        String in = "SELECT KEY FROM wide WHERE " + lhs + " IN (SELECT " + rhs + " FROM shifted)";
        if (i == j) {
          Object[][] pairs = new Object[9][];
          for (int left = 1; left <= 9; left++) {
            pairs[left - 1] = row(left, 1 + Math.floorMod(left - 1 - 2 * i, 9));
          }
          check(join, "S:wide.key S:shifted.key", pairs);
          keys(in, 1, 2, 3, 4, 5, 6, 7, 8, 9);
        } else {
          check(join, "S:wide.key S:shifted.key", row(i + 1, j == 0 ? 1 : 10 - j));
          keys(in, i + 1);
        }
      }
    }
  }

  @Test
  public void onlyMergedKeysDefaultToStableAscendingOrder() throws Exception {
    String from = " FROM (SELECT KEY,g FROM a ORDER BY KEY DESC) AS x ";
    String select = "SELECT KEY" + from;
    sortedKeys(select + "INNER JOIN b USING KEY", 2, 4);
    sortedKeys(select + "LEFT JOIN b USING KEY", 1, 2, 4, 7);
    sortedKeys(select + "RIGHT JOIN b USING KEY", 2, 4, 6, 8);
    sortedKeys(select + "FULL JOIN b USING KEY", 1, 2, 4, 6, 7, 8);
    sortedKeys(select + "FULL JOIN b USING KEY ORDER BY KEY DESC LIMIT 3", 8, 7, 6);
    ordered(
        "SELECT KEY,x.KEY,b.KEY" + from + "FULL JOIN b USING (g,KEY)",
        "K S:x.key S:b.key",
        row(1, 1, null),
        row(2, 2, 2),
        row(4, 4, null),
        row(4, null, 4),
        row(6, null, 6),
        row(7, 7, null),
        row(8, null, 8));
    ordered(
        "SELECT x.KEY,b.KEY" + from + "JOIN b USING g LIMIT 2",
        "S:x.key S:b.key",
        row(7, 6),
        row(7, 8));
  }

  @Test
  public void outerJoinsKeepCommonAndOriginalKeysEvenForUnmatchedRows() throws Exception {
    check(
        "SELECT KEY,a.KEY,b.KEY FROM a FULL JOIN b USING KEY",
        "K S:a.key S:b.key",
        row(1, 1, null),
        row(2, 2, 2),
        row(4, 4, 4),
        row(6, null, 6),
        row(7, 7, null),
        row(8, null, 8));
    keys("SELECT KEY FROM a FULL JOIN b USING (KEY,g)", 1, 2, 4, 4, 6, 7, 8);
    keys("SELECT KEY FROM a LEFT JOIN b USING KEY WHERE b.KEY>2", 4);
    ordered(
        "SELECT KEY,ka.KEY,kb.KEY FROM ka LEFT JOIN kb USING (KEY,`KEY`) ORDER BY key",
        "K S:ka.key S:kb.key",
        row(1, 1, null),
        row(2, 2, 2),
        row(3, 3, null),
        row(4, 4, null),
        row(5, 5, null));
    keys("SELECT KEY FROM ka LEFT JOIN kb USING KEY WHERE kb.`keY`=6", 2, 4);
    keys("SELECT KEY FROM ka LEFT JOIN kb USING KEY WHERE kb.`KEY`=7", 2);
    keys("SELECT KEY FROM ka LEFT JOIN kb USING KEY WHERE kb.key=4", 4);
    check(
        "SELECT COUNT(KEY) AS n,COUNT(b.KEY) AS nb FROM a LEFT JOIN b USING KEY",
        "n nb",
        row(4, 2));
  }

  @Test
  public void keyOnlySetsKeepSqlMultiplicityAndNulls() throws Exception {
    sortedKeys(
        "SELECT KEY FROM a UNION ALL SELECT KEY FROM b ORDER BY KEY", 1, 2, 2, 4, 4, 6, 7, 8);
    keys("SELECT KEY FROM a UNION SELECT KEY FROM b", 1, 2, 4, 6, 7, 8);
    keys("SELECT KEY FROM a INTERSECT SELECT KEY FROM b", 2, 4);
    keys("SELECT KEY FROM a EXCEPT SELECT KEY FROM b", 1, 7);
    String twice = "(SELECT KEY FROM a UNION ALL SELECT KEY FROM a)";
    keys(twice + " INTERSECT ALL SELECT KEY FROM b", 2, 2, 4, 4);
    keys(twice + " EXCEPT ALL SELECT KEY FROM b", 1, 1, 7, 7);
    String nullable = "SELECT b.KEY FROM a LEFT JOIN b ON a.KEY=b.KEY";
    check(nullable + " UNION " + nullable, "S:b.key", row((Object) null), row(2), row(4));
  }

  @Test
  public void setAlignmentPreservesKeyPositionsAndLeftLabels() throws Exception {
    check(
        "SELECT v FROM a UNION ALL SELECT KEY,v FROM a",
        "K a.v",
        row(1, 10),
        row(2, 10),
        row(4, 20),
        row(7, 10),
        row(1, 10),
        row(2, 10),
        row(4, 20),
        row(7, 10));
    check(
        "SELECT `keY` AS v FROM ka WHERE KEY=1 UNION ALL SELECT `KEY` AS w FROM ka WHERE key=1",
        "K v",
        row(1, 3),
        row(1, 8));
    check(
        "SELECT KEY FROM a WHERE KEY=1 UNION ALL SELECT KEY AS k FROM b WHERE KEY=4",
        "key_value",
        row(1),
        row(4));
    check(
        "SELECT v,key,KEY FROM a WHERE KEY=1 UNION ALL SELECT p,KEY,key FROM b WHERE KEY=2",
        "a.v K K",
        row(10, 1, 1),
        row(1, 2, 2));
    rejected("SELECT v,KEY FROM a UNION SELECT KEY,v FROM a", "disagree on the row key");
    rejected("SELECT v FROM a UNION SELECT KEY AS k FROM b", "Select KEY explicitly");
  }

  @Test
  public void anonymousDerivedStarsPreserveDuplicateLabelsAndSourceKeys() throws Exception {
    String from =
        " FROM (SELECT s1 AS s FROM us.d1 WHERE KEY<2), (SELECT s2 AS s FROM us.d1 WHERE KEY<2)";
    ordered(
        "SELECT *" + from,
        "s s S:us.d1.key S:us.d1.key",
        row(0, 1, 0, 0),
        row(0, 2, 0, 1),
        row(1, 1, 1, 0),
        row(1, 2, 1, 1));
    rejected("SELECT s" + from, "Column 's' is ambiguous.");
  }

  @Test
  public void anonymousDerivedPathsBindBeforeGroupingAndSequence() throws Exception {
    String grouped =
        " AS KEY,test.a.b,SUM(test.b.b) FROM (SELECT test.a.b,test.b.b FROM test.a,test.b)"
            + " GROUP BY test.a.b";
    String layout = "K test.a.b sum(test.b.b)";
    // The legacy grouping operator enumerates hash groups, not first-seen input rows.
    ordered("SELECT sequence()" + grouped, layout, row(0, 11, 93), row(1, 31, 93));
    ordered(
        "SELECT sequence(1,2)" + grouped + " ORDER BY test.a.b",
        layout,
        row(1, 11, 93),
        row(3, 31, 93));
    rejected("SELECT test.a.b FROM (SELECT b AS renamed FROM test.a)");
    rejected("SELECT test.a.b FROM (SELECT b FROM test.a) AS t");
  }

  @Test
  public void derivedTablesAndCtesOnlyExposeTheirExportedRoles() throws Exception {
    check(
        "SELECT s.a.KEY,s.a.`key` FROM (SELECT a.KEY,a.`key` FROM a JOIN b ON a.KEY=b.KEY) AS s WHERE s.a.`key`=7",
        "S:s.a.key s.a.key",
        row(2, 7));
    keys("WITH c AS (SELECT KEY FROM a) SELECT c.KEY FROM c", 1, 2, 4, 7);
    check(
        "WITH c(`keY`,`KEY`) AS (SELECT KEY,`keY` FROM ka)"
            + " SELECT `keY` AS x,`KEY` AS y FROM c WHERE `KEY`=1",
        "x y",
        row(3, 1));
    check(
        "SELECT t.KEY,t.`KEY` AS v FROM (SELECT `keY` AS `KEY` FROM ka) AS t WHERE t.`KEY`=1",
        "K v",
        row(3, 1));
    check(
        "SELECT t.KEY,t.`keY` AS v FROM (SELECT `key` AS KEY,`keY` FROM ka) AS t WHERE t.KEY=1",
        "K v",
        row(1, 6));
    keys(
        "SELECT t.KEY FROM (SELECT `key` AS KEY FROM a) AS t WHERE t.KEY IN (SELECT p FROM b)",
        1,
        7);
    rejected("SELECT KEY");
    rejected("SELECT KEY FROM (SELECT KEY AS `key` FROM a) AS t");
    rejected("WITH c(k) AS (SELECT KEY FROM a) SELECT c.KEY FROM c");
    rejected("SELECT bad.KEY FROM a");
  }
}
