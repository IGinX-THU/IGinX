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

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.BinaryExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.ConstantExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.expr.FuncExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.KeyExpression;
import cn.edu.tsinghua.iginx.engine.shared.function.MappingType;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ExprFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.sql.statement.*;
import cn.edu.tsinghua.iginx.sql.statement.frompart.FromPartType;
import cn.edu.tsinghua.iginx.sql.statement.frompart.SubQueryFromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.join.JoinCondition;
import cn.edu.tsinghua.iginx.sql.statement.frompart.join.JoinType;
import cn.edu.tsinghua.iginx.sql.statement.select.SelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.UnarySelectStatement;
import cn.edu.tsinghua.iginx.thrift.StorageEngine;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.junit.Test;

public class ParseTest {

  @Test
  public void testParseInsert() {
    String insertStr =
        "INSERT INTO a.b.c (key, status, hardware, num) values (1, NaN, Null, 1627399423055), (2, false, \"v2\", 1627399423056);";
    InsertStatement statement = (InsertStatement) TestUtils.buildStatement(insertStr);
    assertEquals("a.b.c", statement.getPrefixPath());

    List<String> paths = Arrays.asList("a.b.c.hardware", "a.b.c.num", "a.b.c.status");
    assertEquals(paths, statement.getPaths());

    assertEquals(2, statement.getKeys().size());
  }

  @Test
  public void testParseInsertWithSubQuery() {
    String insertStr =
        "INSERT INTO test.copy (key, status, hardware, num) values (SELECT status, hardware, num FROM test) TIME_OFFSET = 5;";
    InsertFromSelectStatement statement =
        (InsertFromSelectStatement) TestUtils.buildStatement(insertStr);

    InsertStatement insertStatement = statement.getSubInsertStatement();
    assertEquals("test.copy", insertStatement.getPrefixPath());

    List<String> paths = Arrays.asList("test.copy.status", "test.copy.hardware", "test.copy.num");
    assertEquals(paths, insertStatement.getPaths());

    SelectStatement selectStatement = statement.getSubSelectStatement();

    HashSet<String> pathSet =
        new HashSet<>(Arrays.asList("test.status", "test.hardware", "test.num"));
    assertEquals(pathSet, selectStatement.getPathSet());

    assertEquals(5, statement.getKeyOffset());
  }

  @Test
  public void testParseSelect() {
    String selectStr =
        "SELECT SUM(c), SUM(d), SUM(e), COUNT(f), COUNT(g) FROM a.b WHERE 100 < key and key < 1000 or d == \"abc\" or \"666\" <= c or (e < 10 and not (f < 10)) OVER WINDOW (size 10 IN [200, 300));";
    UnarySelectStatement statement = (UnarySelectStatement) TestUtils.buildStatement(selectStr);

    assertTrue(statement.hasValueFilter());
    assertTrue(statement.hasDownsample());
    assertEquals(UnarySelectStatement.QueryType.DownSampleQuery, statement.getQueryType());

    List<FuncExpression> funcExprList = statement.getTargetTypeFuncExprList(MappingType.SetMapping);
    assertEquals(5, funcExprList.size());
    assertEquals("sum(a.b.c)", funcExprList.get(0).getColumnName());
    assertEquals("sum(a.b.d)", funcExprList.get(1).getColumnName());
    assertEquals("sum(a.b.e)", funcExprList.get(2).getColumnName());
    assertEquals("count(a.b.f)", funcExprList.get(3).getColumnName());
    assertEquals("count(a.b.g)", funcExprList.get(4).getColumnName());

    assertEquals(
        "(((key > 100 && key < 1000) || a.b.d == \"abc\" || a.b.c >= \"666\" || (a.b.e < 10 && !(a.b.f < 10))) && key >= 200 && key < 300)",
        statement.getFilter().toString());

    assertEquals(200, statement.getStartKey());
    assertEquals(300, statement.getEndKey());
    assertEquals(10, statement.getPrecision());
  }

  @Test
  public void testFilter() {
    String selectStr = "SELECT a FROM root WHERE a > 100;";
    UnarySelectStatement statement = (UnarySelectStatement) TestUtils.buildStatement(selectStr);
    assertEquals(new HashSet<>(Collections.singletonList("root.a")), statement.getPathSet());
    assertEquals("root.a > 100", statement.getFilter().toString());

    selectStr = "SELECT a, b FROM root WHERE a > b;";
    statement = (UnarySelectStatement) TestUtils.buildStatement(selectStr);
    assertEquals(new HashSet<>(Arrays.asList("root.a", "root.b")), statement.getPathSet());
    assertEquals("root.a > root.b", statement.getFilter().toString());
  }

  @Test
  public void testParseGroupBy() {
    String selectStr = "SELECT MAX(c) FROM a.b OVER WINDOW (size 10 IN [100, 1000));";
    UnarySelectStatement statement = (UnarySelectStatement) TestUtils.buildStatement(selectStr);
    assertEquals(100, statement.getStartKey());
    assertEquals(1000, statement.getEndKey());
    assertEquals(10L, statement.getPrecision());
  }

  @Test
  public void testParseSpecialClause() {
    String orderBy = "SELECT a FROM test ORDER BY KEY;";
    UnarySelectStatement statement = (UnarySelectStatement) TestUtils.buildStatement(orderBy);
    assertEquals(1, statement.getOrderByExpressions().size());
    assertTrue(
        statement
            .getOrderByExpressions()
            .get(0)
            .equalExceptAlias(new KeyExpression(SQLConstant.KEY)));
    assertTrue(statement.getAscendingList().get(0));

    String orderByAndLimit = "SELECT a FROM test ORDER BY a DESC LIMIT 10 OFFSET 5;";
    statement = (UnarySelectStatement) TestUtils.buildStatement(orderByAndLimit);
    assertEquals(1, statement.getOrderByExpressions().size());
    assertTrue(
        statement.getOrderByExpressions().get(0).equalExceptAlias(new BaseExpression("test.a")));
    assertFalse(statement.getAscendingList().get(0));
    assertEquals(5, statement.getOffset());
    assertEquals(10, statement.getLimit());

    String groupBy = "SELECT max(a) FROM test OVER WINDOW (size 5 IN (10, 120]);";
    statement = (UnarySelectStatement) TestUtils.buildStatement(groupBy);

    assertEquals(11, statement.getStartKey());
    assertEquals(121, statement.getEndKey());
    assertEquals(5L, statement.getPrecision());

    String groupByAndLimit =
        "SELECT max(a) FROM test OVER WINDOW (size 10 IN (10, 120)) LIMIT 5 OFFSET 2;";
    statement = (UnarySelectStatement) TestUtils.buildStatement(groupByAndLimit);
    assertEquals(11, statement.getStartKey());
    assertEquals(120, statement.getEndKey());
    assertEquals(10L, statement.getPrecision());
    assertEquals(2, statement.getOffset());
    assertEquals(5, statement.getLimit());
  }

  @Test
  public void testParseDelete() {
    String deleteStr =
        "DELETE FROM a.b.c, a.b.d WHERE key > 1627464728862 AND key < 2022-12-12 16:18:23+1s;";
    DeleteStatement statement = (DeleteStatement) TestUtils.buildStatement(deleteStr);
    List<String> paths = Arrays.asList("a.b.c", "a.b.d");
    assertEquals(paths, statement.getPaths());
  }

  @Test
  public void testParseNowIsEpochNanos() {
    Instant before = Instant.now();
    DeleteStatement statement =
        (DeleteStatement) TestUtils.buildStatement("DELETE FROM a.b.c WHERE key < now();");
    Instant after = Instant.now();
    long lower = before.getEpochSecond() * 1_000_000_000L + before.getNano();
    long upper = after.getEpochSecond() * 1_000_000_000L + after.getNano();

    assertEquals(1, statement.getKeyRanges().size());
    long endKey = statement.getKeyRanges().get(0).getEndKey();
    // allow +-1 for the exclusive/inclusive bound adjustment of "key < now()"
    assertTrue(
        String.format("now() = %d is not within [%d, %d]", endKey, lower, upper),
        endKey >= lower - 1 && endKey <= upper + 1);
  }

  @Test
  public void testParseShowUser() {
    ShowUserStatement all = (ShowUserStatement) TestUtils.buildStatement("SHOW USER;");
    assertTrue(all.getUsers().isEmpty());

    ShowUserStatement some =
        (ShowUserStatement) TestUtils.buildStatement("SHOW USER root2, root3;");
    assertEquals(Arrays.asList("root2", "root3"), some.getUsers());
  }

  @Test
  public void testParseDeleteColumns() {
    String deleteColumnsStr = "DELETE COLUMNS a.b.c, a.b.d;";
    DeleteColumnsStatement statement =
        (DeleteColumnsStatement) TestUtils.buildStatement(deleteColumnsStr);
    List<String> paths = Arrays.asList("a.b.c", "a.b.d");
    assertEquals(paths, statement.getPaths());
  }

  @Test
  public void testParseLimitClause() {
    String selectWithLimit = "SELECT * FROM a.b LIMIT 10;";
    String selectWithLimitAndOffset02 = "SELECT * FROM a.b LIMIT 10 OFFSET 2;";
    String selectWithLimitAndOffset03 = "SELECT * FROM a.b OFFSET 2 LIMIT 10;";

    UnarySelectStatement statement =
        (UnarySelectStatement) TestUtils.buildStatement(selectWithLimit);
    assertEquals(10, statement.getLimit());
    assertEquals(0, statement.getOffset());

    statement = (UnarySelectStatement) TestUtils.buildStatement(selectWithLimitAndOffset02);
    assertEquals(10, statement.getLimit());
    assertEquals(2, statement.getOffset());

    statement = (UnarySelectStatement) TestUtils.buildStatement(selectWithLimitAndOffset03);
    assertEquals(10, statement.getLimit());
    assertEquals(2, statement.getOffset());
  }

  @Test
  public void testSubQueryClause() {
    String selectWithSubQuery = "SELECT res.max_a FROM (SELECT max(a) AS max_a FROM root AS res);";
    UnarySelectStatement statement =
        (UnarySelectStatement) TestUtils.buildStatement(selectWithSubQuery);
    assertEquals(new HashSet<>(Collections.singletonList("res.max_a")), statement.getPathSet());

    assertEquals(FromPartType.SubQuery, statement.getFromParts().get(0).getType());
    SubQueryFromPart subQueryFromPart = (SubQueryFromPart) statement.getFromParts().get(0);
    UnarySelectStatement subStatement = (UnarySelectStatement) subQueryFromPart.getSubQuery();

    FuncExpression expression =
        subStatement.getTargetTypeFuncExprList(MappingType.SetMapping).get(0);
    assertEquals("max(res.a)", expression.getColumnName());
    assertEquals("max", expression.getFuncName());
    assertEquals("max_a", expression.getAlias());
  }

  @Test
  public void testParseEscape() {
    // Backtick identifiers: backslash escape \` → `
    // So \n and \. stay as literal backslash-n and backslash-dot
    String s = "select `a\\nb\\.txt` from escape;";
    UnarySelectStatement statement = (UnarySelectStatement) TestUtils.buildStatement(s);
    assertEquals(
        new HashSet<>(Collections.singletonList("escape.a\\nb\\.txt")), statement.getPathSet());

    // Backslash escape backtick: \` → `
    String s2 = "select `a\\`b.txt` from escape;";
    UnarySelectStatement statement2 = (UnarySelectStatement) TestUtils.buildStatement(s2);
    assertEquals(
        new HashSet<>(Collections.singletonList("escape.a`b.txt")), statement2.getPathSet());
  }

  /** Tag key: 反引号包裹（可选）；Tag value: 单/双引号包裹（可选）。仅做引号加倍，不做反斜杠转义。 */
  @Test
  public void testParseTagKeyTagValue() {
    // 反引号 key + 单引号 value（'' → '）
    String insert1 =
        "INSERT INTO root.sg (key, s[`host`='localhost'], v[`dc`='dc1']) values (1, 2, 3);";
    InsertStatement stmt1 = (InsertStatement) TestUtils.buildStatement(insert1);
    assertEquals(2, stmt1.getTagsList().size());
    assertEquals(Collections.singletonMap("host", "localhost"), stmt1.getTagsList().get(0));
    assertEquals(Collections.singletonMap("dc", "dc1"), stmt1.getTagsList().get(1));

    // 反引号 key + 双引号 value
    String insert2 = "INSERT INTO root.sg (key, s[`env`=\"prod\"]) values (1, 2);";
    InsertStatement stmt2 = (InsertStatement) TestUtils.buildStatement(insert2);
    assertEquals(1, stmt2.getTagsList().size());
    assertEquals(Collections.singletonMap("env", "prod"), stmt2.getTagsList().get(0));

    // 无引号（ID）仍兼容
    String insert3 = "INSERT INTO root.sg (key, s[host=local]) values (1, 2);";
    InsertStatement stmt3 = (InsertStatement) TestUtils.buildStatement(insert3);
    assertEquals(Collections.singletonMap("host", "local"), stmt3.getTagsList().get(0));

    // 单引号 value 内 \' → '
    String insert4 = "INSERT INTO root.sg (key, s[`k`='It\\'s OK']) values (1, 2);";
    InsertStatement stmt4 = (InsertStatement) TestUtils.buildStatement(insert4);
    assertEquals(Collections.singletonMap("k", "It's OK"), stmt4.getTagsList().get(0));
  }

  @Test
  public void testParseShowReplication() {
    String showReplicationStr = "SHOW REPLICA NUMBER;";
    ShowReplicationStatement statement =
        (ShowReplicationStatement) TestUtils.buildStatement(showReplicationStr);
    assertEquals(StatementType.SHOW_REPLICATION, statement.statementType);
  }

  /**
   * 测试 ADD STORAGEENGINE 语句的解析功能
   *
   * <p>测试覆盖： 1. 引号（双引号 \" 转义、单引号 \' 转义、空字符串） 2. 多引擎与等号混合 3. 反斜杠转义 \' \" \\
   */
  @Test
  public void testParseAddStorageEngine() {
    // ========== 测试用例 1: 双引号 \" → "、单引号 \' → '、空字符串 ==========
    String addStorageEngineStrQuotes =
        "ADD STORAGEENGINE (\"127.0.0.1\", 3309, \"relational\", OPTIONS ("
            + "engine \"mysql\", schema_prefix \"test\\\"value\", "
            + "d1 \"Say \\\"Hello\\\"\", d2 \"He\\\"s here\", d3 \"She said \\\"OK\\\"\", "
            + "s1 'It\\'s OK', s2 'He\\'s fine', s3 'She said \\'Hello\\'', empty_key '', non_empty 'value'));";
    AddStorageEngineStatement statementQuotes =
        (AddStorageEngineStatement) TestUtils.buildStatement(addStorageEngineStrQuotes);

    assertEquals(1, statementQuotes.getEngines().size());
    Map<String, String> extraQuotes = new HashMap<>();
    extraQuotes.put("engine", "mysql");
    extraQuotes.put("schema_prefix", "test\"value");
    extraQuotes.put("d1", "Say \"Hello\"");
    extraQuotes.put("d2", "He\"s here");
    extraQuotes.put("d3", "She said \"OK\"");
    extraQuotes.put("s1", "It's OK");
    extraQuotes.put("s2", "He's fine");
    extraQuotes.put("s3", "She said 'Hello'");
    extraQuotes.put("empty_key", "");
    extraQuotes.put("non_empty", "value");
    StorageEngine engineQuotes =
        new StorageEngine("127.0.0.1", 3309, StorageEngineType.relational, extraQuotes);
    assertEquals(engineQuotes, statementQuotes.getEngines().get(0));

    // ========== 测试用例 2: 多个存储引擎、等号混合 ==========
    String addStorageEngineStrMultipleMixed =
        "ADD STORAGEENGINE (\"127.0.0.1\", 6667, \"iotdb12\", OPTIONS (username = 'root', password 'root')), "
            + "('127.0.0.1', 6668, 'influxdb', OPTIONS (key1 'val1', key2 = 'val2'));";
    AddStorageEngineStatement statementMultipleMixed =
        (AddStorageEngineStatement) TestUtils.buildStatement(addStorageEngineStrMultipleMixed);

    assertEquals(2, statementMultipleMixed.getEngines().size());
    Map<String, String> extra09 = new HashMap<>();
    extra09.put("username", "root");
    extra09.put("password", "root");
    StorageEngine engine09 =
        new StorageEngine("127.0.0.1", 6667, StorageEngineType.iotdb12, extra09);

    Map<String, String> extra10 = new HashMap<>();
    extra10.put("key1", "val1");
    extra10.put("key2", "val2");
    StorageEngine engine10 =
        new StorageEngine("127.0.0.1", 6668, StorageEngineType.influxdb, extra10);

    assertEquals(engine09, statementMultipleMixed.getEngines().get(0));
    assertEquals(engine10, statementMultipleMixed.getEngines().get(1));

    // ========== 测试用例 3: StringEscapeUtil 仅转义界定引号 \' ==========
    String addStorageEngineStrWithAllEscapes =
        "ADD STORAGEENGINE ('127.0.0.1', 3315, 'relational', OPTIONS ("
            + "path 'C:\\\\Users\\\\test\\\\file.txt', tab 'col1\\tcol2', null_char 'text\\0end', unicode '\\u4F60\\u597D', quote 'It\\'s OK', "
            + "schema_prefix ',\\n\\r\\f\\b\\\"\\'\\u0041', "
            + "newline '\\n', carriage '\\r', formfeed '\\f', backspace '\\b', "
            + "backslash '\\\\'));";
    AddStorageEngineStatement statementWithAllEscapes =
        (AddStorageEngineStatement) TestUtils.buildStatement(addStorageEngineStrWithAllEscapes);

    assertEquals(1, statementWithAllEscapes.getEngines().size());
    Map<String, String> extra15 = new HashMap<>();
    extra15.put("path", "C:\\\\Users\\\\test\\\\file.txt");
    extra15.put("tab", "col1\\tcol2");
    extra15.put("null_char", "text\\0end");
    extra15.put("unicode", "\\u4F60\\u597D");
    extra15.put("quote", "It's OK");
    extra15.put("schema_prefix", ",\\n\\r\\f\\b\\\"'\\u0041");
    extra15.put("newline", "\\n");
    extra15.put("carriage", "\\r");
    extra15.put("formfeed", "\\f");
    extra15.put("backspace", "\\b");
    extra15.put("backslash", "\\\\");
    StorageEngine actual = statementWithAllEscapes.getEngines().get(0);
    assertEquals("127.0.0.1", actual.getIp());
    assertEquals(3315, actual.getPort());
    assertEquals(StorageEngineType.relational, actual.getType());
    assertEquals(extra15, actual.getExtraParams());
  }

  @Test
  public void testParseTimeWithUnit() {
    String insertStr =
        "INSERT INTO a.b (key, c) values "
            + "(1, 1), "
            + "(2ns, 2), "
            + "(3us, 3), "
            + "(4ms, 4), "
            + "(5s, 5);";
    InsertStatement insertStatement = (InsertStatement) TestUtils.buildStatement(insertStr);

    List<Long> expectedTimes = Arrays.asList(1L, 2L, 3000L, 4000000L, 5000000000L);
    assertEquals(expectedTimes, insertStatement.getKeys());

    String queryStr =
        "SELECT AVG(c) FROM a.b WHERE c > 10 AND c < 1ms OVER WINDOW (size 10 IN [1s, 2s));";
    UnarySelectStatement selectStatement =
        (UnarySelectStatement) TestUtils.buildStatement(queryStr);

    assertEquals(
        "((a.b.c > 10 && a.b.c < 1000000) && key >= 1000000000 && key < 2000000000)",
        selectStatement.getFilter().toString());

    assertEquals(1000000000L, selectStatement.getStartKey());
    assertEquals(2000000000L, selectStatement.getEndKey());
    assertEquals(10L, selectStatement.getPrecision());
  }

  @Test
  public void testJoin() {
    String joinStr = "SELECT * FROM cpu1, cpu2;";
    UnarySelectStatement selectStatement = (UnarySelectStatement) TestUtils.buildStatement(joinStr);

    assertEquals(2, selectStatement.getFromParts().size());
    assertEquals("cpu1", selectStatement.getFromParts().get(0).getPrefix());
    assertEquals("cpu2", selectStatement.getFromParts().get(1).getPrefix());

    JoinCondition joinCondition =
        new JoinCondition(JoinType.CrossJoin, null, Collections.emptyList());
    assertEquals(joinCondition, selectStatement.getFromParts().get(1).getJoinCondition());

    joinStr = "SELECT * FROM cpu1, cpu2, cpu3;";
    selectStatement = (UnarySelectStatement) TestUtils.buildStatement(joinStr);

    assertEquals(3, selectStatement.getFromParts().size());
    assertEquals("cpu1", selectStatement.getFromParts().get(0).getPrefix());
    assertEquals("cpu2", selectStatement.getFromParts().get(1).getPrefix());
    assertEquals("cpu3", selectStatement.getFromParts().get(2).getPrefix());

    joinCondition = new JoinCondition(JoinType.CrossJoin, null, Collections.emptyList());
    assertEquals(joinCondition, selectStatement.getFromParts().get(1).getJoinCondition());

    joinCondition = new JoinCondition(JoinType.CrossJoin, null, Collections.emptyList());
    assertEquals(joinCondition, selectStatement.getFromParts().get(2).getJoinCondition());

    joinStr = "SELECT * FROM cpu1 LEFT JOIN cpu2 ON cpu1.usage = cpu2.usage;";
    selectStatement = (UnarySelectStatement) TestUtils.buildStatement(joinStr);

    assertEquals(2, selectStatement.getFromParts().size());
    assertEquals("cpu1", selectStatement.getFromParts().get(0).getPrefix());
    assertEquals("cpu2", selectStatement.getFromParts().get(1).getPrefix());

    joinCondition =
        new JoinCondition(
            JoinType.LeftOuterJoin,
            new PathFilter("cpu1.usage", Op.E, "cpu2.usage"),
            Collections.emptyList());
    assertEquals(joinCondition, selectStatement.getFromParts().get(1).getJoinCondition());

    joinStr = "SELECT * FROM cpu1 RIGHT OUTER JOIN cpu2 USING usage;";
    selectStatement = (UnarySelectStatement) TestUtils.buildStatement(joinStr);

    assertEquals(2, selectStatement.getFromParts().size());
    assertEquals("cpu1", selectStatement.getFromParts().get(0).getPrefix());
    assertEquals("cpu2", selectStatement.getFromParts().get(1).getPrefix());

    joinCondition =
        new JoinCondition(JoinType.RightOuterJoin, null, Collections.singletonList("usage"));
    assertEquals(joinCondition, selectStatement.getFromParts().get(1).getJoinCondition());

    joinStr = "SELECT * FROM cpu1 FULL OUTER JOIN cpu2 ON cpu1.usage = cpu2.usage;";
    selectStatement = (UnarySelectStatement) TestUtils.buildStatement(joinStr);

    assertEquals(2, selectStatement.getFromParts().size());
    assertEquals("cpu1", selectStatement.getFromParts().get(0).getPrefix());
    assertEquals("cpu2", selectStatement.getFromParts().get(1).getPrefix());

    joinCondition =
        new JoinCondition(
            JoinType.FullOuterJoin,
            new PathFilter("cpu1.usage", Op.E, "cpu2.usage"),
            Collections.emptyList());
    assertEquals(joinCondition, selectStatement.getFromParts().get(1).getJoinCondition());

    joinStr = "SELECT * FROM cpu1 JOIN cpu2 ON cpu1.usage = cpu2.usage;";
    selectStatement = (UnarySelectStatement) TestUtils.buildStatement(joinStr);

    assertEquals(2, selectStatement.getFromParts().size());
    assertEquals("cpu1", selectStatement.getFromParts().get(0).getPrefix());
    assertEquals("cpu2", selectStatement.getFromParts().get(1).getPrefix());

    joinCondition =
        new JoinCondition(
            JoinType.InnerJoin,
            new PathFilter("cpu1.usage", Op.E, "cpu2.usage"),
            Collections.emptyList());
    assertEquals(joinCondition, selectStatement.getFromParts().get(1).getJoinCondition());

    joinStr = "SELECT * FROM cpu1 INNER JOIN cpu2 USING usage;";
    selectStatement = (UnarySelectStatement) TestUtils.buildStatement(joinStr);

    assertEquals(2, selectStatement.getFromParts().size());
    assertEquals("cpu1", selectStatement.getFromParts().get(0).getPrefix());
    assertEquals("cpu2", selectStatement.getFromParts().get(1).getPrefix());

    joinCondition = new JoinCondition(JoinType.InnerJoin, null, Collections.singletonList("usage"));
    assertEquals(joinCondition, selectStatement.getFromParts().get(1).getJoinCondition());
  }

  @Test
  public void testPathsComparedWithSubQueryAreRead() {
    // v没有出现在SELECT中，只与子查询比较，也必须从表中读取
    String correlated = "(SELECT MAX(v) FROM ta AS i WHERE i.k = %s.k)";
    for (String condition :
        Arrays.asList(
            "v >= %s",
            "%s <= v",
            "v + 1 > %s",
            "%s < v + 1",
            "v IN %s",
            "v NOT IN %s",
            "v + 1 IN %s",
            "v > SOME %s",
            "v + 1 > ALL %s",
            "x = 1 AND v > %s",
            "NOT (v > %s)")) {
      for (String table : Arrays.asList("ta", "ta AS o")) {
        String alias = table.substring(table.length() - 1).equals("o") ? "o" : "ta";
        String sql =
            "SELECT k FROM "
                + table
                + " WHERE "
                + String.format(condition, String.format(correlated, alias))
                + ";";
        UnarySelectStatement statement = (UnarySelectStatement) TestUtils.buildStatement(sql);
        Set<String> expected = new HashSet<>(Arrays.asList("ta.k", "ta.v"));
        if (condition.contains("x = 1")) {
          expected.add("ta.x");
        }
        assertEquals(sql, expected, statement.getPathSet());
      }
    }
  }

  @Test
  public void testSubQueryColumnNamedLikeOuterColumn() {
    // 子查询和外层都输出ta.k，条件中必须能区分两侧的列
    assertEquals(new PathFilter("ta.k", Op.E, "&sub0"), joinFilter("k IN (SELECT k FROM ta)"));
    assertEquals(new PathFilter("ta.k", Op.E, "&sub0"), joinFilter("k NOT IN (SELECT k FROM ta)"));
    assertEquals(new PathFilter("ta.k", Op.L, "&sub0"), joinFilter("k < ANY (SELECT k FROM ta)"));
    assertEquals(new PathFilter("ta.k", Op.L, "&sub0"), joinFilter("k >= ALL (SELECT k FROM ta)"));
    assertEquals(
        new ValueFilter("&sub0", Op.E, new Value(6L)), joinFilter("6 IN (SELECT k FROM ta)"));
    // UNION的列名取自左侧
    assertEquals(
        new PathFilter("ta.k", Op.E, "&sub0"),
        joinFilter("k IN (SELECT k FROM ta UNION SELECT w FROM tb)"));

    UnarySelectStatement statement = parseWhere("k = (SELECT k FROM ta WHERE ta.v = 6)");
    assertEquals(new PathFilter("ta.k", Op.E, "&sub0"), statement.getFilter());
    assertEquals("&sub0", subQueryAlias(statement, 0));
  }

  @Test
  public void testSubQueryAliasNamedLikeOuterColumn() {
    String sql =
        "SELECT c1 FROM (SELECT k AS c1 FROM ta) WHERE c1 IN (SELECT k AS c1 FROM tb) AND c1 IN (SELECT k AS c2 FROM tb);";
    UnarySelectStatement statement = (UnarySelectStatement) TestUtils.buildStatement(sql);
    assertEquals("&sub0", subQueryAlias(statement, 0));
    // 没有同名的列时，保留用户指定的别名
    assertEquals("c2", subQueryAlias(statement, 1));
  }

  @Test
  public void testScalarSubQueriesWithSameColumn() {
    // 标量子查询的列在连接后会保留下来，后面的子查询不能再使用相同的列名
    String subQuery = "(SELECT MIN(w) FROM tb WHERE tb.k > %d)";
    UnarySelectStatement statement =
        parseWhere("k > " + String.format(subQuery, 1) + " AND v < " + String.format(subQuery, 2));
    assertEquals(
        new HashSet<>(Arrays.asList("ta.k", "min(tb.w)", "ta.v", "&sub0")),
        new HashSet<>(FilterUtils.getAllPathsFromFilter(statement.getFilter())));

    statement = parseWhere(String.format(subQuery, 1) + " < " + String.format(subQuery, 2));
    assertEquals(new PathFilter("min(tb.w)", Op.L, "&sub0"), statement.getFilter());
  }

  @Test
  public void testSubQueryColumnNamedLikeAggregate() {
    UnarySelectStatement statement = parseHaving("SUM(v) > (SELECT SUM(v) FROM ta WHERE ta.k = 6)");
    assertEquals(new PathFilter("sum(ta.v)", Op.G, "&sub0"), statement.getHavingFilter());

    // SUM(v) * 2与外层的SUM(v)不同名
    statement = parseHaving("SUM(v) > (SELECT SUM(v) * 2 FROM ta)");
    SelectStatement subQuery = statement.getHavingSubQueryParts().get(0).getSubQuery();
    assertFalse(subQuery.getExpressions().get(0).hasAlias());

    statement = parseHaving("SUM(v) > (SELECT SUM(w) FROM tb)");
    assertEquals(new PathFilter("sum(ta.v)", Op.G, "sum(tb.w)"), statement.getHavingFilter());
  }

  @Test
  public void testSubQueryColumnWithDifferentName() {
    assertEquals(new PathFilter("ta.k", Op.E, "tb.k"), joinFilter("k IN (SELECT k FROM tb)"));
    assertEquals(new PathFilter("ta.k", Op.E, "c"), joinFilter("k IN (SELECT k AS c FROM ta)"));
    assertEquals(
        new PathFilter("ta.k", Op.E, "max(ta.k)"),
        parseWhere("k = (SELECT MAX(k) FROM ta)").getFilter());
  }

  @Test
  public void testComparedColumnIsFreeVariableOnlyWhenCorrelated() {
    for (String condition :
        Arrays.asList("v IN %s", "v NOT IN %s", "v > ANY %s", "v + 1 <= ALL %s")) {
      // 子查询中的ta.v是它自己的列，不是外层的列
      assertEquals(
          Collections.emptyList(),
          freeVariables(String.format(condition, "(SELECT k FROM ta WHERE ta.v > 5)")));
      assertEquals(
          Collections.emptyList(),
          freeVariables(String.format(condition, "(SELECT w FROM tb WHERE tb.k > 5)")));

      String column = condition.contains("+") ? "ta.v + 1" : "ta.v";
      assertEquals(
          new HashSet<>(Arrays.asList("ta.k", column)),
          new HashSet<>(
              freeVariables(String.format(condition, "(SELECT w FROM tb WHERE tb.k = ta.k)"))));
    }
  }

  private static List<String> freeVariables(String condition) {
    return parseWhere(condition).getWhereSubQueryParts().get(0).getSubQuery().getFreeVariables();
  }

  private static Filter joinFilter(String condition) {
    return parseWhere(condition).getWhereSubQueryParts().get(0).getJoinCondition().getFilter();
  }

  private static String subQueryAlias(UnarySelectStatement statement, int index) {
    SelectStatement subQuery = statement.getWhereSubQueryParts().get(index).getSubQuery();
    return subQuery.getExpressions().get(0).getAlias();
  }

  @Test
  public void testPathsInExpressionFilterAreRead() {
    for (String from : Arrays.asList("ta", "ta AS o")) {
      String sql = "SELECT k FROM " + from + " WHERE v + x > 20;";
      UnarySelectStatement statement = (UnarySelectStatement) TestUtils.buildStatement(sql);
      assertEquals(
          sql, new HashSet<>(Arrays.asList("ta.k", "ta.v", "ta.x")), statement.getPathSet());
    }
  }

  @Test
  public void testConstantComparedWithScalarSubQuery() {
    // 条件中子查询的列在左侧，常量在右侧，因此常量写在左边时要调换方向
    String[][] operators = {
      {">", "<"}, {">=", "<="}, {"<", ">"}, {"<=", ">="}, {"=", "="}, {"!=", "!="}
    };
    for (String from : Arrays.asList("tb", "tb WHERE tb.k = ta.k")) {
      String subQuery = "(SELECT MAX(w) FROM " + from + ")";
      for (String[] operator : operators) {
        Filter expected = new ValueFilter("max(tb.w)", Op.str2Op(operator[1]), new Value(100L));

        String condition = "100 " + operator[0] + " " + subQuery;
        assertEquals(condition, expected, parseWhere(condition).getFilter());
        assertEquals(condition, expected, parseHaving(condition).getHavingFilter());

        condition = subQuery + " " + operator[1] + " 100";
        assertEquals(condition, expected, parseWhere(condition).getFilter());
        assertEquals(condition, expected, parseHaving(condition).getHavingFilter());
      }
    }
  }

  @Test
  public void testConstantComparedWithQuantifiedSubQuery() {
    // ALL使用取反的条件和anti join表示
    String[][] operators = {
      {">", "<", ">="},
      {">=", "<=", ">"},
      {"<", ">", "<="},
      {"<=", ">=", "<"},
      {"=", "=", "!="},
      {"!=", "!=", "="}
    };
    for (String[] operator : operators) {
      for (String quantifier : Arrays.asList("SOME", "ANY", "ALL")) {
        String condition = "100 " + operator[0] + " " + quantifier + " (SELECT w FROM tb)";
        boolean isAll = quantifier.equals("ALL");
        Op op = Op.str2Op(isAll ? operator[2] : operator[1]);
        Filter expected = new ValueFilter("tb.w", op, new Value(100L));

        for (SubQueryFromPart part :
            Arrays.asList(
                parseWhere(condition).getWhereSubQueryParts().get(0),
                parseHaving(condition).getHavingSubQueryParts().get(0))) {
          assertEquals(condition, expected, part.getJoinCondition().getFilter());
          assertEquals(condition, isAll, part.getJoinCondition().isAntiJoin());
        }
      }
    }
  }

  @Test
  public void testOuterColumnInHavingOfSubQuery() {
    // 每组依次为：HAVING条件、条件中的列、来自外层查询的列
    String[][] cases = {
      {"MAX(v) > o.v", "[max(i.v), o.v]", "[o.k, o.v]"},
      {"o.v + 15 < MAX(v)", "[max(i.v), o.v]", "[o.k, o.v]"},
      {"k = o.x", "[i.k, o.x]", "[o.k, o.x]"},
      {"o.v > 5", "[o.v]", "[o.k, o.v]"},
      {"o.v IN (5, 10)", "[o.v]", "[o.k, o.v]"},
      // 当前查询的列仍然可以省略前缀
      {"k > 1", "[i.k]", "[o.k]"},
      {"MAX(v) > 1", "[max(i.v)]", "[o.k]"},
      // 列名与外层查询的别名相同时，优先作为当前查询的列
      {"o.y > 1", "[i.o.y]", "[o.k]"},
      {"MAX(o.v) > 1", "[max(i.o.v)]", "[o.k]"},
      {"MAX(o.v) IN (1, 2)", "[max(i.o.v)]", "[o.k]"},
      {"z.v > 1", "[i.z.v]", "[o.k]"}
    };
    for (String[] testCase : cases) {
      UnarySelectStatement subQuery =
          parseSubQuery(
              "SELECT MAX(v), MAX(o.v) FROM ta AS i WHERE i.k = o.k GROUP BY k, o.y HAVING "
                  + testCase[0]);
      assertEquals(testCase[0], testCase[1], columnsOf(subQuery.getHavingFilter()).toString());
      Set<String> freeVariables = new TreeSet<>(subQuery.getFreeVariables());
      assertEquals(testCase[0], testCase[2], freeVariables.toString());
    }
  }

  @Test
  public void testColumnOfOutermostQueryInHaving() {
    UnarySelectStatement middle =
        parseSubQuery(
            "SELECT w FROM tb AS j WHERE EXISTS "
                + "(SELECT MAX(v) FROM ta AS i WHERE i.k = j.k GROUP BY k HAVING MAX(v) > o.v)");
    UnarySelectStatement inner =
        (UnarySelectStatement) middle.getWhereSubQueryParts().get(0).getSubQuery();
    assertEquals("[max(i.v), o.v]", columnsOf(inner.getHavingFilter()).toString());
    assertEquals("[j.k, o.v]", new TreeSet<>(inner.getFreeVariables()).toString());
    assertEquals("[o.v]", middle.getFreeVariables().toString());
  }

  @Test
  public void testOuterColumnInJoinConditionOfSubQuery() {
    UnarySelectStatement subQuery =
        parseSubQuery("SELECT i.v FROM ta AS i JOIN tb AS j ON i.k = j.k AND i.k = o.k");
    assertEquals("[o.k]", subQuery.getFreeVariables().toString());

    // 派生表的列不是外层查询的列
    subQuery =
        parseSubQuery("SELECT i.v FROM ta AS i JOIN (SELECT k FROM tb) AS j ON i.k = j.tb.k");
    assertEquals("[]", subQuery.getFreeVariables().toString());
  }

  /** 条件中使用的列，聚合函数按结果列名计算 */
  private static Set<String> columnsOf(Filter filter) {
    Set<String> columns = new TreeSet<>();
    if (filter instanceof ExprFilter) {
      for (Expression expression :
          Arrays.asList(
              ((ExprFilter) filter).getExpressionA(), ((ExprFilter) filter).getExpressionB())) {
        columns.addAll(columnsOf(expression));
      }
    } else {
      columns.addAll(FilterUtils.getAllPathsFromFilter(filter));
    }
    return columns;
  }

  private static Set<String> columnsOf(Expression expression) {
    if (expression instanceof BinaryExpression) {
      Set<String> columns = columnsOf(((BinaryExpression) expression).getLeftExpression());
      columns.addAll(columnsOf(((BinaryExpression) expression).getRightExpression()));
      return columns;
    }
    return expression instanceof ConstantExpression
        ? new TreeSet<>()
        : new TreeSet<>(Collections.singleton(expression.getColumnName()));
  }

  @Test
  public void testCorrelatedColumnsAreReadByOuterQuery() {
    // o.x只在子查询中使用。外层查询按自己的列选择分片，不包含ta.x时，ta.x在其他分片就读不到
    String[] queries = {
      "SELECT k FROM ta AS o WHERE EXISTS (SELECT w FROM tb AS i WHERE i.x = o.x);",
      "SELECT k, (SELECT SUM(w) FROM tb AS i WHERE i.x = o.x) FROM ta AS o;",
      "SELECT k FROM ta AS o GROUP BY k HAVING k > (SELECT MAX(w) FROM tb AS i WHERE i.x = o.x);",
      // 最内层的子查询使用最外层的列
      "SELECT k FROM ta AS o WHERE EXISTS (SELECT w FROM tb AS j WHERE EXISTS "
          + "(SELECT v FROM tc AS i WHERE i.k = j.k AND i.x = o.x));",
      // 没有别名
      "SELECT k FROM ta WHERE EXISTS (SELECT w FROM tb WHERE tb.x = ta.x);"
    };
    for (String query : queries) {
      UnarySelectStatement statement = (UnarySelectStatement) TestUtils.buildStatement(query);
      assertEquals(query, "[ta.k, ta.x]", new TreeSet<>(statement.getPathSet()).toString());
    }

    // 中间一层的查询读取自己被使用的列，不读取外层的列
    UnarySelectStatement middle =
        (UnarySelectStatement)
            ((UnarySelectStatement) TestUtils.buildStatement(queries[3]))
                .getWhereSubQueryParts()
                .get(0)
                .getSubQuery();
    assertEquals("[tb.k, tb.w]", new TreeSet<>(middle.getPathSet()).toString());
  }

  /** 外层查询为SELECT k FROM ta AS o */
  private static UnarySelectStatement parseSubQuery(String subQuery) {
    return (UnarySelectStatement)
        ((UnarySelectStatement)
                TestUtils.buildStatement("SELECT k FROM ta AS o WHERE EXISTS (" + subQuery + ");"))
            .getWhereSubQueryParts()
            .get(0)
            .getSubQuery();
  }

  private static UnarySelectStatement parseWhere(String condition) {
    return (UnarySelectStatement)
        TestUtils.buildStatement("SELECT k FROM ta WHERE " + condition + ";");
  }

  private static UnarySelectStatement parseHaving(String condition) {
    return (UnarySelectStatement)
        TestUtils.buildStatement("SELECT k, SUM(v) FROM ta GROUP BY k HAVING " + condition + ";");
  }
}
