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
package cn.edu.tsinghua.iginx.filesystem;

import static cn.edu.tsinghua.iginx.thrift.ColumnRole.ROW_KEY;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.VALUE;
import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.exception.StatusCode;
import cn.edu.tsinghua.iginx.thrift.ColumnRole;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.thrift.ExecuteSqlResp;
import cn.edu.tsinghua.iginx.utils.ByteUtils;
import cn.edu.tsinghua.iginx.utils.RpcUtils;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.stream.Collectors;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** What a query may do with the row key, and what it returns. */
public class KeyQueryIT {
  @ClassRule public static final EmbeddedIginx IGINX = new EmbeddedIginx();
  @ClassRule public static final TemporaryFolder READ_ONLY = new TemporaryFolder();

  private static final String[] SPELLINGS = {
    "key", "keY", "kEy", "kEY", "Key", "KeY", "KEy", "KEY"
  };

  @BeforeClass
  public static void insert() {
    table("numeric", "1 7", row(1, 100, 200), row(2, 300, 400));
    table(
        "a",
        "key KEY KeY v g",
        row(1, 4, 41, 401, 10, 1),
        row(2, 7, 42, 402, 10, 1),
        row(4, 1, 44, 404, 20, 2),
        row(7, 2, 47, 407, 10, 2));
    table("b", "key p g", row(2, 1, 1, 1), row(4, 4, 7, 9), row(6, 7, 7, 2), row(8, 8, 9, 2));
    table("plain", "v", row(1, 10), row(2, 10), row(4, 20), row(7, 10));
    table("nested", "key KEY t.key t.KEY t.t.key", row(1, 4, 41, 99, 98, 97));
    table(
        "r",
        "key KEY v r.key r.KEY r.KeY r.v",
        row(1, 4, 41, 10, 9, 91, 901, 30),
        row(2, 7, 42, 10, 3, 32, 302, 20));
    table("ja", "key KEY v", row(50, 9, 500, 100), row(150, 8, 50, 200));
    table("jb", "v", row(150, 200), row(250, 300));
    table("jb_shift", "v", row(151, 200), row(250, 300));
    table("jc", "v", row(20, 100), row(300, 300));
    table("jd", "_KEY __KEY _key v", row(-1, 10, 20, 30, 100));
    table(
        "nk",
        "v key",
        row(-2, 10, 11),
        row(-1, 20, 12),
        row(0, 30, 13),
        row(1, 40, 14),
        row(2, 50, 15));
    table("nh", "v", row(-1, 20), row(0, 30), row(2, 50));
    table("nj", "v", row(-3, 40), row(-1, 20), row(3, 10));
    table("us.d1", "s1 s2", row(0, 0, 1), row(1, 1, 2));
    table("test.a", "b", row(1, 31), row(2, 11));
    table("test.b", "b", row(1, 21), row(2, 31), row(3, 41));
    table("sparse", "x y", row(1, 10, null), row(2, 20, 30), row(3, null, 40));
    table(
        "ka",
        "key keY KEY KeY",
        row(1, 2, 3, 8, 12),
        row(2, 1, 6, 7, 11),
        row(3, 11, 1, 7, 14),
        row(4, 14, 6, 1, 15),
        row(5, 15, 13, 17, 1));
    table(
        "kb",
        "key keY KEY KeY",
        row(2, 2, 6, 7, 12),
        row(4, 11, 6, 8, 14),
        row(6, 4, 5, 3, 1),
        row(8, 20, 20, 20, 21));
    table("kn", "keY KEY", row(1, null, 1), row(2, 1, null), row(3, 3, 2));
    table("kp.key", "keY KEY", row(1, 31, 41));
    table(
        "big",
        "v",
        row(Long.MIN_VALUE + 1, 1),
        row(0, 2),
        row(9007199254740992L, 3),
        row(9007199254740993L, 4),
        row(Long.MAX_VALUE - 1, 5));
    eightSpellings("wide");
    eightSpellings("shifted");
    IGINX.query(
        "INSERT INTO tagged(KEY,`key`,tagged.`key`[site=A],tagged.`key`[site=B]) VALUES (1,4,9,19);");
    IGINX.query("INSERT INTO jtag(KEY,___KEY[site=A],v) VALUES (-1,40,100);");
  }

  private static Object[] row(Object... cells) {
    for (int i = 0; i < cells.length; i++) {
      if (cells[i] instanceof Integer) {
        cells[i] = ((Integer) cells[i]).longValue();
      }
    }
    return cells;
  }

  private static String quote(String path) {
    return Arrays.stream(path.split("\\."))
        .map(s -> "`" + s + "`")
        .collect(Collectors.joining("."));
  }

  private static void table(String path, String names, Object[]... data) {
    String columns =
        Arrays.stream(names.split(" "))
            .map(name -> "," + quote(name))
            .collect(Collectors.joining());
    String rows =
        Arrays.stream(data)
            .map(
                row ->
                    Arrays.stream(row)
                        .map(cell -> cell == null ? "NULL" : cell.toString())
                        .collect(Collectors.joining(",", "(", ")")))
            .collect(Collectors.joining(","));
    IGINX.query("INSERT INTO " + quote(path) + "(KEY" + columns + ") VALUES " + rows + ";");
  }

  // Every ordinary column contains exactly one 1, with a different shift on the right.
  private static void eightSpellings(String path) {
    Object[][] data = new Object[9][9];
    for (int r = 1; r <= 9; r++) {
      data[r - 1][0] = (long) r;
      for (int i = 1; i <= 8; i++) {
        int source = path.equals("wide") ? r : 1 + (r + 2 * i - 1) % 9;
        data[r - 1][i] = source == i + 1 ? 1L : 100L * i + source;
      }
    }
    table(path, String.join(" ", SPELLINGS), data);
  }

  /** The columns as in the layout that {@link #result} takes, and the rows. */
  private static ExecuteSqlResp query(String sql) {
    return IGINX.query(sql + ";");
  }

  // K: independent key. Other labels: values.
  private static List<List<Object>> result(String sql, String layout) {
    ExecuteSqlResp result = query(sql);
    List<ColumnRole> roles = new ArrayList<>();
    List<String> names = new ArrayList<>();
    List<DataType> types = new ArrayList<>();
    for (String label : layout.split(" ")) {
      if (label.equals("K")) {
        roles.add(ROW_KEY);
      } else {
        roles.add(VALUE);
        String[] parts = label.split(":");
        names.add(parts[0]);
        types.add(parts.length == 1 ? DataType.LONG : DataType.valueOf(parts[1]));
      }
    }
    assertEquals(sql, names, result.getPaths());
    assertEquals(sql, roles, result.getColumnRoles());
    assertEquals(sql, roles.contains(ROW_KEY), result.isHasRowKey());
    if (!result.getQueryDataSet().getValuesList().isEmpty()) {
      assertEquals(sql, types, result.getDataTypeList());
    }
    List<List<Object>> values =
        ByteUtils.getValuesFromBufferAndBitmaps(
            result.getDataTypeList(),
            result.getQueryDataSet().getValuesList(),
            result.getQueryDataSet().getBitmapList());
    long[] keys =
        result.isHasRowKey() ? ByteUtils.getLongArrayFromByteArray(result.getKeys()) : null;
    List<List<Object>> rows = new ArrayList<>();
    for (int i = 0; i < values.size(); i++) {
      List<Object> visible = new ArrayList<>();
      int field = 0;
      for (ColumnRole role : roles) {
        visible.add(role == ROW_KEY ? (Object) keys[i] : values.get(i).get(field++));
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

  private static void check(String sql, String layout, Object[]... expected) {
    assertEquals(sql, counts(records(expected)), counts(result(sql, layout)));
  }

  private static void ordered(String sql, String layout, Object[]... expected) {
    assertEquals(sql, records(expected), result(sql, layout));
  }

  private static Object[][] keyRows(long[] keys) {
    Object[][] rows = new Object[keys.length][];
    for (int i = 0; i < keys.length; i++) {
      rows[i] = row(keys[i]);
    }
    return rows;
  }

  private static void keys(String sql, long... expected) {
    check(sql, "K", keyRows(expected));
  }

  private static void sortedKeys(String sql, long... expected) {
    ordered(sql, "K", keyRows(expected));
  }

  /** Which columns belong to a result without rows depends on the stored data. */
  private static void empty(String sql) {
    assertEquals(sql, 0, query(sql).getQueryDataSet().getValuesList().size());
  }

  private static void rejected(String sql, String... diagnostics) {
    ExecuteSqlResp result = IGINX.execute(sql + ";");
    assertNotEquals(sql, RpcUtils.SUCCESS.code, result.getStatus().code);
    for (String diagnostic : diagnostics) {
      assertTrue(
          sql + ": " + result.getStatus().message, result.getStatus().message.contains(diagnostic));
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
      String sql = "SELECT n FROM (" + inner + ") WHERE KeY > 0";
      rejected(sql, "does not have a row key");
    }
  }

  @Test
  public void defaultLabelsPreserveReferenceRoles() {
    check("SELECT MIN(keY),MAX(`KEY`) FROM a", "min(KEY) max(a.KEY)", row(1, 47));
    check("SELECT MAX(r.KEY),MAX(r.key) FROM r", "max(r.r.KEY) max(r.r.key)", row(91, 9));
    // The same labels as in queries without a row key, e.g. a.v + 1.
    for (String[] item :
        new String[][] {
          {"kEy+1", "KEY + 1"},
          {"`key`+1", "a.key + 1"},
          {"(KEY+v)*2", "(KEY + a.v) × 2"},
          {"-(v-0.5)/`KEY`", "- (a.v - 0.50000) ÷ a.KEY"},
          {"(v%3)", "(a.v % 3)"},
        }) {
      String sql = "SELECT KEY," + item[0] + " FROM a";
      assertEquals(sql, Collections.singletonList(item[1]), query(sql).getPaths());
    }
  }

  @Test
  public void clockIsStableBeforePredicateReduction() {
    keys("SELECT KEY FROM a WHERE NOW()=NOW()", 1, 2, 4, 7);
    keys("SELECT KEY FROM a WHERE KEY IN (SELECT p FROM b)", 1, 7);
    keys("SELECT KEY FROM a WHERE KEY IN (SELECT b.p FROM b)");
  }

  @Test
  public void metadataUsesExplicitValuesRatherThanImplicitOrParsedKeys() {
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
    check("SELECT a.v,b.p FROM a CROSS JOIN b WHERE KEY=1", "a.v b.p");
    check("SELECT a.v,b.p FROM a CROSS JOIN b WHERE (KEY)=1", "a.v b.p");
    String replaced = " FROM (SELECT KEY AS id,v AS KEY FROM a WHERE KEY=1) AS s";
    check("SELECT KEY,id" + replaced, "K s.id", row(10, 1));
    // With a prefix it is an ordinary column, which does not exist here.
    keys("SELECT s.KEY" + replaced);
  }

  @Test
  public void keySpellingsAreIndependentOfColumnPresenceAndProjectionOrder() {
    for (int i = 0; i < SPELLINGS.length; i++) {
      String first = SPELLINGS[i];
      keys("SELECT " + first + " FROM plain", 1, 2, 4, 7);
      long value = 100L * (i + 1) + 1;
      check(
          "SELECT ((a." + first + ")),a.`" + first + "` FROM (SELECT * FROM wide) AS a WHERE KEY=1",
          "K ((a." + first + ")) a." + first,
          row(1, value, value));
      keys("SELECT plain." + first + " FROM plain WHERE KEY<0");
      keys("SELECT wide." + first + " FROM wide WHERE KEY=1");
      keys("SELECT wide.`" + first + "` FROM wide WHERE KEY=1");
      keys("SELECT KEY FROM ka WHERE " + first + "=1", 1);
      for (String second : SPELLINGS) {
        check(
            "SELECT `key`, " + first + ", `key` AS x, " + second + " AS y FROM a WHERE KEY=1",
            "a.key K x y",
            row(4, 1, 4, 1));
      }
    }
    check("SELECT v FROM a WHERE KEY=1", "K a.v", row(1, 10));
    check("SELECT key,v FROM a WHERE KEY=1", "K a.v", row(1, 10));
    check("SELECT v,v AS x,(KeY) FROM a WHERE KEY=1", "a.v x K", row(10, 10, 1));
    check("SELECT `key`,`KEY`,`KeY` FROM a WHERE KEY=1", "K a.key a.KEY a.KeY", row(1, 4, 41, 401));
    check(
        "SELECT a.key,a.`key` AS x,a.KEY,a.KeY FROM (SELECT * FROM a) AS a WHERE KEY=1",
        "K a.key x a.KEY a.KeY",
        row(1, 4, 4, 41, 401));
    check("SELECT `key` AS KEY,`KEY` FROM a WHERE KEY=1", "K a.KEY", row(4, 41));
    check("SELECT KEY AS `key`,`KEY` FROM a WHERE KEY=1", "a.key a.KEY", row(1, 41));
    check(
        "SELECT `key`,`KEY`,t.key,t.KEY,t.t.key FROM nested AS t",
        "K t.key t.KEY t.t.key t.t.KEY t.t.t.key",
        row(1, 4, 41, 99, 98, 97));
    empty("SELECT `key`,key FROM a WHERE KEY<0");
    check(
        "SELECT key,`key`,`keY`,`KEY`,`KeY` FROM ka WHERE KeY=1",
        "K ka.key ka.keY ka.KEY ka.KeY",
        row(1, 2, 3, 8, 12));
  }

  @Test
  public void singlePathAlwaysTreatsTheWholeOrdinaryNameAsASuffix() {
    check("SELECT r.key FROM r", "K r.r.key", row(1, 9), row(2, 3));
    check(
        "SELECT `key`,r.key,r.`key` AS x,r.KEY,r.`KEY` AS y,v,r.v,KeY FROM r WHERE r.key=9",
        "r.key r.r.key x r.r.KEY y r.v r.r.v K",
        row(4, 9, 9, 91, 91, 10, 30, 1));
    check("SELECT r.key AS KEY,r.KEY FROM r WHERE KEY=1", "K r.r.KEY", row(9, 91));
    check(
        "SELECT KEY AS `key`,r.key,r.KEY FROM r WHERE KEY=1",
        "r.key r.r.key r.r.KEY",
        row(1, 9, 91));
    sortedKeys("SELECT KEY FROM r ORDER BY r.v", 2, 1);
    sortedKeys("SELECT KEY FROM r ORDER BY r.key", 2, 1);
    check(
        "SELECT KEY,r.* FROM r WHERE r.`KEY`=91",
        "K r.r.KEY r.r.KeY r.r.key r.r.v",
        row(1, 91, 901, 9, 30));
    check(
        "SELECT MAX(r.*) FROM r",
        "max(r.r.KEY) max(r.r.KeY) max(r.r.key) max(r.r.v)",
        row(91, 901, 9, 30));
    ordered(
        "SELECT r.v,SUM(r.key) FROM r GROUP BY r.v HAVING SUM(r.`key`)>0 ORDER BY r.v",
        "r.r.v sum(r.r.key)",
        row(20, 3),
        row(30, 9));
    keys("SELECT KEY FROM r WHERE KEY IN (SELECT KEY FROM r WHERE r.r.key=3)", 2);
    keys("SELECT KEY FROM r WHERE KEY IN (SELECT KEY FROM r WHERE r.key=3)");
    keys("SELECT a.key FROM a");
    keys("SELECT a.`key` FROM a WHERE KEY<0");
    keys("SELECT KEY,a.v FROM a");
    keys("SELECT KEY,a.* FROM a");
    keys("SELECT KEY FROM a WHERE a.key=4");
    rejected("SELECT KEY FROM a ORDER BY a.key");
  }

  @Test
  public void missingOrdinaryPathsNeverBecomeAKeyOnlyScan() {
    keys("SELECT a.`key` FROM a ORDER BY KEY");
    empty("SELECT (a.key) FROM a WHERE KEY=1");
    keys("SELECT `key` FROM plain");
    keys("SELECT KEY FROM a", 1, 2, 4, 7);
    check("SELECT KEY,a.key FROM a", "K");
    check("SELECT a.key,`key`,KEY,v FROM a WHERE KEY=1", "a.key K a.v", row(4, 1, 10));
    empty("SELECT a.key,`key` FROM a WHERE KEY<0");
    empty("SELECT a.key AS KEY FROM a");
    empty("SELECT a.key+1 FROM a");
    rejected("SELECT KEY FROM a WHERE KEY NOT IN (SELECT KEY,a.key FROM a)");
  }

  @Test
  public void qualifiersDependOnTheCurrentFromClause() {
    check("SELECT r.key FROM r JOIN b WHERE KEY=2", "r.key", row(7));
    check("SELECT r.key FROM (SELECT `key` FROM r) AS r WHERE KEY=1", "K r.key", row(1, 4));
    check(
        "WITH r AS (SELECT `key`,r.key FROM r) SELECT `key`,r.key FROM r WHERE KEY=1",
        "K r.key r.r.key",
        row(1, 4, 9));
    String cte = "WITH c AS (SELECT `key` FROM r) ";
    keys(cte + "SELECT c.key FROM c");
    keys(cte + "SELECT c.`key` FROM c");
    check(cte + "SELECT c.key FROM c JOIN b WHERE KEY=2", "c.key", row(7));
    keys("SELECT KEY FROM r WHERE EXISTS (SELECT KEY FROM b WHERE r.key=4)", 1);
    keys("SELECT KEY FROM r WHERE EXISTS (SELECT KEY FROM r WHERE r.r.key=9)", 1, 2);
    keys("SELECT KEY FROM r WHERE EXISTS (SELECT KEY FROM r WHERE r.key=9)");
  }

  @Test
  public void repeatedPrefixExpandsOnlyTagsOfTheNestedColumn() {
    for (String suffix : Arrays.asList("tagged.key", "tagged.`key`", "tagged.*")) {
      String sql = "SELECT " + suffix + " FROM tagged";
      check(sql, "K tagged.tagged.key{site=A} tagged.tagged.key{site=B}", row(1, 9, 19));
      assertEquals(
          sql,
          Arrays.asList(
              Collections.singletonMap("site", "A"), Collections.singletonMap("site", "B")),
          query(sql).getTagsList());
    }
  }

  @Test
  public void wildcardExpandsAtItsWrittenPosition() {
    String fields = "a.KEY a.KeY a.g a.key a.v";
    String from = " FROM a WHERE KEY=1";
    check("SELECT *" + from, "K " + fields, row(1, 41, 401, 1, 4, 10));
    check("SELECT KEY,*" + from, "K " + fields, row(1, 41, 401, 1, 4, 10));
    check("SELECT *,KEY" + from, fields + " K", row(41, 401, 1, 4, 10, 1));
    check("SELECT KEY,*,KeY AS k" + from, "K " + fields + " k", row(1, 41, 401, 1, 4, 10, 1));
  }

  @Test
  public void aliasSourceAndTargetBindIndependently() {
    for (int i = 0; i < SPELLINGS.length; i++) {
      String source = SPELLINGS[i];
      long ordinary = 100L * (i + 1) + 1;
      String from = " FROM wide WHERE KEY=1";
      for (String target : SPELLINGS) {
        check("SELECT " + source + " AS " + target + from, "K", row(1));
        check("SELECT " + source + " AS `" + target + "`" + from, "wide." + target, row(1));
        check("SELECT `" + source + "` AS " + target + from, "K", row(ordinary));
        check(
            "SELECT `" + source + "` AS `" + target + "`" + from,
            "K wide." + target,
            row(1, ordinary));
      }
    }
  }

  @Test
  public void aliasingConvertingAndReplacingTheKeyHaveDifferentRoles() {
    String from = " FROM a WHERE KEY=1";
    check("SELECT KEY AS `KEY`,KeY AS `KeY`" + from, "a.KEY a.KeY", row(1, 1));
    check("SELECT key AS `key`,`key` AS KEY" + from, "a.key K", row(1, 4));
    check("SELECT key AS KEY,v AS `key`" + from, "K a.key", row(1, 10));
    check("SELECT v,KeY,(KEY) AS k" + from, "a.v K k", row(10, 1, 1));
    check("SELECT v `key`" + from, "K a.key", row(1, 10));
    check("SELECT KeY `key`" + from, "a.key", row(1));
    check("SELECT ((KeY)) AS k" + from, "k", row(1));
    check("SELECT KEY AS id,v AS KEY" + from, "id K", row(1, 10));
    check("SELECT v,`key` AS KeY" + from, "a.v K", row(10, 4));
    check("SELECT KEY+1 AS k,-KEY AS n,(+KEY) AS `key`" + from, "K k n a.key", row(1, 2, -1, 1));
    check("SELECT v AS `key` FROM a", "K a.key", row(1, 10), row(2, 10), row(4, 20), row(7, 10));
    rejected(
        "SELECT `key` AS KEY,`KEY` AS key FROM a",
        "Only one 'AS KEY' can be used in each select at most.");
    rejected("SELECT v AS KEY FROM a", "10");
    keys("SELECT KEY FROM b WHERE EXISTS (SELECT v AS KEY FROM a)", 2, 4, 6, 8);
    rejected("SELECT CASE WHEN KEY=1 THEN KEY END AS KEY FROM a");
  }

  @Test
  public void directKeysAndHiddenSortSlotsDoNotWidenSparseValueProjections() {
    sortedKeys("SELECT KEY FROM sparse ORDER BY KEY", 1, 2, 3);
    ordered("SELECT KEY,KeY AS k FROM sparse ORDER BY KEY", "K k", row(1, 1), row(2, 2), row(3, 3));
    for (String items : Arrays.asList("x", "KEY,x", "((KeY)),x")) {
      ordered(
          "SELECT " + items + " FROM sparse ORDER BY KEY", "K sparse.x", row(1, 10), row(2, 20));
    }
    ordered(
        "SELECT x,KeY,x AS x2 FROM sparse ORDER BY KEY",
        "sparse.x K x2",
        row(10, 1, 10),
        row(20, 2, 20));
    empty("SELECT x,KEY,x AS x2 FROM sparse WHERE KEY<0");
    ordered(
        "SELECT KEY,x FROM sparse WHERE KEY IN (1,2,3) ORDER BY y,KEY",
        "K sparse.x",
        row(2, 20),
        row(1, 10));
    check("SELECT KEY AS k FROM sparse", "k", row(1), row(2), row(3));
    check("SELECT KEY+1 AS k FROM sparse", "K k", row(1, 2), row(2, 3), row(3, 4));
    // An expression of a missing value yields no row, whether or not the key is written.
    for (String items : Arrays.asList("x+1", "KEY,x+1")) {
      check("SELECT " + items + " AS s FROM sparse", "K s", row(1, 11), row(2, 21));
    }
    // The hidden sort key does not bring back a column that has no values.
    for (String order : Arrays.asList("", " ORDER BY KEY")) {
      ordered("SELECT * FROM sparse WHERE KEY<2" + order, "K sparse.x", row(1, 10));
    }
  }

  @Test
  public void sortReadsTheAliasOfAnAggregate() {
    for (String order : Arrays.asList("m", "m DESC", "c,m")) {
      ordered("SELECT MAX(v) AS m,COUNT(v) AS c FROM a ORDER BY " + order, "m c", row(20, 4));
    }
    ordered("SELECT MAX(v)+1 AS m FROM a ORDER BY m", "m", row(21));
    ordered(
        "SELECT g,MAX(v) AS m FROM a GROUP BY g ORDER BY m DESC", "a.g m", row(2, 20), row(1, 10));
  }

  @Test
  public void equalitiesOfCorrelatedMembershipReachTheJoin() {
    for (String predicate : Arrays.asList("g IN", "g = ANY")) {
      String sql = "SELECT KEY FROM a WHERE " + predicate + " (SELECT g FROM b WHERE b.p=a.v)";
      ExecuteSqlResp plan = query("EXPLAIN " + sql);
      List<String> joins =
          ByteUtils.getValuesFromBufferAndBitmaps(
                  plan.getDataTypeList(),
                  plan.getQueryDataSet().getValuesList(),
                  plan.getQueryDataSet().getBitmapList())
              .stream()
              .map(row -> new String((byte[]) row.get(row.size() - 1), StandardCharsets.UTF_8))
              .filter(info -> info.contains("MarkColumn"))
              .collect(Collectors.toList());
      assertEquals(sql, 1, joins.size());
      assertTrue(sql + ": " + joins, joins.get(0).matches(".*Filter: .*==.*MarkColumn.*"));
    }
  }

  @Test
  public void quotedPredicateOperandsPreserveCaseAcrossExpressionForms() {
    String[][] refs = {
      {"key"},
      {"t.key", "t.`key`"},
      {"t.keY", "t.`keY`"},
      {"t.KEY", "t.`KEY`"},
      {"t.KeY", "t.`KeY`"}
    };
    String select = "SELECT KEY FROM (SELECT * FROM ka) AS t WHERE ";
    for (int i = 0; i < refs.length; i++) {
      for (String ref : refs[i]) {
        keys(select + ref + "=1", i + 1);
        keys(select + "1=((" + ref + "))", i + 1);
        keys(select + ref + "+0=1", i + 1);
        keys(select + ref + " IN (1)", i + 1);
        keys(select + "NOT (" + ref + "<>1)", i + 1);
      }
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
  public void comparisonDirectionPrefixesAndParenthesesAreIndependent() {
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
  public void longComparisonsAndSortDoNotRoundOrOverflow() {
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
  public void keyConditionsRetainUnknownUntilTheFinalPredicate() {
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
    keys("SELECT KEY FROM a WHERE v <> ALL " + nullable);
    keys("SELECT KEY FROM a WHERE 5 NOT IN " + nullable);
    keys("SELECT KEY FROM a WHERE KEY NOT IN (SELECT p FROM b WHERE KEY<0)", 1, 2, 4, 7);
  }

  @Test
  public void functionsOfNullLeaveAConditionUnknown() {
    IGINX.query(
        "INSERT INTO phone(KEY,v,s,w) VALUES"
            + " (1,1,'13a',1),(2,NULL,NULL,2),(3,3,NULL,3),(4,4,'31b',4);");
    keys("SELECT KEY FROM phone WHERE v>0 AND SUBSTRING(s,1,2)='13'", 1);
    keys("SELECT KEY FROM phone WHERE SUBSTRING(s,1,2)='13' AND v>0", 1);
    keys("SELECT KEY FROM phone WHERE SUBSTRING(s,1,2)='13' OR v=3", 1, 3);
    keys("SELECT KEY FROM phone WHERE NOT (v>1 AND SUBSTRING(s,1,2)='13')", 1, 4);
  }

  @Test
  public void caseEvaluatesOnlyTheSelectedBranchAndKeepsNullComputations() {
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
        "SELECT CASE WHEN KEY>2 THEN KEY ELSE (SELECT KEY FROM b WHERE KEY=8) END AS r FROM a",
        "K r",
        row(1, 8),
        row(2, 8),
        row(4, 4),
        row(7, 7));
  }

  @Test
  public void orderByUsesTheDeclaredPriorityAndThePreReplacementKey() {
    sortedKeys("SELECT KEY FROM a ORDER BY v,KEY DESC", 7, 2, 1, 4);
    sortedKeys("SELECT KEY FROM a ORDER BY g DESC,KEY,v DESC", 4, 7, 1, 2);
    sortedKeys("SELECT KEY FROM a ORDER BY KEY%3,KEY DESC,KEY", 7, 4, 1, 2);
    sortedKeys("SELECT KEY FROM sparse ORDER BY x DESC,KEY", 3, 2, 1);
    sortedKeys("SELECT KEY FROM a LEFT JOIN b USING KEY ORDER BY b.key,KEY", 2, 4, 1, 7);
    sortedKeys("SELECT KEY FROM a ORDER BY `key`,KEY", 4, 7, 1, 2);
    rejected("SELECT KEY FROM a LEFT JOIN b USING KEY ORDER BY b.KEY,KEY");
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
  public void sortResolvesUnqualifiedAliasesBeforeInputFields() {
    sortedKeys("SELECT KEY FROM ka ORDER BY `key`,KEY", 2, 1, 3, 4, 5);
    sortedKeys("SELECT KEY FROM ka ORDER BY `keY`,KEY", 3, 1, 2, 4, 5);
    sortedKeys("SELECT KEY FROM ka ORDER BY `KEY`,KEY", 4, 2, 3, 1, 5);
    sortedKeys("SELECT KEY FROM ka ORDER BY `KeY`,KEY", 5, 2, 1, 3, 4);
    sortedKeys("SELECT KEY FROM ka ORDER BY `keY`,KeY DESC LIMIT 2 OFFSET 2", 4, 2);
    sortedKeys("SELECT KEY FROM kn ORDER BY `keY`,KEY", 2, 3, 1);
    sortedKeys("SELECT KEY FROM kn ORDER BY `KEY`,KEY", 1, 3, 2);
    String prefix = "SELECT KEY,`keY` AS `KEY` FROM (SELECT * FROM ka) AS ka ORDER BY ";
    ordered(
        prefix + "`KEY`,key", "K ka.KEY", row(3, 1), row(1, 3), row(2, 6), row(4, 6), row(5, 13));
    ordered(
        prefix + "ka.`KEY`,key",
        "K ka.KEY",
        row(4, 6),
        row(2, 6),
        row(3, 1),
        row(1, 3),
        row(5, 13));
    rejected("SELECT `key`,v AS `key` FROM a ORDER BY `key`");
    ordered(
        "SELECT v AS x,`key` FROM (SELECT * FROM a) AS a ORDER BY a.`key`",
        "K x a.key",
        row(4, 20, 1),
        row(7, 10, 2),
        row(1, 10, 4),
        row(2, 10, 7));
  }

  @Test
  public void membershipUsesOneExplicitPositionAndNeverMultipliesOuterRows() {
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
  public void scalarAndQuantifiedComparisonsRespectCardinalityAndDirection() {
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
        "K ka.KEY ka.keY",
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
  public void singleRowSubqueryExpandsOnlyExplicitItemsAndNeverReplacesTheOuterKey() {
    check(
        "SELECT KEY,(SELECT KEY,p FROM b WHERE KEY=2) FROM a WHERE KEY=7",
        "K key_value b.p",
        row(7, 2, 1));
    check(
        "SELECT KEY,(SELECT KEY,p FROM b WHERE p<0) FROM a WHERE KEY=7",
        "K key_value b.p",
        row(7, null, null));
    check("SELECT KEY,(SELECT p FROM b WHERE KEY=2) FROM a WHERE KEY=7", "K b.p", row(7, 1));
  }

  @Test
  public void correlatedSubqueriesBindEachOuterFrameBeforeOrderingAndLimiting() {
    String source = " FROM (SELECT KEY,KEY AS ak,g AS g FROM a) AS x";
    String outer = "SELECT KEY" + source + " WHERE ";
    keys(outer + "EXISTS (SELECT KEY FROM b AS y WHERE KEY=x.ak)", 2, 4);
    keys(outer + "NOT EXISTS (SELECT KEY FROM b AS y WHERE KEY=x.ak)", 1, 7);
    keys(outer + "KEY IN (SELECT p FROM b AS y WHERE g=x.g AND KEY>x.ak)", 1);
    keys(outer + "KEY IN (SELECT p FROM b AS y WHERE g=x.g ORDER BY KEY LIMIT 1)", 1, 7);
    ordered(
        "SELECT KEY,(SELECT KEY FROM b AS y WHERE KEY>x.ak ORDER BY KEY LIMIT 1)"
            + " AS next_k"
            + source
            + " ORDER BY KEY",
        "K next_k",
        row(1, 2),
        row(2, 4),
        row(4, 6),
        row(7, 8));
    keys(
        "SELECT KEY FROM (SELECT KEY,KEY AS ak FROM ka) AS x"
            + " WHERE EXISTS (SELECT KEY FROM kb AS y WHERE `keY`=x.ak)",
        5);
    String exists = "SELECT KEY FROM ka AS x WHERE EXISTS (SELECT KEY FROM kb AS y WHERE ";
    keys(exists + "KEY=x.`keY`)", 2, 4);
    keys(exists + "`KEY`=x.KEY)", 1, 2, 3);
    keys("SELECT KEY FROM ka AS x WHERE EXISTS (SELECT KEY FROM kb AS x WHERE x.kEY=1)");
  }

  @Test
  public void aggregatesReadEachInputSlotAndDoNotExportAnImplicitKey() {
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
  public void groupAndHavingBindKeysAtTheirOwnStage() {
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
  public void windowOutputKeysAreStartsButAggregateInputsAreSampleKeys() {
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
  public void ordinaryJoinsRequireExplicitConversionToCompareOriginalKeys() {
    String select =
        "SELECT x.id,y.id FROM (SELECT KEY AS id,`key` AS `key` FROM a) AS x"
            + " JOIN (SELECT KEY AS id,`key` AS `key`,p AS p FROM b) AS y ";
    check(select + "USING `key`", "x.id y.id", row(4, 2), row(1, 4), row(2, 6));
    check(select + "ON x.id=y.id", "x.id y.id", row(2, 2), row(4, 4));
    check(select + "ON x.id=y.p", "x.id y.id", row(1, 2), row(7, 4), row(7, 6));
    check(
        "SELECT x.id,x.key,y.id FROM (SELECT KEY AS id,`key` AS `key` FROM a) AS x"
            + " JOIN (SELECT KEY AS id FROM b) AS y ON x.id=y.id",
        "x.id x.key y.id",
        row(2, 7, 2),
        row(4, 1, 4));
    String on =
        "SELECT x.id,y.id FROM (SELECT KEY AS id,* FROM ka) AS x"
            + " JOIN (SELECT KEY AS id,* FROM kb) AS y ON ";
    check(on + "x.id=y.`keY`", "x.id y.id", row(5, 6));
    check(on + "x.`keY`=y.id", "x.id y.id", row(2, 6), row(4, 6));
    check(on + "x.`keY`=y.`KEY`", "x.id y.id", row(1, 6));
    check(on + "x.`KEY`=y.`keY`", "x.id y.id");
    String ordinary = "SELECT x.key,y.key FROM ka AS x JOIN kb AS y ON ";
    check(ordinary + "x.keY=y.KEY", "x.key y.key", row(2, 4));
    check(ordinary + "x.KEY=y.keY", "x.key y.key");
    check(ordinary + "x.KEY=y.KEY", "x.key y.key", row(2, 11), row(1, 2), row(11, 2));
    rejected("SELECT KEY FROM a JOIN b ON a.g=b.g");
    rejected("SELECT a.v FROM a JOIN b ON a.KEY=b.KEY");
  }

  @Test
  public void usingBindsEachItemByRoleAndExactCase() {
    for (String spelling : SPELLINGS) {
      keys("SELECT KEY FROM ka JOIN kb USING " + spelling, 2, 4);
    }
    String select = "SELECT ka.key,kb.key FROM ka JOIN kb USING ";
    String layout = "ka.key kb.key";
    check(select + "`key`", "ka.key", row(2), row(11));
    check(select + "`keY`", layout, row(1, 2), row(1, 11), row(14, 2), row(14, 11));
    check(select + "`KEY`", layout, row(2, 11), row(1, 2), row(11, 2));
    check(select + "`KeY`", layout, row(2, 2), row(11, 11), row(15, 4));
    check(select + "(`keY`,`KEY`)", layout, row(1, 2));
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
  public void joinAndMembershipBindAllSixteenOperandsIndependently() {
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
            "SELECT x.left_id,y.right_id FROM (SELECT "
                + (i == 0 ? lhs : "KEY")
                + " AS left_id,* FROM wide) AS x JOIN (SELECT "
                + (j == 0 ? rhs : "KEY")
                + " AS right_id,* FROM shifted) AS y ON x."
                + (i == 0 ? "left_id" : lhs)
                + "=y."
                + (j == 0 ? "right_id" : rhs);
        String in = "SELECT KEY FROM wide WHERE " + lhs + " IN (SELECT " + rhs + " FROM shifted)";
        Object[][] pairs;
        if (i == j) {
          pairs = new Object[9][];
          for (int left = 1; left <= 9; left++) {
            pairs[left - 1] = row(left, 1 + Math.floorMod(left - 1 - 2 * i, 9));
          }
          keys(in, 1, 2, 3, 4, 5, 6, 7, 8, 9);
        } else {
          pairs = new Object[][] {row(i + 1, j == 0 ? 1 : 10 - j)};
          keys(in, i + 1);
        }
        check(join, "x.left_id y.right_id", pairs);
        if (i != 0 && j != 0) {
          check(join.replace("`", ""), "x.left_id y.right_id", pairs);
          check(join.replace(lhs + "=", SPELLINGS[i - 1] + "="), "x.left_id y.right_id", pairs);
          check(join.replace("y." + rhs, "y." + SPELLINGS[j - 1]), "x.left_id y.right_id", pairs);
        }
      }
    }
  }

  @Test
  public void onlyMergedKeysDefaultToStableAscendingOrder() {
    String from = " FROM (SELECT KEY,KEY AS id,g FROM a ORDER BY KEY DESC) AS x ";
    String select = "SELECT KEY" + from;
    sortedKeys(select + "INNER JOIN b USING KEY", 2, 4);
    sortedKeys(select + "LEFT JOIN b USING KEY", 1, 2, 4, 7);
    sortedKeys(select + "RIGHT JOIN b USING KEY", 2, 4, 6, 8);
    sortedKeys(select + "FULL JOIN b USING KEY", 1, 2, 4, 6, 7, 8);
    sortedKeys(select + "FULL JOIN b USING KEY ORDER BY KEY DESC LIMIT 3", 8, 7, 6);
    String right = "(SELECT KEY,KEY AS id,g FROM b) AS y ";
    check(
        "SELECT KEY,x.id,y.id" + from + "FULL JOIN " + right + "USING (g,KEY)",
        "K x.id y.id",
        row(1, 1, null),
        row(2, 2, 2),
        row(4, 4, null),
        row(4, null, 4),
        row(6, null, 6),
        row(7, 7, null),
        row(8, null, 8));
    ordered(
        "SELECT x.id,y.id" + from + "JOIN " + right + "USING g ORDER BY x.id DESC,y.id LIMIT 2",
        "x.id y.id",
        row(7, 6),
        row(7, 8));
  }

  @Test
  public void outerJoinsKeepOneCommonKeyAndNullableOrdinaryCopies() {
    ordered(
        "SELECT KEY,x.id,y.id FROM (SELECT KEY,KEY AS id FROM a) AS x"
            + " FULL JOIN (SELECT KEY,KEY AS id FROM b) AS y USING KEY",
        "K x.id y.id",
        row(1, 1, null),
        row(2, 2, 2),
        row(4, 4, 4),
        row(6, null, 6),
        row(7, 7, null),
        row(8, null, 8));
    sortedKeys("SELECT KEY FROM a FULL JOIN b USING (KEY,g)", 1, 2, 4, 4, 6, 7, 8);
    sortedKeys("SELECT KEY FROM a LEFT JOIN b USING KEY WHERE b.key>2", 4);
    sortedKeys("SELECT KEY FROM a LEFT JOIN b USING KEY WHERE KEY>2", 4, 7);
    sortedKeys("SELECT KEY FROM a FULL JOIN b USING KEY WHERE KEY<3", 1, 2);
    ordered(
        "SELECT KEY,ka.KEY,kb.KeY FROM ka LEFT JOIN kb USING (KEY,`KEY`) ORDER BY key",
        "K ka.KEY kb.KeY",
        row(1, 8, null),
        row(2, 7, 12),
        row(3, 7, null),
        row(4, 1, null),
        row(5, 17, null));
    keys("SELECT KEY FROM ka LEFT JOIN kb USING KEY WHERE kb.`keY`=6", 2, 4);
    keys("SELECT KEY FROM ka LEFT JOIN kb USING KEY WHERE kb.`KEY`=7", 2);
    keys("SELECT KEY FROM ka LEFT JOIN kb USING KEY WHERE kb.key=4");
    keys("SELECT KEY FROM ka LEFT JOIN kb USING KEY WHERE KEY=4", 4);
    check(
        "SELECT COUNT(KEY) AS n,COUNT(y.id) AS nb FROM a"
            + " LEFT JOIN (SELECT KEY,KEY AS id FROM b) AS y USING KEY",
        "n nb",
        row(4, 2));
  }

  @Test
  public void joinWhereAppliesTheWholePredicateToEachLocalKey() {
    String pairs = "SELECT ja.v,jb.v FROM ja JOIN jb WHERE ";
    check(
        "SELECT ja.v,jb.v,ja.key,ja.KEY FROM ja JOIN jb WHERE KEY<100 OR KEY>200",
        "ja.v jb.v ja.key ja.KEY",
        row(100, 300, 9, 500));
    check(pairs + "NOT (KEY=150)", "ja.v jb.v", row(100, 300));
    check(pairs + "KEY<200", "ja.v jb.v", row(100, 200), row(200, 200));
    check(pairs + "ja.KEY<100", "ja.v jb.v", row(200, 200), row(200, 300));
    check(pairs + "KEY+KEY=100 OR KEY+KEY=500", "ja.v jb.v", row(100, 300));
    check("SELECT ja.v FROM ja JOIN jb WHERE KeY<100", "ja.v");
    check(
        "SELECT ja.v FROM ja JOIN jb WHERE (key)<300",
        "ja.v",
        row(100),
        row(100),
        row(200),
        row(200));
    check("SELECT ja.v FROM ja JOIN jb WHERE 200>((kEy))", "ja.v", row(100), row(200));
    check(
        "SELECT ja.v,jb.v FROM ja CROSS JOIN jb WHERE KEY IN (SELECT KEY FROM ja)",
        "ja.v jb.v",
        row(100, 200),
        row(200, 200));
    check(pairs + "ja.KEY IN (SELECT KEY FROM ja)", "ja.v jb.v", row(200, 200), row(200, 300));
    check("SELECT x.v,y.v FROM ja AS x JOIN ja AS y WHERE KEY<100", "x.v y.v", row(100, 100));
    check("SELECT ja.v FROM ja CROSS JOIN jb WHERE KEY<200", "ja.v", row(100), row(200));
  }

  @Test
  public void commaListsSourcesByKey() {
    // Key of ja: 50, 150. Key of jb: 150, 250.
    check(
        "SELECT KEY,ja.v,jb.v FROM ja,jb",
        "K ja.v jb.v",
        row(50, 100, null),
        row(150, 200, 200),
        row(250, null, 300));
    check(
        "SELECT KEY,ja.v,jb.v FROM ja,jb WHERE KEY<200 AND KEY>50",
        "K ja.v jb.v",
        row(150, 200, 200));
    check(
        "SELECT KEY,ja.v+jb.v AS s FROM ja,jb WHERE jb.v>1", "K s", row(150, 400), row(250, null));
    check(
        "SELECT KEY,COUNT(jb.v) AS n FROM ja,jb GROUP BY KEY",
        "K n",
        row(50, 0),
        row(150, 1),
        row(250, 1));
    check(
        "SELECT KEY,* FROM jb,ja,plain WHERE KEY=150 OR KEY=1",
        "K jb.v ja.KEY ja.key ja.v plain.v",
        row(1, null, null, null, null, 10),
        row(150, 200, 50, 8, 200, null));
    // Related sources are joined as before, and so are sources without a row key.
    check(
        "SELECT ja.v,jb.v FROM ja,jb WHERE ja.v<jb.v AND KEY>1",
        "ja.v jb.v",
        row(100, 200),
        row(100, 300),
        row(200, 300));
    String keyless = " FROM ja,(SELECT MAX(v) AS n FROM jb) AS t";
    check(
        "SELECT ja.v,t.n" + keyless + " WHERE 1 IN (1)", "ja.v t.n", row(100, 300), row(200, 300));
    rejected("SELECT KEY,ja.v" + keyless, "does not have a row key");
  }

  @Test
  public void subqueryConditionsMayNameTheirOnlySource() {
    keys("SELECT KEY FROM a WHERE EXISTS (SELECT p FROM b WHERE b.p = a.v - 3)", 1, 2, 7);
    keys("SELECT KEY FROM a WHERE KEY IN (SELECT KEY FROM b WHERE b.g = a.g)", 2);
    check(
        "SELECT KEY,t.v FROM (SELECT v FROM a WHERE a.g = 1) AS t",
        "K t.v",
        row(1, 10),
        row(2, 10));
    keys("SELECT KEY FROM a WHERE KEY IN (SELECT KEY FROM r WHERE r.v = 10)", 1, 2);
    keys("SELECT KEY FROM a WHERE KEY IN (SELECT KEY FROM r WHERE r.r.v = 30)", 1);
    // Elsewhere the name belongs to a column below the path.
    keys("SELECT KEY FROM a WHERE a.v = 10");
    keys("SELECT KEY FROM a WHERE KEY IN (SELECT b.p FROM b)");
  }

  @Test
  public void outerJoinTestsEverySourceAfterPaddingNulls() {
    String left = " FROM ja LEFT JOIN jb ON ja.v=jb.v WHERE ";
    String pairs = "SELECT ja.v,jb.v" + left;
    check(pairs + "KEY<100", "ja.v jb.v");
    check(pairs + "KEY<100 OR ja.v=100", "ja.v jb.v", row(100, null));
    check(pairs + "NOT (KEY=100)", "ja.v jb.v", row(200, 200));
    check("SELECT jb.v" + left + "ja.v=100", "jb.v", row((Object) null));
    check(
        "SELECT ja.v,jb.v FROM ja RIGHT JOIN jb ON ja.v=jb.v WHERE KEY>200 OR jb.v=300",
        "ja.v jb.v",
        row(null, 300));
    check(
        "SELECT ja.v,jb.v FROM ja FULL JOIN jb ON ja.v=jb.v WHERE KEY<300",
        "ja.v jb.v",
        row(200, 200));
    sortedKeys("SELECT KEY FROM ja LEFT JOIN jb USING KEY WHERE KEY<100", 50);
  }

  @Test
  public void onlyCurrentJoinSourcesParticipateInAllKeys() {
    check(
        "SELECT ja.v,jb.v,jc.v FROM ja JOIN jb JOIN jc WHERE KEY<200",
        "ja.v jb.v jc.v",
        row(100, 200, 100),
        row(200, 200, 100));
    check(
        "SELECT ja.v,jc.v FROM ja LEFT JOIN jb USING KEY JOIN jc ON ja.v=jc.v WHERE KEY<100",
        "ja.v jc.v",
        row(100, 100));
    check(
        "SELECT ab.id,jc.v FROM (SELECT KEY,KEY AS id,ja.v AS v FROM ja LEFT JOIN jb USING KEY) AS ab"
            + " JOIN jc ON ab.v=jc.v WHERE KEY<100",
        "ab.id jc.v",
        row(50, 100));
    sortedKeys(
        "SELECT KEY FROM ja FULL JOIN jb USING KEY FULL JOIN jc USING KEY", 20, 50, 150, 250, 300);
    rejected("SELECT KEY FROM ja JOIN jb JOIN jc USING KEY");
    rejected("SELECT KEY FROM (SELECT ja.v AS av FROM ja JOIN jb) AS s");
    rejected("SELECT s.av FROM (SELECT ja.v AS av FROM ja JOIN jb) AS s WHERE KEY<100");
  }

  @Test
  public void aKeylessInputIsNotAnUnmatchedKeyedInput() {
    String totals = " JOIN (SELECT SUM(v) AS total FROM jb) AS t";
    rejected("SELECT ja.v FROM ja" + totals + " WHERE KEY<100", "row key");
    rejected(
        "SELECT ja.v FROM ja JOIN (SELECT KEY AS id FROM jb WHERE KEY<0) AS t WHERE KEY<100",
        "row key");
    rejected("SELECT ja.v FROM ja" + totals + " USING KEY", "row key");
    check(
        "SELECT x.v,t.total FROM (SELECT v AS v FROM ja WHERE KEY<100) AS x" + totals,
        "x.v t.total",
        row(100, 500));
    check(
        "SELECT ja.v,t.total FROM ja" + totals + " WHERE ja.KEY IN (SELECT KEY FROM ja)",
        "ja.v t.total",
        row(200, 500));
  }

  @Test
  public void joinNamesAndWildcardsNeverExposeSyntheticKeys() {
    check(
        "SELECT d._KEY,d.__KEY,d._key,e.v FROM jd AS d JOIN jc AS e ON d.v=e.v WHERE KEY<100",
        "d._KEY d.__KEY d._key e.v",
        row(10, 20, 30, 100));
    empty("SELECT jb.key FROM ja JOIN jb");
    String from = " FROM ja JOIN jb ON ja.v=jb.v";
    check(
        "SELECT ja.KEY,ja.`KEY` AS x,ja.key,ja.`key` AS y" + from,
        "ja.KEY x ja.key y",
        row(50, 50, 8, 8));
    check("SELECT *" + from, "ja.KEY ja.key ja.v jb.v", row(50, 8, 200, 200));
    check("SELECT *.KEY" + from, "ja.KEY", row(50));
    check("SELECT ja.*,jb.v FROM ja JOIN jb WHERE KEY<0", "ja.KEY ja.key ja.v jb.v");
    check(
        "SELECT * FROM ja JOIN jb USING KEY",
        "K ja.KEY ja.key ja.v jb.v",
        row(150, 50, 8, 200, 200));
    check(
        "SELECT *,KEY FROM ja JOIN jb USING KEY",
        "ja.KEY ja.key ja.v jb.v K",
        row(50, 8, 200, 200, 150));

    String tagged = "SELECT d.___KEY FROM jtag AS d JOIN jc AS e ON d.v=e.v WHERE KEY<100";
    check(tagged, "d.___KEY{site=A}", row(40));
    assertEquals(
        Collections.singletonList(Collections.singletonMap("site", "A")),
        query(tagged).getTagsList());
  }

  @Test
  public void convertedKeysAreValuesAndAnExplicitKeyCanCoexist() {
    String converted = " FROM (SELECT KEY AS id FROM ja) AS x JOIN ";
    String retained = " FROM (SELECT KEY,KEY AS id FROM ja) AS x JOIN ";
    check(
        "SELECT x.id,y.id" + converted + "(SELECT KEY AS id FROM jb) AS y ON x.id<y.id",
        "x.id y.id",
        row(50, 150),
        row(50, 250),
        row(150, 250));
    rejected("SELECT x.id" + converted + "jb WHERE KEY<200", "row key");
    check(
        "SELECT x.id,x.id AS id,jb.v" + retained + "jb WHERE KEY<200",
        "x.id id jb.v",
        row(50, 50, 200),
        row(150, 150, 200));
    check(
        "SELECT x.id,jb.v" + converted + "jb WHERE x.id<100",
        "x.id jb.v",
        row(50, 200),
        row(50, 300));
    check("SELECT KEY,x.id" + retained + "jb USING KEY", "K x.id", row(150, 150));
    check("SELECT DISTINCT ja.v FROM ja JOIN jb", "ja.v", row(100), row(200));
    check(
        "SELECT COUNT(y.id) AS n FROM ja LEFT JOIN (SELECT KEY AS id,v AS v FROM jb) AS y ON ja.v=y.v",
        "n",
        row(1));
    rejected("SELECT x.id AS KEY,jb.v" + converted + "jb", "duplicated key");
    keys("SELECT KEY FROM (SELECT ja.v AS KEY FROM ja JOIN jb ON ja.v=jb.v) AS s", 200);
  }

  @Test
  public void keyOnlyInputsContributeMultiplicityButCannotFillAnEmptyStar() {
    String product = " FROM (SELECT KEY FROM ja) AS x CROSS JOIN (SELECT KEY FROM jb) AS y";
    check("SELECT 1" + product, "1", row(1), row(1), row(1), row(1));
    for (String items : Arrays.asList("*", "x.*", "count(*)")) {
      rejected("SELECT " + items + product, "for example KEY AS id");
    }
    check("SELECT 1" + product + " WHERE KEY<200", "1", row(1), row(1));
    keys("SELECT * FROM (SELECT KEY FROM ja) AS x JOIN (SELECT KEY FROM jb) AS y USING KEY", 150);
    check(
        "SELECT * FROM (SELECT KEY AS id FROM ja) AS x JOIN (SELECT KEY AS id FROM jb) AS y USING id",
        "x.id",
        row(150));
  }

  @Test
  public void ordinaryJoinHasNoScalarKeyOutsideItsOwnWhere() {
    for (String sql :
        Arrays.asList(
            "SELECT KEY FROM ja JOIN jb",
            "SELECT KEY+1 FROM ja JOIN jb",
            "SELECT SUM(KEY) FROM ja JOIN jb",
            "SELECT COUNT(ja.v) FROM ja JOIN jb GROUP BY KEY",
            "SELECT ja.v FROM ja JOIN jb GROUP BY ja.v HAVING MAX(KEY)>0",
            "SELECT ja.v FROM ja JOIN jb ORDER BY KEY",
            "SELECT ja.v FROM ja JOIN jb ON KEY=1")) {
      rejected(sql, "row key");
    }
    rejected("SELECT SUM(ja.v) FROM ja JOIN jb OVER WINDOW (SIZE 10)", "without key");
    check(
        "SELECT x.id,SUM(x.id) AS s FROM (SELECT KEY AS id FROM ja) AS x JOIN jb"
            + " GROUP BY x.id HAVING MAX(x.id)>0",
        "x.id s",
        row(50, 100),
        row(150, 300));
  }

  @Test
  public void joinWidthIsStableAcrossPagingCtesAndSets() {
    String select =
        "SELECT x.id,jb.v FROM (SELECT KEY,KEY AS id FROM ja) AS x JOIN jb WHERE KEY<200";
    ordered(select + " ORDER BY x.id LIMIT 1 OFFSET 1", "x.id jb.v", row(150, 200));
    check(
        "WITH c(i,j) AS (" + select + ") SELECT i,j FROM c",
        "c.i c.j",
        row(50, 200),
        row(150, 200));
    rejected("WITH c(i,j,k) AS (" + select + ") SELECT * FROM c");
    check(
        select + " UNION ALL " + select,
        "x.id jb.v",
        row(50, 200),
        row(150, 200),
        row(50, 200),
        row(150, 200));
  }

  @Test
  public void naturalJoinComparesOnlyCommonOrdinaryColumns() {
    rejected(
        "SELECT x.id FROM (SELECT KEY AS id,v AS w FROM ja) AS x NATURAL JOIN jtag",
        "natural join has no matching columns");
    for (String right : Arrays.asList("jb", "jb_shift")) {
      check("SELECT ja.v FROM ja NATURAL JOIN " + right, "ja.v", row(200));
    }
    String from = " FROM (SELECT KEY AS id,v AS v FROM ja) AS x NATURAL JOIN ";
    check("SELECT x.id" + from + "(SELECT KEY AS id,v AS v FROM jb_shift) AS y", "x.id");
    check(
        "SELECT x.id,y.rid" + from + "(SELECT KEY AS rid,v AS v FROM jb_shift) AS y",
        "x.id y.rid",
        row(150, 151));
  }

  @Test
  public void signedKeysWorkAcrossZeroForJoinsAggregatesAndWindows() {
    ordered(
        "SELECT KEY,`key` FROM nk ORDER BY KEY",
        "K nk.key",
        row(-2, 11),
        row(-1, 12),
        row(0, 13),
        row(1, 14),
        row(2, 15));
    sortedKeys("SELECT KEY FROM nk WHERE KEY>=-1 AND KEY<1 ORDER BY KEY", -1, 0);
    keys("SELECT KEY FROM nk WHERE KEY IN (SELECT KEY FROM nh)", -1, 0, 2);
    sortedKeys("SELECT KEY FROM nk JOIN nh USING KEY", -1, 0, 2);
    check(
        "SELECT x.id,y.id FROM (SELECT KEY,KEY AS id,v AS v FROM nk) AS x"
            + " JOIN (SELECT KEY,KEY AS id,v AS v FROM nh) AS y ON x.v=y.v WHERE KEY<0",
        "x.id y.id",
        row(-1, -1));
    check("SELECT nk.v,nj.v FROM nk JOIN nj ON nk.v=nj.v WHERE KEY<0", "nk.v nj.v", row(20, 20));
    check(
        "SELECT MIN(KEY) AS lo,MAX(KEY) AS hi,SUM(KEY) AS s FROM nk WHERE KEY<0",
        "lo hi s",
        row(-2, -1, -3));
    sortedKeys("SELECT -KEY AS KEY FROM nk ORDER BY KEY", 2, 1, 0, -1, -2);
    check(
        "SELECT KEY,SUM(v) AS s FROM nk OVER WINDOW (SIZE 2 IN [-2,2))",
        "K window_start window_end s",
        row(-2, -2, -1, 30),
        row(0, 0, 1, 70));
  }

  @Test
  public void reservedBoundsAreComparableButNotReplacementKeys() {
    keys("SELECT KEY FROM big WHERE KEY<=-9223372036854775808");
    keys("SELECT KEY FROM big WHERE KEY>=9223372036854775807");
    keys(
        "SELECT KEY FROM big WHERE KEY=-9223372036854775807 OR KEY=9223372036854775806",
        Long.MIN_VALUE + 1,
        Long.MAX_VALUE - 1);
    keys(
        "SELECT KEY FROM big WHERE KEY>-9223372036854775808 AND KEY<9223372036854775807",
        Long.MIN_VALUE + 1,
        0,
        9007199254740992L,
        9007199254740993L,
        Long.MAX_VALUE - 1);
    rejected("SELECT KEY-1 AS KEY FROM big WHERE KEY<0");
    rejected("SELECT KEY+1 AS KEY FROM big WHERE KEY=9223372036854775806");
  }

  @Test
  public void keyOnlySetsKeepSqlMultiplicityAndNulls() {
    sortedKeys(
        "SELECT KEY FROM a UNION ALL SELECT KEY FROM b ORDER BY KEY", 1, 2, 2, 4, 4, 6, 7, 8);
    keys("SELECT KEY FROM a UNION SELECT KEY FROM b", 1, 2, 4, 6, 7, 8);
    keys("SELECT KEY FROM a INTERSECT SELECT KEY FROM b", 2, 4);
    keys("SELECT KEY FROM a EXCEPT SELECT KEY FROM b", 1, 7);
    String twice = "(SELECT KEY FROM a UNION ALL SELECT KEY FROM a)";
    keys(twice + " INTERSECT ALL SELECT KEY FROM b", 2, 2, 4, 4);
    keys(twice + " EXCEPT ALL SELECT KEY FROM b", 1, 1, 7, 7);
    String cte = "WITH x AS (SELECT KEY AS id FROM a), y AS (SELECT KEY AS id FROM b) ";
    String nullable = "SELECT y.id FROM x LEFT JOIN y ON x.id=y.id";
    check(cte + nullable + " UNION " + nullable, "y.id", row((Object) null), row(2), row(4));
  }

  @Test
  public void setAlignmentPreservesKeyPositionsAndLeftLabels() {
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
        "SELECT v,key,KEY AS k FROM a WHERE KEY=1 UNION ALL"
            + " SELECT p,KEY,key AS k FROM b WHERE KEY=2",
        "a.v K k",
        row(10, 1, 1),
        row(1, 2, 2));
    check(
        "SELECT v,KEY,g FROM a WHERE KEY=1 UNION ALL SELECT p,KEY,g FROM b WHERE KEY=4",
        "a.v K a.g",
        row(10, 1, 1),
        row(7, 4, 9));
    String keyed = "SELECT KEY,v FROM a %s SELECT KEY,KEY AS id,p FROM b";
    String trailing = "SELECT KEY,v FROM a %s SELECT p,KEY FROM b";
    for (String operator : Arrays.asList("UNION ALL", "UNION", "EXCEPT", "INTERSECT")) {
      for (String sql : Arrays.asList(keyed, trailing)) {
        rejected(String.format(sql, operator));
      }
      rejected(String.format(trailing, operator), "disagree on the row key");
    }
    rejected("SELECT v,KEY FROM a UNION SELECT KEY,v FROM a", "disagree on the row key");
    rejected("SELECT v FROM a UNION SELECT KEY AS k FROM b", "Select KEY explicitly");
  }

  @Test
  public void aWildcardOverAnonymousQueriesNeedsDifferentNames() {
    String from =
        " FROM (SELECT s1 AS s FROM us.d1 WHERE KEY<2) CROSS JOIN"
            + " (SELECT s2 AS %s FROM us.d1 WHERE KEY<2)";
    String same = String.format(from, "s");
    rejected("SELECT *" + same, "more than one column 'us.d1.s'");
    rejected("SELECT COUNT(*)" + same, "more than one column 'count(us.d1.s)'");
    rejected("SELECT s" + same, "Column 's' is ambiguous.");
    String different = String.format(from, "t");
    check("SELECT *" + different, "s t", row(0, 1), row(0, 2), row(1, 1), row(1, 2));
    check("SELECT *" + different + " WHERE KEY=1", "s t", row(1, 2));
  }

  @Test
  public void anAliasOfAnUnnamedSubqueryBelongsToItsSource() {
    // Two sources have the alias, so that it is shown with their names.
    String same = " FROM (SELECT v AS s FROM a WHERE KEY<3)%s(SELECT p AS s FROM b WHERE KEY>4)";
    String joined = String.format(same, " CROSS JOIN ");
    check("SELECT *" + joined, "a.s b.s", row(10, 7), row(10, 7), row(10, 9), row(10, 9));
    check("SELECT b.s" + joined + " WHERE a.s+b.s>18", "b.s", row(9), row(9));
    check("SELECT b.s,COUNT(a.s) AS c" + joined + " GROUP BY b.s", "b.s c", row(7, 2), row(9, 2));
    ordered("SELECT DISTINCT b.s AS s" + joined + " ORDER BY s DESC", "s", row(9), row(7));
    check("SELECT q.t FROM (SELECT b.s AS t" + joined + " LIMIT 1) AS q", "q.t", row(7));
    check(
        "SELECT p FROM b WHERE EXISTS (SELECT *" + joined + " WHERE b.s=9)",
        "K b.p",
        row(2, 1),
        row(4, 7),
        row(6, 7),
        row(8, 9));
    String listed = String.format(same, ",");
    check(
        "SELECT *" + listed,
        "K a.s b.s",
        row(1, 10, null),
        row(2, 10, null),
        row(6, null, 7),
        row(8, null, 9));
    for (String from : Arrays.asList(joined, listed)) {
      for (String query :
          Arrays.asList("SELECT s%s", "SELECT *%s WHERE s>1", "SELECT *%s ORDER BY s")) {
        rejected(String.format(query, from), "Column 's' is ambiguous.");
      }
    }

    // A join may compare the columns.
    String sources = " FROM (SELECT p AS s,g FROM b) JOIN (SELECT g AS s,v FROM a)";
    check("SELECT *" + sources + " USING s", "a.v b.g b.s", row(10, 1, 1), row(10, 1, 1));
    check(
        "SELECT *" + sources + " ON a.s=b.s",
        "a.s a.v b.g b.s",
        row(1, 10, 1, 1),
        row(1, 10, 1, 1));
    check(
        "SELECT * FROM (SELECT p AS s FROM b) JOIN (SELECT g AS s FROM a) USING KEY",
        "K b.s a.s",
        row(2, 1, 1),
        row(4, 7, 2));
    rejected("SELECT *" + sources + " ON s=s", "Column 's' is ambiguous.");

    // Otherwise the alias alone is the name, and the source may be written in front of it.
    check("SELECT a.s FROM (SELECT v AS s FROM a) WHERE a.s>10", "K s", row(4, 20));
    check(
        "SELECT * FROM (SELECT v AS s FROM a WHERE KEY=4) CROSS JOIN (SELECT p AS t FROM b)"
            + " WHERE b.t=9 AND s=20",
        "s t",
        row(20, 9));
    // A column of the source has precedence.
    check("SELECT a.g FROM (SELECT v AS g,g FROM a WHERE KEY=4)", "K a.g", row(4, 2));

    // The nearest name counts, and a subquery with several sources has none.
    check(
        "WITH c AS (SELECT v FROM a WHERE KEY=4) SELECT * FROM (SELECT v AS s FROM c)"
            + " CROSS JOIN (SELECT v AS s FROM a AS x WHERE KEY=1)"
            + " CROSS JOIN (SELECT s FROM (SELECT p AS s FROM b WHERE KEY=8))",
        "b.s c.s x.s",
        row(9, 20, 10));
    check(
        "SELECT s,a.s FROM (SELECT x.v AS s FROM a AS x JOIN b ON x.g=b.g)"
            + " CROSS JOIN (SELECT v AS s FROM a WHERE KEY=4)",
        "s a.s",
        row(10, 20),
        row(10, 20),
        row(20, 20),
        row(20, 20),
        row(10, 20),
        row(10, 20));
  }

  /** Column pruning must not lose the columns that a joined subquery shows without its source. */
  @Test
  public void joinedSubqueriesKeepTheirRenamedColumns() {
    String from =
        " FROM (SELECT p AS x,g FROM b WHERE KEY=2) CROSS JOIN"
            + " (SELECT v AS y,g FROM a WHERE KEY=4)";
    check("SELECT *" + from, "a.g b.g x y", row(2, 1, 1, 20));
    check("SELECT a.g,y,b.g" + from, "a.g y b.g", row(2, 20, 1));
    check("SELECT y" + from, "y", row(20));
  }

  /** The advice to use AS works next to a wildcard and an expression, too. */
  @Test
  public void aRenamedColumnGoesWithAWildcard() {
    String from = " FROM b WHERE KEY=4";
    check("SELECT p AS x,*" + from, "K x b.g b.key b.p", row(4, 7, 9, 4, 7));
    check("SELECT *,p AS x,g AS y" + from, "K b.g b.key b.p x y", row(4, 9, 4, 7, 7, 9));
    check("SELECT KEY AS id,*" + from, "id b.g b.key b.p", row(4, 9, 4, 7));
    check("SELECT p+1 AS x,*" + from, "K x b.g b.key b.p", row(4, 8, 9, 4, 7));
    assertEquals(
        Arrays.asList("b.g", "b.key", "b.p", "b.p + 1"), query("SELECT *,p+1" + from).getPaths());
    check("SELECT MAX(p) AS x,MAX(*) FROM b", "x max(b.g) max(b.key) max(b.p)", row(9, 9, 8, 9));
    check("SELECT (SELECT MAX(v) FROM a) AS x,*" + from, "K x b.g b.key b.p", row(4, 20, 9, 4, 7));
    check(
        "SELECT (SELECT MAX(v) FROM a) AS x,* FROM b CROSS JOIN plain AS q WHERE b.p=9 AND q.v=20",
        "x b.g b.key b.p q.v",
        row(20, 2, 8, 9, 20));
    // x is the name given with AS, even if the source has a column x as well
    ordered(
        "SELECT y AS x,* FROM sparse WHERE KEY<3 ORDER BY x DESC,KEY",
        "K x sparse.x sparse.y",
        row(1, null, 10, null),
        row(2, 30, 20, 30));
    check("SELECT s.x,s.p FROM (SELECT p AS x,*" + from + ") AS s", "K s.x s.p", row(4, 7, 7));
  }

  @Test
  public void sourcesHaveDifferentNames() {
    for (String from :
        Arrays.asList(
            "a,a",
            "a CROSS JOIN a",
            "a JOIN a ON a.v=a.g",
            "a AS x,b AS x",
            "a AS b,b",
            "(SELECT v FROM a) AS p,(SELECT p FROM b) AS p")) {
      rejected("SELECT * FROM " + from, "FROM has more than one source");
    }
    check("SELECT x.v,y.g FROM a AS x,a AS y WHERE KEY=1", "K x.v y.g", row(1, 10, 1));
    rejected(
        "WITH c AS (SELECT v FROM a),c AS (SELECT p FROM b) SELECT * FROM c",
        "WITH has more than one query 'c'");
    rejected("WITH c(x,x) AS (SELECT v,g FROM a) SELECT * FROM c", "more than one column 'x'");
    check("SELECT v FROM a WHERE KEY<3 GROUP BY v,v", "a.v", row(10));
  }

  @Test
  public void anonymousDerivedPathsBindBeforeGroupingAndSequence() {
    String grouped =
        " AS KEY,test.a.b,SUM(test.b.b)"
            + " FROM (SELECT test.a.b,test.b.b FROM test.a CROSS JOIN test.b) GROUP BY test.a.b";
    String layout = "K test.a.b sum(test.b.b)";
    // The legacy grouping operator enumerates hash groups, not first-seen input rows.
    ordered("SELECT sequence()" + grouped, layout, row(0, 11, 93), row(1, 31, 93));
    ordered(
        "SELECT sequence(1,2)" + grouped + " ORDER BY test.a.b",
        layout,
        row(1, 11, 93),
        row(3, 31, 93));
  }

  @Test
  public void derivedTablesAndCtesOnlyExposeTheirExportedRoles() {
    check(
        "SELECT s.KEY,s.`key` FROM (SELECT a.KEY,a.key FROM a JOIN b ON a.key=b.p) AS s"
            + " WHERE s.key=7",
        "s.KEY s.key",
        row(42, 7),
        row(42, 7));
    String renamed = " FROM (SELECT a.key AS ak FROM a JOIN b ON a.key=b.p) AS s";
    check("SELECT s.ak" + renamed, "s.ak", row(1), row(7), row(7));
    keys("WITH c AS (SELECT KEY FROM a) SELECT KEY FROM c", 1, 2, 4, 7);
    keys("WITH c AS (SELECT KEY FROM a) SELECT c.KEY FROM c");
    check(
        "WITH c(`keY`,`KEY`) AS (SELECT KEY,`keY` FROM ka)"
            + " SELECT `keY` AS x,`KEY` AS y FROM c WHERE `KEY`=1",
        "x y",
        row(3, 1));
    check(
        "SELECT KEY,t.KEY,t.`KEY` AS x FROM (SELECT `keY` AS `KEY` FROM ka) AS t WHERE t.KEY=1",
        "K t.KEY x",
        row(3, 1, 1));
    check(
        "SELECT KEY,t.`keY` AS v FROM (SELECT `key` AS KEY,`keY` FROM ka) AS t WHERE KEY=1",
        "K v",
        row(1, 6));
    keys("SELECT KEY FROM (SELECT `key` AS KEY FROM a) AS t WHERE KEY IN (SELECT p FROM b)", 1, 7);
    rejected("SELECT KEY");
    rejected("SELECT KEY FROM (SELECT KEY AS `key` FROM a) AS t");
    empty("WITH c(k) AS (SELECT KEY FROM a) SELECT c.KEY FROM c");
    rejected("WITH c(k) AS (SELECT KEY FROM a) SELECT KEY FROM c");
    keys("SELECT bad.KEY FROM a");
  }

  @Test
  public void notInLeavesAnOrdinaryColumnUnknownToo() {
    keys("SELECT KEY FROM a WHERE v NOT IN (20,NULL)");
    keys("SELECT KEY FROM a WHERE NOT (v IN (20,NULL))");
    keys("SELECT KEY FROM a WHERE v+0 NOT IN (20,NULL)");
    keys("SELECT KEY FROM a WHERE v IN (20,NULL)", 4);
    keys("SELECT KEY FROM a WHERE NOT (v NOT IN (20,NULL))", 4);
    keys("SELECT KEY FROM a WHERE v IN (NULL)");
    check(
        "SELECT CASE WHEN v NOT IN (20,NULL) THEN 1 ELSE 0 END AS c FROM a WHERE KEY<=2",
        "K c",
        row(1, 0),
        row(2, 0));
    empty("SELECT g,count(v) FROM a GROUP BY g HAVING count(v) NOT IN (1,NULL)");
    // Nothing is compared if the subquery has no rows.
    keys("SELECT KEY FROM sparse WHERE x NOT IN (SELECT p FROM b WHERE KEY<0)", 1, 2, 3);
    keys("SELECT KEY FROM sparse WHERE x NOT IN (SELECT v FROM a WHERE v=10)", 2);
    String correlated = "SELECT KEY FROM a WHERE v NOT IN (SELECT x FROM sparse WHERE sparse.y>a.g";
    keys(correlated + ")");
    keys(correlated + " AND sparse.y<35)", 1, 2, 7);
    // A column that does not exist is not a column without values.
    keys("SELECT KEY FROM a WHERE v NOT IN (SELECT missing FROM b WHERE b.g>a.g)", 1, 2, 4, 7);
  }

  @Test
  public void comparedValuesSelectedAsKeyAreRowKeys() {
    keys("SELECT KEY FROM plain WHERE KEY IN (SELECT KEY+0.1 AS KEY FROM a WHERE KEY=2)", 2);
    keys("SELECT KEY FROM plain WHERE KEY=(SELECT KEY+0.1 AS KEY FROM a WHERE KEY=2)", 2);
    keys("SELECT KEY FROM plain WHERE KEY IN (SELECT p AS KEY FROM b WHERE KEY<5)", 1, 7);
    keys(
        "SELECT KEY FROM plain WHERE KEY IN"
            + " (SELECT p AS KEY FROM b WHERE KEY<5 UNION ALL SELECT KEY FROM a WHERE KEY=4)",
        1,
        4,
        7);
    check(
        "SELECT (SELECT p+0.1 AS KEY FROM b WHERE KEY=4) FROM plain WHERE KEY=1",
        "K key_value",
        row(1, 7));
    for (String condition :
        Arrays.asList("KEY IN ", "KEY NOT IN ", "KEY < ANY ", "KEY <> ALL ", "v IN ")) {
      rejected(
          "SELECT KEY FROM plain WHERE " + condition + "(SELECT p AS KEY FROM b)",
          "duplicated key found: 7");
    }
    keys("SELECT KEY FROM plain WHERE EXISTS (SELECT p AS KEY FROM b)", 1, 2, 4, 7);
    // Each outer row has its own subquery, so that only its values have to differ.
    String correlated = "SELECT KEY FROM a WHERE KEY IN (SELECT p AS KEY FROM b WHERE b.g";
    keys(correlated + "=a.g)", 1, 7);
    keys(correlated + "<=a.g)", 1, 7);
    rejected(correlated + ">a.g)", "duplicated key found: 7");
    // Like any other column that does not exist, it is left out.
    check("SELECT missing AS KEY,v FROM plain WHERE KEY=1", "K plain.v", row(1, 10));
  }

  @Test
  public void rowsWithoutASelectedValueAreNoRows() {
    check("SELECT x FROM sparse WHERE y>0", "K sparse.x", row(2, 20));
    check("SELECT KEY,x FROM sparse WHERE y>0", "K sparse.x", row(2, 20));
    keys("SELECT KEY FROM (SELECT x FROM sparse WHERE y>0) AS p", 2);
    keys("SELECT KEY FROM (SELECT KEY,x FROM sparse WHERE y>0) AS p", 2);
    check("SELECT count(p.x) FROM (SELECT x FROM sparse) AS p", "count(p.x)", row(2));
    ordered(
        "SELECT KEY,x FROM sparse WHERE y>0 ORDER BY KEY DESC LIMIT 1", "K sparse.x", row(2, 20));
    ordered("SELECT x FROM sparse WHERE y>0 ORDER BY y DESC LIMIT 1", "K sparse.x", row(2, 20));
    // The row key is a value of these rows.
    keys("SELECT KEY FROM sparse WHERE y>0", 2, 3);
    check("SELECT KEY AS id,x FROM sparse WHERE y>0", "id sparse.x", row(2, 20), row(3, null));
  }

  @Test
  public void namedColumnsRemainWithoutValues() {
    for (String items : Arrays.asList("x,y", "KEY,x,y")) {
      check(
          "SELECT " + items + " FROM sparse WHERE KEY=3", "K sparse.x sparse.y", row(3, null, 40));
    }
    for (String items : Arrays.asList("*", "KEY,*")) {
      check("SELECT " + items + " FROM sparse WHERE KEY=3", "K sparse.y", row(3, 40));
    }
    check(
        "SELECT v,(SELECT v,g FROM a WHERE v<0) FROM plain WHERE KEY=1",
        "K plain.v a.v a.g",
        row(1, 10, null, null));
    check(
        "SELECT KEY,(SELECT KEY,v FROM a WHERE KEY<0) FROM plain WHERE KEY=1",
        "K key_value a.v",
        row(1, null, null));
    check("SELECT v,missing FROM plain WHERE KEY=1", "K plain.v", row(1, 10));
  }

  @Test
  public void aResultWithoutRowsHasItsColumns() {
    for (String condition : Arrays.asList(" WHERE KEY<0", " WHERE v<0")) {
      String from = " FROM a" + condition;
      check("SELECT v" + from, "K a.v");
      check("SELECT KEY,g,v" + from, "K a.g a.v");
      check("SELECT v AS x,v+1 AS y" + from, "K x y");
      check("SELECT p.v FROM (SELECT v" + from + ") AS p", "K p.v");
      check("SELECT ja.*,p.v FROM ja JOIN (SELECT v" + from + ") AS p", "ja.KEY ja.key ja.v p.v");
      check(
          "SELECT v" + from + " UNION ALL SELECT v FROM jb", "K a.v", row(150, 200), row(250, 300));
      empty("SELECT v,count(g)" + from + " GROUP BY v");
    }
    for (String items : Arrays.asList("missing", "count(missing)", "max(missing)")) {
      empty("SELECT " + items + " FROM a");
    }
  }

  @Test
  public void selectedColumnsHaveDifferentNames() {
    String message = "more than one column";
    for (String items :
        Arrays.asList(
            "KEY AS `key`,`key`",
            "`key`,v AS `key`",
            "v AS x,g AS x",
            "v,v",
            "KEY,KEY",
            "KEY,v,(KeY)",
            "KEY,v AS KEY",
            "v AS KEY,KEY",
            "*,*",
            "v,*",
            "KEY,*,KEY",
            "v+1,v + 1",
            "1,1",
            "MAX(v),MAX(v)",
            "MAX(*),MAX(v)",
            "(SELECT MAX(p) FROM b),(SELECT MAX(p) FROM b)",
            "(SELECT v FROM a WHERE KEY=1),v")) {
      String select = "SELECT " + items + " FROM a";
      rejected(select, message);
      // Whether there are rows makes no difference.
      rejected(select + " WHERE KEY<0", message);
      rejected("SELECT * FROM (" + select + ") AS p", message);
      rejected("WITH c AS (" + select + ") SELECT * FROM c", message);
    }
    // Only the data tells which columns are behind a wildcard.
    for (String items : Arrays.asList("v AS `a.g`,g", "KEY AS `key`,*", "* AS x")) {
      rejected("SELECT " + items + " FROM a", message);
      rejected("SELECT * FROM (SELECT " + items + " FROM a) AS p", message);
    }
    for (String statement :
        Arrays.asList(
            "SELECT DISTINCT v,v FROM a",
            "SELECT v,COUNT(g),v FROM a GROUP BY v",
            "SELECT v FROM a WHERE EXISTS (SELECT p,p FROM b)",
            "SELECT v,g FROM a UNION ALL SELECT p,p FROM b",
            "SELECT p,p FROM b EXCEPT SELECT v,g FROM a",
            "INSERT INTO unused(KEY,x,y) VALUES (SELECT KEY,v,v FROM a)",
            "SELECT MIN(v),MIN(v) FROM a OVER WINDOW (SIZE 4 IN [0,8))",
            "SELECT MIN(v) AS window_start FROM a OVER WINDOW (SIZE 4 IN [0,8))")) {
      rejected(statement, message);
    }
    // The columns of the result are path and value.
    assertEquals(
        Arrays.asList("path", "value"), query("SELECT FIRST(p),FIRST(*) FROM b").getPaths());
    check("SELECT KEY AS `key` FROM a WHERE KEY=1", "a.key", row(1));
    check("SELECT v AS `key` FROM a WHERE KEY=1", "K a.key", row(1, 10));
  }

  @Test
  public void aSelectedSubqueryIsOneValuePerColumn() {
    String from = " FROM plain WHERE KEY=1";
    check("SELECT (SELECT p FROM b WHERE KEY=4)" + from, "K b.p", row(1, 7));
    check("SELECT (SELECT p,g FROM b WHERE KEY=4)" + from, "K b.p b.g", row(1, 7, 9));
    check("SELECT (SELECT KEY,p FROM b WHERE KEY=4)" + from, "K key_value b.p", row(1, 4, 7));
    check("SELECT (SELECT max(p) FROM b) AS top" + from, "K top", row(1, 9));
    for (String items : Arrays.asList("KEY,p", "p,g", "KEY,KEY AS id", "max(p),min(p)")) {
      for (String name : Arrays.asList("x", "KEY")) {
        rejected(
            "SELECT v,(SELECT " + items + " FROM b WHERE KEY=4) AS " + name + from,
            "subquery with 2 columns");
      }
    }
    check("SELECT * FROM (SELECT KEY,p FROM b WHERE KEY=4) AS x", "K x.p", row(4, 7));
  }

  @Test
  public void aScalarSubqueryMayReadTheComparedColumn() {
    keys("SELECT KEY FROM b WHERE p=(SELECT p FROM b WHERE g=9)", 4, 6);
    keys("SELECT KEY FROM b WHERE KEY=(SELECT g FROM b WHERE KEY=6)", 2);
    keys("SELECT KEY FROM b WHERE p>(SELECT p FROM b WHERE g=9)", 8);
  }

  @Test
  public void sourcesWithoutRowKeysAreCombinedByACrossJoin() {
    String ids = "(SELECT KEY AS id FROM ja)";
    check(
        "SELECT x.id,jb.v FROM " + ids + " AS x,jb",
        "x.id jb.v",
        row(50, 200),
        row(50, 300),
        row(150, 200),
        row(150, 300));
    check(
        "SELECT * FROM " + ids + " AS x," + ids + " AS y",
        "x.id y.id",
        row(50, 50),
        row(50, 150),
        row(150, 50),
        row(150, 150));
  }

  @Test
  public void outerJoinColumnsAndKeysHaveIndependentRoles() {
    table("jl", "v x", row(1, 10, 100), row(2, 20, 200));
    table("jr", "v y", row(2, 10, 300), row(3, 30, 400));
    String full = " FROM jl FULL JOIN jr USING (v)";
    Object[][] rows = {row(10, 100, 300), row(20, 200, null), row(30, null, 400)};
    check("SELECT *" + full, "jl.v jl.x jr.y", rows);
    check("SELECT * FROM jl NATURAL FULL OUTER JOIN jr", "jl.v jl.x jr.y", rows);
    ordered("SELECT v,jl.x,jr.y" + full + " ORDER BY v", "v jl.x jr.y", rows);
    ordered("SELECT v" + full + " ORDER BY jr.v", "v", row(10), row(30), row(20));
    ordered("SELECT DISTINCT jl.v" + full + " ORDER BY jl.v", "jl.v", row(10), row(20), row(30));
    check(
        "SELECT jl.x, COUNT(jr.y) AS n FROM jl NATURAL JOIN jr GROUP BY jl.x ORDER BY jl.x",
        "jl.x n",
        row(100, 1));
    check(
        "SELECT jl.v, COUNT(jr.y) AS n FROM jl JOIN jr USING v GROUP BY jl.v ORDER BY jl.v",
        "jl.v n",
        row(10, 1));
    check("SELECT jl.v,jr.v" + full, "jl.v", row(10), row(20), row(30));
    check("SELECT *" + full + " WHERE jr.y>350", "jl.v jr.y", row(30, 400));
    check("SELECT jr.v FROM jl RIGHT JOIN jr USING v WHERE jl.x>0", "jr.v", row(10));
    check("SELECT COUNT(v) AS c,SUM(v) AS s" + full, "c s", row(3, 60));
    empty("SELECT * FROM jl NATURAL FULL JOIN jr WHERE jl.v=30");
    check("SELECT * FROM jl NATURAL FULL JOIN jr WHERE jr.y>350", "jl.v jr.y", row(30, 400));
    empty("SELECT * FROM jl JOIN jr ON jl.v=jr.v WHERE jl.key=jr.v");
    empty("SELECT * FROM jl CROSS JOIN jr WHERE jl.key=jr.key");
    check("SELECT *" + full + " WHERE v=30", "jl.v jr.y", row(30, 400));
    check("SELECT *" + full + " WHERE jl.v=30", "jl.v jl.x jr.y");
    check(
        "SELECT * FROM jl RIGHT JOIN jr USING v",
        "jl.x jr.v jr.y",
        row(100, 10, 300),
        row(null, 30, 400));
    check(
        "SELECT jr.* FROM jl LEFT JOIN jr ON jl.v=jr.v",
        "jr.v jr.y",
        row(10, 300),
        row(null, null));
    check("SELECT jl.key,jr.key,jl.v FROM jl LEFT JOIN jr ON jl.v=jr.v", "jl.v", row(10), row(20));
    empty("SELECT * FROM jl LEFT JOIN jr ON jl.v=jr.v WHERE jl.key=2");
    empty("SELECT * FROM jl JOIN jr USING KEY WHERE jl.x>jr.y");
    empty("SELECT * FROM jl LEFT JOIN jr USING KEY WHERE jr.y>350");
    ordered(
        "SELECT * FROM jl,jr",
        "K jl.v jl.x jr.v jr.y",
        row(1, 10, 100, null, null),
        row(2, 20, 200, 10, 300),
        row(3, null, null, 30, 400));
    check("SELECT * FROM jl,jr WHERE jl.v=jr.v", "jl.v jl.x jr.v jr.y", row(10, 100, 10, 300));
    rejected("SELECT * FROM jl NATURAL JOIN jr USING v");
    rejected("SELECT * FROM jl JOIN jr ON jl.x>jr.missing", "jr.missing");
    rejected("SELECT * FROM jl JOIN jr ON jl.key=jr.key");
    rejected("SELECT jl.x FROM jl JOIN jr ON jl.v=jr.missing", "jr.missing");
    check("SELECT jl.x FROM jl LEFT JOIN jmissing ON jl.v=jmissing.v", "jl.x", row(100), row(200));
    for (String join :
        Arrays.asList(
            "FULL JOIN jmissing USING v",
            "NATURAL FULL JOIN jmissing",
            "FULL JOIN jmissing ON jl.v=jmissing.v")) {
      check("SELECT * FROM jl " + join + " WHERE KEY>0", "jl.v jl.x");
      check(
          "SELECT * FROM jl " + join + " WHERE KEY>0 OR jl.v>0",
          "jl.v jl.x",
          row(10, 100),
          row(20, 200));
    }
    rejected("SELECT * FROM (SELECT KEY FROM jl) l FULL JOIN jr USING v WHERE KEY>0", "l.v");
  }

  @Test
  public void optimizationPreservesOnValidationAndWhereSemantics() {
    table("jq", "v x s", row(1, 10, 100, "'one'"), row(2, 20, 200, "'two'"));
    table("jp", "v y", row(2, 10, 300), row(3, 30, 400));
    try {
      for (String enabled : Arrays.asList("off", "on")) {
        query("SET RULES FilterPushDownRule=" + enabled);
        rejected("SELECT * FROM jq JOIN jp ON jq.v=jq.s", "Incomparable");
        rejected("SELECT * FROM jq JOIN jp ON jq.key=jp.v", "jq.key");
        empty("SELECT * FROM jq CROSS JOIN jp WHERE jq.s=jp.v");
        empty("SELECT * FROM jq JOIN jp ON jq.v=jp.v WHERE jq.key=jp.v");
        empty("SELECT * FROM jq CROSS JOIN jp WHERE jq.key=jp.key");
        check("SELECT * FROM jq FULL JOIN jp USING v WHERE jp.y>350", "jp.y jq.v", row(400, 30));
        check("SELECT jp.v FROM jq RIGHT JOIN jp USING v WHERE jq.x>0", "jp.v", row(10));
      }
    } finally {
      query("SET RULES FilterPushDownRule=off");
    }
  }

  @Test
  public void chainedJoinsMatchOnlyVisibleColumnsAndKeepDuplicateRows() {
    table("jx", "v x", row(1, 10, 100), row(2, 10, 200));
    table("jy", "v y", row(1, 10, 150), row(2, 10, 250), row(3, 30, 350));
    table("jz", "v z", row(1, 10, 500), row(2, 30, 600));
    check(
        "SELECT * FROM jx FULL JOIN jy ON jx.v=jy.v AND jx.x>jy.y",
        "jx.v jx.x jy.v jy.y",
        row(10, 100, null, null),
        row(10, 200, 10, 150),
        row(null, null, 10, 250),
        row(null, null, 30, 350));
    check(
        "SELECT * FROM jx FULL JOIN jy USING v JOIN jz USING v",
        "jx.v jx.x jy.y jz.z",
        row(10, 100, 150, 500),
        row(10, 100, 250, 500),
        row(10, 200, 150, 500),
        row(10, 200, 250, 500),
        row(30, null, 350, 600));
    rejected("SELECT * FROM jx JOIN jy ON jx.v=jy.v JOIN jz USING v", "Ambiguous join column");
    check(
        "SELECT * FROM jx JOIN jy USING KEY JOIN jz ON jx.v=jz.v",
        "jx.v jx.x jy.v jy.y jz.v jz.z",
        row(10, 100, 10, 150, 10, 500),
        row(10, 200, 10, 250, 10, 500));
    check(
        "SELECT * FROM jx JOIN jy USING (KEY,v) JOIN jz USING (KEY,v)",
        "K jx.v jx.x jy.y jz.z",
        row(1, 10, 100, 150, 500));
    check(
        "SELECT * FROM jx FULL JOIN jy USING (KEY,v) WHERE jy.y>300",
        "K jx.v jy.y",
        row(3, 30, 350));
    empty("SELECT * FROM jx FULL JOIN jy USING (KEY,v) WHERE jx.v=30");
    empty("SELECT * FROM jx FULL JOIN jy USING v FULL JOIN jz USING v WHERE jx.v=30");
    check(
        "SELECT jx.x,jy.y,jz.z FROM jx FULL JOIN jy USING v JOIN jz ON jy.v=jz.v",
        "jx.x jy.y jz.z",
        row(100, 150, 500),
        row(100, 250, 500),
        row(200, 150, 500),
        row(200, 250, 500),
        row(null, 350, 600));
    rejected("SELECT * FROM jx JOIN jy ON jx.v=jy.v JOIN jz USING KEY");
  }

  @Test
  public void nullsMatchNoOtherValueInUsing() {
    String sources = "(SELECT x,y FROM sparse) AS l %s JOIN (SELECT x,y FROM sparse) AS h USING ";
    String keyed = "SELECT * FROM " + sources + "(KEY,x)";
    String layout = "K l.x l.y h.y";
    Object[][] matched = {row(1, 10, null, null), row(2, 20, 30, 30)};
    check(String.format(keyed, ""), layout, matched);
    check(String.format(keyed, "LEFT"), layout, matched[0], matched[1], row(3, null, 40, null));
    check(
        String.format(keyed, "FULL"),
        layout,
        matched[0],
        matched[1],
        row(3, null, 40, null),
        row(3, null, null, 40));
    check(String.format("SELECT * FROM " + sources + "(x,y)", ""), "l.x l.y", row(20, 30));
    rejected("SELECT * FROM ja JOIN jb USING (v,v)", "'v' is specified more than once in USING");
  }

  @Test
  public void windowBoundsAreShownOnce() {
    String windows = " FROM (SELECT min(v) AS m FROM plain OVER WINDOW (SIZE 4 IN [0,8))) AS p";
    ordered(
        "SELECT *" + windows, "K window_start window_end p.m", row(0, 0, 3, 10), row(4, 4, 7, 10));
    ordered(
        "SELECT p.m,window_start" + windows, "K window_start p.m", row(0, 0, 10), row(4, 4, 10));
  }

  @Test
  public void firstAndLastNameTheKeyAsItIsWritten() {
    for (String item : Arrays.asList("FIRST(KEY)", "LAST(KEY)")) {
      List<Object> row =
          result("SELECT " + item + " FROM plain", "K path:BINARY value:BINARY").get(0);
      assertEquals("KEY", new String((byte[]) row.get(1), StandardCharsets.UTF_8));
      assertEquals(row.get(0).toString(), new String((byte[]) row.get(2), StandardCharsets.UTF_8));
    }
  }

  @Test
  public void columnsOfSetOperandsKeepTheirPositions() {
    check(
        "SELECT p.g FROM (SELECT v,g FROM a WHERE KEY=4 UNION ALL SELECT p,g FROM b WHERE KEY=4) AS p",
        "K p.g",
        row(4, 2),
        row(4, 9));
    check(
        "SELECT KEY,p.g FROM"
            + " (SELECT v,KEY,g FROM a WHERE KEY=4 UNION ALL SELECT p,KEY,g FROM b WHERE KEY=4) AS p",
        "K p.g",
        row(4, 2),
        row(4, 9));
    String positioned = " FROM (SELECT v,KEY,g FROM a WHERE KEY=4) AS p";
    check("SELECT *" + positioned, "K p.g p.v", row(4, 2, 20));
    check("SELECT v,g" + positioned, "K p.v p.g", row(4, 20, 2));
  }

  @Test
  public void otherOptimizerRulesKeepTheRows() {
    String rules = "SET RULES FilterPushDownRule=%1$s, ConstantFoldingRule=%1$s";
    query(String.format(rules, "on"));
    try {
      // The filter is pushed down to each fragment, before fragments are pruned by it.
      check("SELECT v FROM a WHERE KEY=1", "K a.v", row(1, 10));
      check("SELECT v,g FROM a WHERE KEY>=4", "K a.v a.g", row(4, 20, 2), row(7, 10, 2));
      check("SELECT count(v),sum(v) FROM a WHERE KEY=4", "count(a.v) sum(a.v)", row(1, 20));
      // Folding changes the name of the column in which a row needs a value.
      check("SELECT x*2*3+1 AS c FROM sparse", "K c", row(1, 61), row(2, 121));
      check("SELECT KEY,x*2*3+1 AS c FROM sparse WHERE y>0", "K c", row(2, 121));
    } finally {
      query(String.format(rules, "off"));
    }
  }

  @Test
  public void aDeleteSubquerySelectsExactlyOneColumn() {
    table("one", "v keep", row(1, 11, 101), row(2, 12, 102));
    for (String subquery :
        Arrays.asList(
            "SELECT KEY,KEY AS id FROM b WHERE KEY<0",
            "SELECT KEY,p FROM b WHERE KEY<0",
            "SELECT KEY AS id,p AS KEY FROM b WHERE KEY=2",
            "SELECT * FROM plain WHERE KEY<0",
            "SELECT * FROM plain WHERE KEY=1",
            "SELECT KEY FROM b UNION ALL SELECT * FROM plain")) {
      for (String operator : Arrays.asList(" IN ", " NOT IN ")) {
        rejected(
            "DELETE FROM one.v WHERE KEY" + operator + "(" + subquery + ")",
            "exactly one explicit column");
      }
    }
    rejected(
        "DELETE FROM one.v WHERE KEY NOT IN (SELECT p AS KEY FROM b)", "duplicated key found: 7");
    for (String sql :
        Arrays.asList(
            "DELETE FROM one.v WHERE KEY=(SELECT p FROM b)",
            "SELECT v FROM one WHERE KEY=(SELECT p FROM b)")) {
      assertEquals(
          sql,
          StatusCode.STATEMENT_EXECUTION_ERROR.getStatusCode(),
          IGINX.execute(sql + ";").getStatus().code);
    }
    check("SELECT v FROM one", "K one.v", row(1, 11), row(2, 12));
    query("DELETE FROM one.v WHERE KEY IN (SELECT p AS KEY FROM b WHERE KEY=2)");
    check("SELECT v FROM one", "K one.v", row(2, 12));
  }

  @Test
  public void insertFromSelectKeepsTheOrderAndLimitOfTheQuery() {
    IGINX.query("INSERT INTO ins.a (KEY,v,`key`) VALUES (SELECT KEY,g,`key` FROM a LIMIT 2);");
    check("SELECT v,`key` FROM ins.a", "K ins.a.v ins.a.key", row(1, 1, 4), row(2, 1, 7));
    IGINX.query(
        "INSERT INTO ins.b (KEY,v) VALUES (SELECT KEY,g FROM a ORDER BY KEY DESC LIMIT 1);");
    check("SELECT v FROM ins.b", "K ins.b.v", row(7, 2));
    IGINX.query("INSERT INTO ins.c (KEY,v) VALUES (SELECT KEY,KEY+1 FROM a WHERE KEY<3);");
    check("SELECT v FROM ins.c", "K ins.c.v", row(1, 2), row(2, 3));
    IGINX.query(
        "INSERT INTO ins.d (KEY,v) VALUES (WITH c AS (SELECT KEY,g FROM a) SELECT g FROM c"
            + " WHERE KEY>2) TIME_OFFSET=10;");
    check("SELECT v FROM ins.d", "K ins.d.v", row(14, 2), row(17, 2));
  }

  @Test
  public void insertFromSelectWritesARowOnceIfItsKeyIsStoredTwice() throws IOException {
    Path mixed = READ_ONLY.newFolder("mixed").toPath();
    Files.write(mixed.resolve("f"), "old".getBytes(StandardCharsets.UTF_8));
    int port;
    try (ServerSocket socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }
    IGINX.query(
        String.format(
            "ADD STORAGEENGINE (\"127.0.0.1\",%d,\"filesystem\",OPTIONS(dummy_dir '%s',"
                + "has_data 'true',is_read_only 'true',iginx_port '%d'));",
            port,
            mixed.toString().replace('\\', '/'),
            ConfigDescriptor.getInstance().getConfig().getPort()));
    IGINX.query("INSERT INTO mixed (KEY,f,x) VALUES (0,\"new\",5),(1,\"new\",6);");
    // A stream only finds the repeated key while it is read, after the status has been sent.
    assertEquals(
        ConfigDescriptor.getInstance().getConfig().isUseStreamExecutor()
            ? RpcUtils.SUCCESS.code
            : RpcUtils.PARTIAL_SUCCESS.code,
        IGINX.execute("SELECT * FROM mixed;").getStatus().code);
    IGINX.execute("INSERT INTO ins.e (KEY,f,x) VALUES (SELECT f,x FROM mixed);");
    check("SELECT x FROM ins.e", "K ins.e.x", row(0, 5), row(1, 6));
    check("SELECT COUNT(f) FROM ins.e", "count(ins.e.f)", row(2));
  }

  @Test
  public void aMissingColumnInADeleteSubqueryDeletesNothing() {
    table("del.v", "x", row(1, 10), row(2, 20), row(3, 30));
    String all = "DELETE FROM del.v.x WHERE KEY NOT IN ";
    for (String subquery :
        Arrays.asList(
            "SELECT typo FROM b",
            "SELECT b.p FROM b",
            "SELECT MAX(typo) FROM b",
            "SELECT p+typo FROM b",
            "SELECT KEY FROM missing",
            "SELECT p FROM b WHERE typo=1",
            "SELECT KEY FROM b WHERE KEY>typo",
            "SELECT p FROM b GROUP BY p HAVING MAX(typo)>1",
            "SELECT p FROM b ORDER BY typo LIMIT 1",
            "SELECT p FROM b UNION SELECT typo FROM b",
            "SELECT p FROM b UNION SELECT p FROM b ORDER BY typo",
            "SELECT p FROM b WHERE KEY IN (SELECT typo FROM ja)",
            "SELECT p FROM b WHERE EXISTS (SELECT v FROM ja AS y WHERE y.v=typo)",
            "SELECT b.p FROM b JOIN ja ON b.p=ja.typo",
            "SELECT b.p FROM b JOIN ja USING typo",
            "SELECT x.typo FROM (SELECT p FROM b) AS x",
            "SELECT x.typo FROM (SELECT * FROM b) AS x",
            "SELECT x.p FROM (SELECT p FROM b) AS x WHERE x.typo=3",
            "SELECT x.p FROM (SELECT p FROM b WHERE typo=1) AS x",
            "SELECT x.k FROM (SELECT y.typo AS k FROM (SELECT * FROM b) AS y) AS x",
            "SELECT typo FROM (SELECT p FROM b)")) {
      rejected(all + "(" + subquery + ")");
    }
    rejected(all + "(SELECT KEY,p FROM b)", "exactly one explicit column");
    rejected(all + "(SELECT * FROM b)", "exactly one explicit column");
    sortedKeys("SELECT KEY FROM del.v ORDER BY KEY", 1, 2, 3);
  }

  @Test
  public void anOverflowNeverDeletesOrMovesARow() {
    String max = "9223372036854775807";
    IGINX.query("INSERT INTO over (KEY,v,big) VALUES (1,1,5),(2,2," + max + "),(3,3," + max + ");");
    table("gone", "v", row(1, 1), row(2, 2), row(3, 3));
    for (String subquery :
        Arrays.asList(
            "SELECT KEY FROM over WHERE KEY+" + max + ">0",
            "SELECT KEY*" + max + " FROM over",
            "SELECT 0-big-big FROM over",
            "SELECT -(0-big-1) FROM over",
            "SELECT KEY FROM over WHERE v>" + max + "+1",
            "SELECT SUM(big) FROM over",
            "SELECT SUM(big) FROM over GROUP BY v%2",
            "SELECT v FROM over GROUP BY v HAVING SUM(big+1)>0",
            "SELECT x.s FROM (SELECT big+1 AS s FROM over) AS x")) {
      rejected("DELETE FROM gone.v WHERE KEY NOT IN (" + subquery + ")", "verflow");
    }
    for (String select :
        Arrays.asList(
            "SELECT KEY*6148914691236517206 AS KEY,v FROM over",
            "SELECT SUM(big) AS KEY,1 FROM over",
            "SELECT SUM(big) AS s,SUM(big) AS KEY FROM over",
            "SELECT SUM(big+1) AS s,MAX(big+1) AS KEY FROM over",
            "SELECT big+1 AS KEY,COUNT(v) FROM over GROUP BY big+1",
            "SELECT KEY,v FROM over WHERE v>5 UNION ALL SELECT big+1 AS KEY,v FROM over",
            "SELECT * FROM (SELECT KEY*6148914691236517206 AS KEY,v FROM over)",
            "SELECT x.k AS KEY,x.v FROM (SELECT KEY*6148914691236517206 AS k,v FROM over) AS x",
            "WITH c AS (SELECT KEY*6148914691236517206 AS k,v FROM over) SELECT k AS KEY,v FROM c",
            "SELECT CASE WHEN v>0 THEN big+2 ELSE 1 END AS KEY,v FROM over")) {
      rejected("INSERT INTO moved (KEY,v) VALUES (" + select + ")", "verflow");
    }
    sortedKeys("SELECT KEY FROM gone ORDER BY KEY", 1, 2, 3);
    // Only the row key must be exact, ordinary columns wrap around.
    IGINX.query("INSERT INTO moved (KEY,v) VALUES (SELECT KEY*10 AS KEY,big+1 FROM over);");
    check(
        "SELECT v FROM moved",
        "K moved.v",
        row(10, 6),
        row(20, Long.MIN_VALUE),
        row(30, Long.MIN_VALUE));
    IGINX.query("DELETE FROM gone.v WHERE KEY NOT IN (SELECT KEY+1 FROM over);");
    check("SELECT v FROM gone", "K gone.v", row(2, 2), row(3, 3));
  }

  @Test
  public void deleteReadsTheColumnThatItsSubquerySelects() {
    table("del.w", "x", row(1, 10), row(2, 20), row(3, 30), row(4, 40), row(5, 50), row(6, 60));
    String delete = "DELETE FROM del.w.x WHERE ";
    IGINX.query(delete + "KEY IN (SELECT p FROM b WHERE KEY=2);");
    sortedKeys("SELECT KEY FROM del.w ORDER BY KEY", 2, 3, 4, 5, 6);
    IGINX.query(delete + "KEY=(SELECT x.k FROM (SELECT KEY AS k FROM b) AS x ORDER BY k LIMIT 1);");
    sortedKeys("SELECT KEY FROM del.w ORDER BY KEY", 3, 4, 5, 6);
    IGINX.query(delete + "KEY<5 AND KEY IN (SELECT KEY FROM b);");
    sortedKeys("SELECT KEY FROM del.w ORDER BY KEY", 3, 5, 6);
    rejected(delete + "KEY<4 AND EXISTS (SELECT * FROM b WHERE p>100)", "delete nothing");
    IGINX.query(delete + "KEY<4 AND NOT EXISTS (SELECT * FROM b WHERE p>100);");
    sortedKeys("SELECT KEY FROM del.w ORDER BY KEY", 5, 6);
    IGINX.query(delete + "KEY NOT IN (SELECT a.v FROM a JOIN ja USING KEY) AND KEY<6;");
    sortedKeys("SELECT KEY FROM del.w ORDER BY KEY", 6);
  }
}
