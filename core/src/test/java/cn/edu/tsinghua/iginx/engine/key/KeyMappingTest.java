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
package cn.edu.tsinghua.iginx.engine.key;

import static cn.edu.tsinghua.iginx.thrift.ColumnRole.ROW_KEY;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.VALUE;
import static cn.edu.tsinghua.iginx.thrift.DataType.BINARY;
import static cn.edu.tsinghua.iginx.thrift.DataType.LONG;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Data;
import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Expr;
import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Frame;
import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Plan;
import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Slot;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionParams;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionType;
import cn.edu.tsinghua.iginx.engine.shared.function.MappingFunction;
import cn.edu.tsinghua.iginx.engine.shared.function.MappingType;
import cn.edu.tsinghua.iginx.engine.shared.function.udf.utils.DataUtils;
import cn.edu.tsinghua.iginx.sql.SqlLexer;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.junit.Test;

public class KeyMappingTest {
  // The key is deliberately not the first input slot.
  private static final List<Slot> INPUT =
      Arrays.asList(
          new Slot("ka", "keY", new Field("ka.keY", LONG), VALUE, false, true),
          new Slot("ka", "key", Field.KEY, ROW_KEY, false, false),
          new Slot("ka", "KEY", new Field("ka.KEY", LONG), VALUE, false, true));

  private static SqlParser parser(String sql) {
    return new SqlParser(new CommonTokenStream(new SqlLexer(CharStreams.fromString(sql))));
  }

  private static Plan bind(String sql) {
    SqlParser parser = parser(sql + ";");
    SqlParser.SelectStatementContext statement =
        (SqlParser.SelectStatementContext) parser.sqlStatement().statement();
    assertEquals(sql, 0, parser.getNumberOfSyntaxErrors());
    SqlParser.SelectContext select = statement.queryClause().select();
    Plan input =
        new Plan() {
          public List<Slot> slots() {
            return INPUT;
          }

          public Data run(Frame parent) {
            return new Data(
                INPUT,
                Arrays.asList(
                    new Object[] {3L, 1L, 8L},
                    new Object[] {null, 2L, 7L},
                    new Object[] {13L, 5L, 17L}));
          }
        };
    KeyQuery.Execution execution = new KeyQuery.Execution(null);
    KeyScope scope = new KeyScope(execution, null, INPUT, select.fromClause());
    Expr where =
        select.whereClause() == null ? null : scope.condition(select.whereClause().orExpression());
    return KeyMapping.bind(
        input,
        scope,
        select,
        where,
        statement.orderByClause(),
        statement.limitClause(),
        slots -> new KeyScope(execution, null, slots));
  }

  private static void check(Object[] row, long key, String path, String value) {
    assertEquals(key, row[0]);
    assertArrayEquals(path.getBytes(StandardCharsets.UTF_8), (byte[]) row[1]);
    assertArrayEquals(value.getBytes(StandardCharsets.UTF_8), (byte[]) row[2]);
  }

  @Test
  public void firstAndLastKeepOneRowPerSelectedPathEvenOnEqualKeys() {
    Data first = bind("SELECT FIRST((KeY)), FIRST(`keY`), FIRST(`KEY`) FROM ka").run(null);
    assertEquals(3, first.rows.size());
    assertEquals(0, first.keyIndex());
    assertEquals(Arrays.asList(1, 2), first.explicitIndices());
    assertEquals(new Field("path", BINARY), first.slots.get(1).field);
    assertEquals(new Field("value", BINARY), first.slots.get(2).field);
    check(first.rows.get(0), 1, "KEY", "1");
    check(first.rows.get(1), 1, "ka.keY", "3");
    check(first.rows.get(2), 1, "ka.KEY", "8");
    assertThrows(SQLParserException.class, () -> bind("SELECT FIRST(ka.keY) FROM ka"));
    assertThrows(SQLParserException.class, () -> bind("SELECT LAST(ka.`KEY`) FROM ka"));
    Data qualified =
        bind("SELECT FIRST(ka.keY), FIRST(ka.`KEY`) FROM (SELECT * FROM ka) AS ka").run(null);
    assertEquals(2, qualified.rows.size());
    check(qualified.rows.get(0), 1, "ka.keY", "3");
    check(qualified.rows.get(1), 1, "ka.KEY", "8");
    assertThrows(SQLParserException.class, () -> bind("SELECT FIRST(ka.KeY) FROM ka"));
    Data last = bind("SELECT LAST(key), LAST(`keY`), LAST(`KEY`) FROM ka").run(null);
    check(last.rows.get(0), 5, "KEY", "5");
    check(last.rows.get(1), 5, "ka.keY", "13");
    check(last.rows.get(2), 5, "ka.KEY", "17");
  }

  @Test
  public void filteringPrecedesMappingAndOrderingUsesTheOutputSlots() {
    Data wildcard = bind("SELECT FIRST(*) FROM ka WHERE KEY>1").run(null);
    assertEquals(2, wildcard.rows.size());
    check(wildcard.rows.get(0), 2, "ka.KEY", "7");
    check(wildcard.rows.get(1), 5, "ka.keY", "13");
    Data page = bind("SELECT FIRST(KEY),LAST(KEY+1) FROM ka ORDER BY KEY DESC LIMIT 1").run(null);
    assertEquals(1, page.rows.size());
    check(page.rows.get(0), 5, "KEY + 1", "6");
    Data empty = bind("SELECT FIRST(KEY) FROM ka WHERE KEY<0").run(null);
    assertTrue(empty.rows.isEmpty());
    assertEquals(3, empty.slots.size());
  }

  @Test
  public void scalarQueriesFallThroughAndIncompatibleCardinalitiesFailAtBindTime() {
    assertNull(bind("SELECT FIRST_VALUE(KEY),SUM(KEY) FROM ka"));
    assertNull(bind("SELECT KEY,ratio(KEY,`KEY`) FROM ka"));
    assertThrows(SQLParserException.class, () -> bind("SELECT FIRST(KEY),MAX(KEY) FROM ka"));
    assertThrows(SQLParserException.class, () -> bind("SELECT LAST(KEY),`KEY` FROM ka"));
    assertThrows(SQLParserException.class, () -> bind("SELECT LAST(KEY) FROM ka GROUP BY KEY"));
    assertThrows(SQLParserException.class, () -> bind("SELECT FIRST(DISTINCT KEY) FROM ka"));
    assertThrows(SQLParserException.class, () -> bind("SELECT FIRST(SUM(KEY)) FROM ka"));
  }

  @Test
  public void udfBoundaryEscapesOrdinaryKeyAndRestoresLabelsWithoutPromotion() throws Exception {
    KeyScope scope =
        new KeyScope(
            new KeyQuery.Execution(null),
            null,
            Arrays.asList(
                new Slot(null, "key", new Field("key", LONG), VALUE, false, true), INPUT.get(1)));
    SqlParser.FunctionContext fn = parser("echo_rows(KEY,`key`,`key`,7,n=3)").function();
    KeyFunctions.Call call =
        new KeyFunctions.Call(scope, fn, KeyFunctions.arguments(scope, fn), new EchoRows());
    List<Frame> samples = Collections.singletonList(new Frame(new Object[] {42L, 1L}, null));
    Table table = KeyMapping.udsf(call, samples, null, null);
    assertTrue(table.getHeader().hasKey());
    assertEquals(101L, table.getRow(0).getKey());
    assertArrayEquals(new Object[] {1L, 42L, 42L}, table.getRow(0).getValues());
    assertEquals("echo_rows(KEY)", table.getHeader().getField(0).getName());
    assertEquals("echo_rows(key)", table.getHeader().getField(1).getName());
    assertEquals("key", table.getHeader().getField(2).getName());
    assertEquals(Arrays.asList(ROW_KEY, VALUE, VALUE, VALUE), table.getHeader().getColumnRoles());
  }

  @Test
  public void keylessUdsfOutputDoesNotInheritTheSampleKeyOrPromoteAnAlias() throws Exception {
    KeyScope scope = new KeyScope(new KeyQuery.Execution(null), null, INPUT);
    SqlParser.FunctionContext fn = parser("echo_rows(KEY)").function();
    MappingFunction keyless =
        new EchoRows() {
          @Override
          public Table transform(Table table, FunctionParams params) {
            Header header = new Header(Collections.singletonList(new Field("result", LONG)));
            return new Table(new Row(header, table.getRow(0).getValues()));
          }
        };
    KeyFunctions.Call call =
        new KeyFunctions.Call(scope, fn, KeyFunctions.arguments(scope, fn), keyless);
    Frame sample = new Frame(new Object[] {42L, 7L, 9L}, null);
    Table result = KeyMapping.udsf(call, Collections.singletonList(sample), null, "key");
    assertFalse(result.getHeader().hasKey());
    assertEquals(Collections.singletonList(VALUE), result.getHeader().getColumnRoles());
    assertEquals(new Field("key", LONG), result.getHeader().getField(0));
    assertEquals(7L, result.getRow(0).getValue(0));
  }

  /** Check the Python transport layout without initializing an interpreter or a registry. */
  private static class EchoRows implements MappingFunction {
    public FunctionType getFunctionType() {
      return FunctionType.UDF;
    }

    public MappingType getMappingType() {
      return MappingType.Mapping;
    }

    public String getIdentifier() {
      return "echo_rows";
    }

    public Table transform(Table table, FunctionParams params) {
      List<List<Object>> data = DataUtils.dataFromTable(table, params.getPaths());
      assertEquals(Arrays.asList(1L, 1L, 42L, 42L), data.get(2));
      assertEquals(Collections.singletonList(7L), params.getArgs());
      assertEquals(Collections.singletonMap("n", 3L), params.getKwargs());
      assertEquals("key", data.get(0).get(0));
      assertFalse(params.getPaths().contains("key"));
      List<Field> fields = new ArrayList<>();
      for (String name : params.getPaths()) {
        fields.add(new Field(fields.size() == 2 ? name : "echo_rows(" + name + ")", LONG));
      }
      return new Table(new Row(new Header(Field.KEY, fields), 101L, table.getRow(0).getValues()));
    }
  }
}
