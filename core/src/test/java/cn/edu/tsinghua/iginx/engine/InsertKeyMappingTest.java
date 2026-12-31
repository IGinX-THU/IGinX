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

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.shared.data.write.ColumnDataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawDataType;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RowDataView;
import cn.edu.tsinghua.iginx.engine.shared.exception.StatementExecutionException;
import cn.edu.tsinghua.iginx.engine.shared.file.read.CsvInsertReader;
import cn.edu.tsinghua.iginx.sql.IginXSqlVisitor;
import cn.edu.tsinghua.iginx.sql.SQLParseError;
import cn.edu.tsinghua.iginx.sql.SqlLexer;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.statement.InsertFromCsvStatement;
import cn.edu.tsinghua.iginx.sql.statement.InsertFromSelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.InsertStatement;
import cn.edu.tsinghua.iginx.sql.statement.Statement;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.Bitmap;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.misc.ParseCancellationException;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.junit.jupiter.api.Test;

public class InsertKeyMappingTest {
  private static Statement parse(String sql) {
    SqlLexer lexer = new SqlLexer(CharStreams.fromString(sql));
    SqlParser parser = new SqlParser(new CommonTokenStream(lexer));
    parser.removeErrorListeners();
    parser.addErrorListener(SQLParseError.INSTANCE);
    return new IginXSqlVisitor().visit(parser.sqlStatement());
  }

  private static List<CSVRecord> csv(String data) throws IOException {
    try (CSVParser parser = CSVParser.parse(data, CSVFormat.DEFAULT)) {
      return parser.getRecords();
    }
  }

  private static InsertStatement target() {
    InsertStatement target = new InsertStatement(RawDataType.NonAlignedRow);
    target.setPrefixPath("dst");
    return target;
  }

  @Test
  public void rpcOrderingPermutesCompactedValuesWithKeysColumnsAndTags() {
    for (RawDataType type :
        Arrays.asList(
            RawDataType.Row,
            RawDataType.NonAlignedRow,
            RawDataType.Column,
            RawDataType.NonAlignedColumn)) {
      boolean row = type == RawDataType.Row || type == RawDataType.NonAlignedRow;
      // Input columns z,a; key 4 -> (40,41), key -1 -> (null,11).
      InsertStatement insert =
          new InsertStatement(
              type,
              Arrays.asList("z", "a"),
              Arrays.asList(4L, -1L),
              row ? new Object[][] {{40L, 41}, {11}} : new Object[][] {{40L}, {41, 11}},
              Arrays.asList(DataType.LONG, DataType.INTEGER),
              Arrays.asList(
                  new Bitmap(2, new byte[] {(byte) (row ? 3 : 1)}),
                  new Bitmap(2, new byte[] {(byte) (row ? 2 : 3)})),
              Arrays.asList(null, Collections.singletonMap("host", "a")));
      insert.normalizeRpcOrder();
      assertEquals(Arrays.asList("a", "z"), insert.getPaths());
      assertEquals(Arrays.asList(-1L, 4L), insert.getKeys());
      assertEquals(Arrays.asList(DataType.INTEGER, DataType.LONG), insert.getTypes());
      assertEquals("a", insert.getTagsList().get(0).get("host"));
      assertArrayEquals(
          row ? new Object[] {11} : new Object[] {11, 41}, (Object[]) insert.getValues()[0]);
      assertArrayEquals(
          row ? new Object[] {41, 40L} : new Object[] {40L}, (Object[]) insert.getValues()[1]);
      assertFalse(insert.getBitmaps().get(row ? 0 : 1).get(row ? 1 : 0));
      assertTrue(insert.getBitmaps().get(1).get(1));
    }
  }

  @Test
  public void literalColumnsKeepCaseTagsAndCompactedValues() {
    for (String key : Arrays.asList("key", "keY", "kEy", "kEY", "Key", "KeY", "KEy", "KEY")) {
      InsertStatement insert =
          (InsertStatement)
              parse(
                  "INSERT INTO dst.key("
                      + key
                      + ",`key`, `KEY`[host=a], `KeY`, `KEY`[host=b], key.x)"
                      + " VALUES (4,40,41,NULL,42,43),(1,NULL,11,12,13,14);");
      assertEquals(Arrays.asList(1L, 4L), insert.getKeys());
      assertEquals(
          Arrays.asList(
              "dst.key.KEY", "dst.key.KEY", "dst.key.KeY", "dst.key.key", "dst.key.key.x"),
          insert.getPaths());
      assertEquals("a", insert.getTagsList().get(0).get("host"));
      assertEquals("b", insert.getTagsList().get(1).get("host"));
      ColumnDataView view = new ColumnDataView(insert.getRawData(), 0, 5, 1, 2);
      assertEquals(41L, view.getValue(0, 0));
      assertEquals(42L, view.getValue(1, 0));
      assertFalse(view.getBitmapView(2).get(0));
      assertTrue(view.getBitmapView(3).get(0));
      assertEquals(40L, view.getValue(3, 0));
      InsertStatement qualified =
          (InsertStatement) parse("INSERT INTO dst(KEY, part." + key + ") VALUES (-1,2);");
      assertEquals(Collections.singletonList("dst.part." + key), qualified.getPaths());
      assertThrows(
          SQLParserException.class, () -> parse("INSERT INTO dst(KEY," + key + ") VALUES (1,2);"));
    }
  }

  @Test
  public void signedLiteralKeysKeepExactValuesAndColumnAlignment() {
    InsertStatement insert =
        (InsertStatement)
            parse(
                "INSERT INTO dst(KEY,part.key) VALUES (0,30),(-1,10),(-2,20),"
                    + "(9223372036854775806,9223372036854775807),"
                    + "(-9223372036854775807,-9223372036854775808),(-9007199254740993,1);");
    assertEquals(
        Arrays.asList(Long.MIN_VALUE + 1, -9007199254740993L, -2L, -1L, 0L, Long.MAX_VALUE - 1),
        insert.getKeys());
    assertArrayEquals(
        new Object[] {Long.MIN_VALUE, 1L, 20L, 10L, 30L, Long.MAX_VALUE},
        (Object[]) insert.getValues()[0]);
    for (String key :
        Arrays.asList(
            "-INF",
            "INF",
            "-9223372036854775809",
            "-9223372036854775808",
            "9223372036854775807",
            "9223372036854775808")) {
      assertThrows(
          SQLParserException.class,
          () -> parse("INSERT INTO dst(KEY,v) VALUES (" + key + ",1);"),
          key);
    }
  }

  @Test
  public void signedOffsetsValidateInputsAndOutputsBeforeRouting() throws Exception {
    String query = "INSERT INTO dst(KEY,v) VALUES (SELECT KEY,v FROM src) TIME_OFFSET = ";
    assertEquals(-2L, ((InsertFromSelectStatement) parse(query + "-2;")).getKeyOffset());
    assertThrows(SQLParserException.class, () -> parse(query + "-9223372036854775809;"));
    String load = "LOAD DATA FROM INFILE 'a.csv' AS CSV INTO dst(KEY,part.key) AT ";
    InsertFromCsvStatement csvLoad = (InsertFromCsvStatement) parse(load + "-1;");
    assertEquals(-1L, csvLoad.getKeyBase());
    assertThrows(SQLParserException.class, () -> parse(load + "9223372036854775808;"));
    InsertStatement target = csvLoad.getSubInsertStatement();
    assertEquals(Collections.singletonList("dst.part.key"), target.getPaths());
    CsvInsertReader reader = new CsvInsertReader(target, null, null);
    reader.loadBatch(csv("1,30\n-1,20\n0,10"), 0, csvLoad.getKeyBase());
    assertEquals(Arrays.asList(-2L, -1L, 0L), target.getKeys());
    assertEquals("key -2 at CSV line: 2", target.describeKey(0));
    assertEquals("key 0 at CSV line: 1", target.describeKey(2));
    assertArrayEquals(new Object[] {20}, (Object[]) target.getValues()[0]);
    StatementExecutionException error =
        assertThrows(
            StatementExecutionException.class,
            () -> reader.loadBatch(csv("2,4\n-9223372036854775807,5"), 3, -1));
    assertTrue(error.getMessage().contains("line: 2"), error.getMessage());
    assertEquals(Arrays.asList(-2L, -1L, 0L), target.getKeys());
    List<CSVRecord> records = csv("1,30\n-1,20\n0,10\n2,4\n-9223372036854775807,5");
    String failure =
        CsvInsertReader.batchFailure(records.subList(3, 5), 3, "InfluxDB cannot store key");
    assertTrue(failure.contains("CSV batch lines 4-5"), failure);
    assertTrue(failure.contains("InfluxDB cannot store key"), failure);
    assertTrue(failure.contains("Previously committed rows: 3"), failure);
  }

  @Test
  public void invalidTargetsAndMalformedRowsAreRejected() {
    assertThrows(
        ParseCancellationException.class, () -> parse("INSERT INTO dst(`KEY`,v) VALUES (1,2);"));
    assertThrows(
        ParseCancellationException.class,
        () -> parse("LOAD DATA FROM INFILE 'a.csv' AS CSV INTO dst(`key`,v);"));
    assertThrows(
        SQLParserException.class,
        () -> parse("LOAD DATA FROM INFILE 'a.csv' AS CSV INTO dst(key,KeY);"));
    assertThrows(
        SQLParserException.class, () -> parse("INSERT INTO dst(KEY,v,`v`) VALUES (1,2,3);"));
    assertThrows(
        SQLParserException.class,
        () -> parse("INSERT INTO dst(KEY,part.key,part.`key`) VALUES (1,2,3);"));
    assertThrows(
        SQLParserException.class, () -> parse("INSERT INTO dst(KEY,v) VALUES (1,2),(2,3,4);"));
    assertThrows(SQLParserException.class, () -> parse("INSERT INTO dst(KEY,v,w) VALUES (1,2);"));
    assertThrows(
        SQLParserException.class,
        () -> parse("INSERT INTO dst(KEY,v) VALUES (9223372036854775807,2);"));
  }

  @Test
  public void shortRowsArePaddedWithNull() {
    InsertStatement insert =
        (InsertStatement) parse("INSERT INTO dst(KEY,v,w) VALUES (1,2,3),(2,4),(3,5,6);");
    assertEquals(Arrays.asList("dst.v", "dst.w"), insert.getPaths());
    boolean[][] expected = {{true, true, true}, {true, false, true}};
    for (int column = 0; column < 2; column++) {
      for (int row = 0; row < 3; row++) {
        assertEquals(expected[column][row], insert.getBitmaps().get(column).get(row));
      }
    }
  }

  @Test
  public void theColumnNamedBySetKeyIsStoredAsWell() throws Exception {
    CSVRecord header = csv("ID,v").get(0);
    InsertStatement insert = target();
    new CsvInsertReader(insert, header, "id").loadBatch(csv("3,8\n1,9"), 0, 0);
    assertEquals(Arrays.asList(1L, 3L), insert.getKeys());
    assertEquals(Arrays.asList("dst.ID", "dst.v"), insert.getPaths());
    assertArrayEquals(new Object[] {1, 9}, (Object[]) insert.getValues()[0]);

    InsertStatement exact = target();
    new CsvInsertReader(exact, csv("ID,id").get(0), "id").loadBatch(csv("3,8"), 0, 0);
    assertEquals(Collections.singletonList(8L), exact.getKeys());
  }

  @Test
  public void csvUsesRawNamesBeforeDecodingAndNormalization() throws Exception {
    InsertStatement target = target();
    List<CSVRecord> input = csv("`keY`,\"KeY\",`KEY`\n3,1,8\n,2,30\n");
    CsvInsertReader reader = new CsvInsertReader(target, input.get(0), null);
    reader.loadBatch(input.subList(1, 3), 0, 10);
    assertEquals(Arrays.asList("dst.KEY", "dst.keY"), target.getPaths());
    assertEquals(Arrays.asList(11L, 12L), target.getKeys());
    assertArrayEquals(new Object[] {8, 3}, (Object[]) target.getValues()[0]);
    assertArrayEquals(new Object[] {30}, (Object[]) target.getValues()[1]);
    assertFalse(target.getBitmaps().get(1).get(1));

    CSVRecord header = csv("keY,KeY,KEY").get(0);
    InsertStatement first = target();
    new CsvInsertReader(first, header, null).loadBatch(csv("3,1,8"), 0, 0);
    assertEquals(Collections.singletonList(3L), first.getKeys());
    assertEquals(Arrays.asList("dst.KEY", "dst.KeY"), first.getPaths());
    assertArrayEquals(new Object[] {8, 1}, (Object[]) first.getValues()[0]);
    InsertStatement named = target();
    new CsvInsertReader(named, header, "keY").loadBatch(csv("3,1,8"), 0, 0);
    assertEquals(Collections.singletonList(3L), named.getKeys());
    assertEquals(Arrays.asList("dst.KEY", "dst.KeY"), named.getPaths());
    assertArrayEquals(new Object[] {8, 1}, (Object[]) named.getValues()[0]);
    assertThrows(
        StatementExecutionException.class, () -> new CsvInsertReader(target(), header, "id"));
    for (String invalid :
        Arrays.asList("KEY", "x,`x`", "x-y,x y", "key,key,key", "key,KEY,`KEY`")) {
      assertThrows(
          StatementExecutionException.class,
          () -> new CsvInsertReader(target(), csv(invalid).get(0), null));
    }
  }

  @Test
  public void csvBatchesPreserveNullsAndFieldPositions() throws Exception {
    InsertStatement target = target();
    CsvInsertReader reader = new CsvInsertReader(target, csv("y,key,x").get(0), null);
    List<CSVRecord> data = csv("40,4,10\nNULL,7,10\n,1,20\n20,2,10");
    reader.loadBatch(data, 0, 0);
    assertEquals(Arrays.asList(1L, 2L, 4L, 7L), target.getKeys());
    RowDataView y = new RowDataView(target.getRawData(), 1, 2, 0, 4);
    assertFalse(y.getBitmapView(0).get(0));
    assertEquals(20, y.getValue(1, 0));
    assertEquals(40, y.getValue(2, 0));
    assertFalse(y.getBitmapView(3).get(0));
    reader.loadBatch(data.subList(0, 3), 0, 0);
    assertEquals(Arrays.asList(1L, 4L, 7L), target.getKeys());
    assertArrayEquals(new Object[] {20}, (Object[]) target.getValues()[0]);
    reader.loadBatch(data.subList(3, 4), 3, 0);
    assertEquals(Collections.singletonList(2L), target.getKeys());
    assertArrayEquals(new Object[] {10, 20}, (Object[]) target.getValues()[0]);
  }

  @Test
  public void csvUsesFileOrdinalOrExplicitFirstColumn() throws Exception {
    InsertStatement generated = target();
    generated.setGlobalTags(Collections.singletonMap("machine", "host1"));
    CsvInsertReader reader = new CsvInsertReader(generated, csv("v,`KEY`").get(0), null);
    reader.loadBatch(csv("true,3\nfalse,2"), 0, 9);
    assertEquals(Arrays.asList(9L, 10L), generated.getKeys());
    reader.loadBatch(csv("false,8"), 2, 9);
    assertEquals(Collections.singletonList(11L), generated.getKeys());
    assertEquals(Arrays.asList(DataType.INTEGER, DataType.BOOLEAN), generated.getTypes());
    assertArrayEquals(new Object[] {8, false}, (Object[]) generated.getValues()[0]);
    assertEquals("host1", generated.getRawData().getTagsList().get(1).get("machine"));
    assertEquals(2, generated.getRawData().getTagsList().size());

    InsertFromCsvStatement load =
        (InsertFromCsvStatement)
            parse("LOAD DATA FROM INFILE 'a.csv' AS CSV INTO dst(KeY,z[host=b],`KEY`[host=a]);");
    InsertStatement explicit = load.getSubInsertStatement();
    new CsvInsertReader(explicit, null, null).loadBatch(csv("4,10,8\n4,11,9"), 0, 0);
    assertEquals("a", explicit.getTagsList().get(0).get("host"));
    assertEquals("b", explicit.getTagsList().get(1).get("host"));
    assertArrayEquals(new Object[] {8, 10}, (Object[]) explicit.getValues()[0]);
    assertArrayEquals(new Object[] {9, 11}, (Object[]) explicit.getValues()[1]);
  }

  @Test
  public void queryBatchRejectsDuplicateKeysAndInvalidOffsets() throws Exception {
    InsertStatement insert = target();
    insert.setPath("x");
    insert.setTypes(Collections.singletonList(DataType.LONG));
    insert.setKeys(Arrays.asList(5L, 1L, 5L));
    insert.setValues(new Object[][] {{50L}, {10L}, {51L}});
    assertThrows(
        StatementExecutionException.class, () -> insert.sortRows(insert.sortColumns(), true));
    assertThrows(
        StatementExecutionException.class, () -> InsertStatement.offsetKey(Long.MIN_VALUE, 1));
    assertThrows(
        StatementExecutionException.class, () -> InsertStatement.offsetKey(Long.MAX_VALUE, -1));
    assertThrows(
        StatementExecutionException.class, () -> InsertStatement.offsetKey(Long.MIN_VALUE + 1, -2));
    assertThrows(
        StatementExecutionException.class, () -> InsertStatement.offsetKey(Long.MAX_VALUE - 1, 1));
    assertThrows(
        StatementExecutionException.class, () -> InsertStatement.offsetKey(Long.MAX_VALUE - 1, 2));
    assertEquals(Long.MAX_VALUE - 1, InsertStatement.offsetKey(Long.MAX_VALUE - 2, 1));
  }
}
