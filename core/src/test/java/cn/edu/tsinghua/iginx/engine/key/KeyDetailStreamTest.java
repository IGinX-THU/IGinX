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

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MAX_VAL;
import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MIN_VAL;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.ROW_KEY;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.VALUE;
import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.SqlControl;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.sql.SqlLexer;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.junit.Test;

public class KeyDetailStreamTest {
  private static final KeyRange FULL = new KeyRange(KEY_MIN_VAL, KEY_MAX_VAL);
  private static final Header SCHEMA =
      new Header(
          Field.KEY,
          Arrays.asList(new Field("a.key", DataType.LONG), new Field("a.x", DataType.LONG)));

  private static class Source implements RowStream {
    final Object[][] data = {{null, null}, {1L, 20L}, {3L, null}, {2L, 40L}, {2L, 50L}};
    Header schema = SCHEMA;
    int probes;
    int reads;
    int closes;

    @Override
    public Header getHeader() {
      return schema;
    }

    @Override
    public boolean hasNext() {
      assertEquals(0, closes);
      probes++;
      return reads < data.length;
    }

    @Override
    public Row next() throws PhysicalException {
      int index = reads++;
      return new Row(schema, index + 1L, data[index]);
    }

    @Override
    public void close() throws PhysicalException {
      closes++;
    }
  }

  // Deliberately ignore the routing hint: the stream must still evaluate the entire predicate.
  private static class Scan implements KeyQuery.Scan {
    final List<KeyRange> ranges = new ArrayList<>();
    final Source[] sources;
    TagFilter tags;

    Scan(Source... sources) {
      this.sources = sources;
    }

    public RowStream open(String path, TagFilter tags) {
      throw new AssertionError("Expected the ranged scan");
    }

    @Override
    public RowStream open(String path, TagFilter tags, long start, long end) {
      assertEquals("a", path);
      this.tags = tags;
      ranges.add(new KeyRange(start, end));
      return sources[ranges.size() - 1];
    }
  }

  private static RowStream open(String sql, Scan scan) throws PhysicalException {
    SqlLexer lexer = new SqlLexer(CharStreams.fromString(sql + ";"));
    SqlParser parser = new SqlParser(new CommonTokenStream(lexer));
    SqlParser.SelectStatementContext statement =
        (SqlParser.SelectStatementContext) parser.sqlStatement().statement();
    assertEquals(sql, 0, parser.getNumberOfSyntaxErrors());
    return KeyDetailStream.open(
        new KeyQuery.Execution(scan),
        scan,
        statement.queryClause().select(),
        statement.orderByClause(),
        statement.limitClause());
  }

  @Test
  public void filtersBeforeSparsePaginationAndNeverProbesPastLimit() throws Exception {
    Source source = new Source();
    Scan scan = new Scan(source);
    try (RowStream rows = open("SELECT x,KEY,x,KEY FROM a WHERE KEY<=5 LIMIT 1 OFFSET 1", scan)) {
      Header header = rows.getHeader();
      assertEquals(Arrays.asList(VALUE, ROW_KEY, VALUE, ROW_KEY), header.getColumnRoles());
      assertFalse(header.isRetainAllNullRows());
      assertEquals(0, source.probes);
      assertTrue(rows.hasNext());
      assertTrue(rows.hasNext());
      assertEquals(4, source.reads);
      Row row = rows.next();
      assertSame(header, row.getHeader());
      assertEquals(4L, row.getKey());
      assertArrayEquals(new Object[] {40L, 40L}, row.getValues());
      assertFalse(rows.hasNext());
      assertThrows(PhysicalException.class, rows::next);
      assertEquals(4, source.probes);
      assertEquals(1, source.closes);
    }
    assertEquals(1, source.closes);
  }

  @Test
  public void bindsQuotedColumnsWildcardsAndAliasesByPosition() throws Exception {
    Source source = new Source();
    source.schema =
        new Header(
            Field.KEY,
            Arrays.asList(new Field("a.t.key", DataType.LONG), new Field("a.t.x", DataType.LONG)));
    Scan scan = new Scan(source);
    try (RowStream rows =
        open(
            "SELECT t.`key`,KEY,t.*,KeY,t.key AS `KEY` FROM a AS t"
                + " WHERE 2 < (KEY) AND (KEY<=4 AND t.key=2) WITHOUT TAG",
            scan)) {
      assertNotNull(scan.tags);
      assertEquals(Collections.singletonList(FULL), scan.ranges);
      assertEquals(
          Arrays.asList(VALUE, ROW_KEY, VALUE, VALUE, ROW_KEY, VALUE),
          rows.getHeader().getColumnRoles());
      assertEquals("t.t.key", rows.getHeader().getField(0).getName());
      assertEquals("t.t.x", rows.getHeader().getField(2).getName());
      assertEquals("t.KEY", rows.getHeader().getField(3).getName());
      Row row = rows.next();
      assertEquals(4L, row.getKey());
      assertArrayEquals(new Object[] {2L, 2L, 40L, 2L}, row.getValues());
      assertFalse(rows.hasNext());
      assertEquals(1, scan.sources[0].closes);
    }
  }

  @Test
  public void retainsKeyOnlyAndComputedRowsButDoesNotInventAnImplicitKeyForAliases()
      throws Exception {
    try (RowStream rows = open("SELECT KEY,KEY FROM a", new Scan(new Source()))) {
      assertTrue(rows.getHeader().isRetainAllNullRows());
      assertEquals(Arrays.asList(ROW_KEY, ROW_KEY), rows.getHeader().getColumnRoles());
      for (long key = 1; key <= 5; key++) {
        Row row = rows.next();
        assertEquals(key, row.getKey());
        assertEquals(0, row.getValues().length);
      }
      assertFalse(rows.hasNext());
    }
    try (RowStream rows = open("SELECT KEY AS k,x FROM a", new Scan(new Source()))) {
      assertFalse(rows.getHeader().hasKey());
      assertArrayEquals(new Object[] {1L, null}, rows.next().getValues());
    }
    try (RowStream rows = open("SELECT KEY,x+1 AS k FROM a", new Scan(new Source()))) {
      assertTrue(rows.getHeader().isRetainAllNullRows());
      assertNull(rows.next().getValue(0));
    }
  }

  @Test
  public void partialNegativeShardCannotHideAnOrdinaryColumn() throws Exception {
    Source partial = new Source();
    partial.schema =
        new Header(Field.KEY, Collections.singletonList(new Field("a.key", DataType.LONG)));
    Scan scan = new Scan(partial, new Source());
    try (RowStream rows = open("SELECT KEY,x FROM a WHERE KEY<0", scan)) {
      assertEquals(Arrays.asList(new KeyRange(KEY_MIN_VAL, 0), FULL), scan.ranges);
      assertEquals(1, partial.closes);
      assertEquals(0, partial.probes);
      assertEquals("a.x", rows.getHeader().getField(0).getName());
      assertFalse(rows.hasNext());
    }
  }

  @Test
  public void rangeProbeNeedsTheNestedColumnEvenWhenTheShallowColumnExists() throws Exception {
    Source partial = new Source();
    Source complete = new Source();
    complete.schema =
        new Header(
            Field.KEY,
            Arrays.asList(new Field("a.key", DataType.LONG), new Field("a.a.key", DataType.LONG)));
    Scan scan = new Scan(partial, complete);
    try (RowStream rows =
        open("SELECT a.key,`key`,a.`key` FROM a WHERE KEY=2 AND a.key=20 WITHOUT TAG", scan)) {
      assertEquals(Arrays.asList(new KeyRange(2, 3), FULL), scan.ranges);
      assertEquals(0, partial.probes);
      assertEquals(1, partial.closes);
      assertEquals("a.a.key", rows.getHeader().getField(0).getName());
      assertEquals("a.key", rows.getHeader().getField(1).getName());
      assertArrayEquals(new Object[] {20L, 1L, 20L}, rows.next().getValues());
      assertFalse(rows.hasNext());
    }
  }

  @Test
  public void nestedColumnExpandsAllTagInstancesBeforeFiltering() throws Exception {
    Field second = new Field("a.a.key", DataType.LONG, Collections.singletonMap("site", "B"));
    for (Field first :
        Arrays.asList(
            new Field("a.a.key", DataType.LONG),
            new Field("a.a.key", DataType.LONG, Collections.singletonMap("site", "A")))) {
      Source complete = new Source();
      complete.schema = new Header(Field.KEY, Arrays.asList(first, second));
      complete.data[1][1] = null;
      Scan scan = new Scan(complete);
      try (RowStream rows = open("SELECT a.key FROM a WHERE KEY=2", scan)) {
        assertEquals(Collections.singletonList(FULL), scan.ranges);
        assertEquals(complete.schema.getFields(), rows.getHeader().getFields());
        Row row = rows.next();
        assertEquals(2L, row.getKey());
        assertArrayEquals(new Object[] {1L, null}, row.getValues());
        assertFalse(rows.hasNext());
      }
    }
  }

  @Test
  public void withoutTagKeepsTheRangeWhenTheNestedPathExists() throws Exception {
    Source source = new Source();
    source.schema =
        new Header(
            Field.KEY,
            Arrays.asList(new Field("a.key", DataType.LONG), new Field("a.a.key", DataType.LONG)));
    Scan scan = new Scan(source);
    try (RowStream rows = open("SELECT a.`key` FROM a WHERE KEY=2 WITHOUT TAG", scan)) {
      assertEquals(Collections.singletonList(new KeyRange(2, 3)), scan.ranges);
      assertArrayEquals(new Object[] {20L}, rows.next().getValues());
      assertFalse(rows.hasNext());
    }
  }

  @Test
  public void onlyPrunesProvenIntegerConjunctsWithoutRoundingOrWrapping() throws Exception {
    checkRange("KEY=9007199254740993", new KeyRange(9007199254740993L, 9007199254740994L));
    checkRange("KEY=-1", new KeyRange(-1, 0));
    checkRange("KEY<0", new KeyRange(KEY_MIN_VAL, 0));
    checkRange("KEY>=-1 AND KEY<1", new KeyRange(-1, 1));
    checkRange("KEY=-9223372036854775807", new KeyRange(KEY_MIN_VAL, KEY_MIN_VAL + 1));
    checkRange("KEY=9223372036854775806", new KeyRange(KEY_MAX_VAL - 1, KEY_MAX_VAL));
    checkRange("KEY>-3 AND KEY<9223372036854775807", new KeyRange(-2, KEY_MAX_VAL));
    checkRange("KEY<=9223372036854775807", FULL);
    checkRange("KEY>=1 AND (KEY<3 OR `key`=4)", new KeyRange(1, KEY_MAX_VAL));
    checkRange("KEY=1 OR x=20", FULL);
    checkRange("NOT (KEY>2)", FULL);
    checkRange("`key`=2", FULL);
    checkRange("a.key=2", FULL);
    checkRange("a.`key`=2", FULL);
    checkRange("KEY+1=2", FULL);
    checkRange("KEY<2.5", FULL);
  }

  private static void checkRange(String where, KeyRange expected) throws Exception {
    Source source = new Source();
    source.schema =
        new Header(
            Field.KEY,
            Arrays.asList(
                new Field("a.key", DataType.LONG),
                new Field("a.x", DataType.LONG),
                new Field("a.a.key", DataType.LONG)));
    Scan scan = new Scan(source);
    try (RowStream rows = open("SELECT KEY FROM a WHERE " + where, scan)) {
      assertNotNull(rows);
      assertEquals(where, Collections.singletonList(expected), scan.ranges);
      assertEquals(0, source.probes);
    }
    assertEquals(1, source.closes);
  }

  @Test
  public void bindsRealSchemaWithoutReadingRowsForEmptyPages() throws Exception {
    for (String tail :
        Arrays.asList(
            "WHERE KEY>5 AND KEY<=5", "WHERE KEY>9223372036854775807", "LIMIT 0 OFFSET 4")) {
      Source source = new Source();
      Scan scan = new Scan(source);
      try (RowStream rows = open("SELECT *,KEY FROM a " + tail, scan)) {
        assertEquals(Collections.singletonList(FULL), scan.ranges);
        assertEquals(SCHEMA.getFields(), rows.getHeader().getFields());
        assertFalse(rows.hasNext());
        assertEquals(0, source.probes);
      }
      assertEquals(1, source.closes);
    }
    Source missing = new Source();
    missing.schema = Header.EMPTY_HEADER;
    Source full = new Source();
    Scan scan = new Scan(missing, full);
    try (RowStream rows = open("SELECT KEY,x FROM a WHERE KEY=8", scan)) {
      assertEquals(Arrays.asList(new KeyRange(8, 9), FULL), scan.ranges);
      assertEquals(1, missing.closes);
      assertEquals(0, missing.probes);
      assertEquals(0, full.probes);
      assertEquals("a.x", rows.getHeader().getField(0).getName());
      assertFalse(rows.hasNext());
    }
    Source absent = new Source();
    absent.schema = Header.EMPTY_HEADER_WITH_KEY;
    absent.reads = absent.data.length;
    try (RowStream rows = open("SELECT KEY,x,`key` FROM a", new Scan(absent))) {
      assertTrue(rows.getHeader().hasKey());
      assertEquals(0, rows.getHeader().getFieldSize());
      assertFalse(rows.hasNext());
    }
    assertEquals(1, absent.closes);
    // A missing projected path is not an explicit request to enumerate the source keys.
    for (String missingColumn : Arrays.asList("unknown_col", "a.key", "a.`key`", "a.KEY")) {
      Source known = new Source();
      try (RowStream rows = open("SELECT " + missingColumn + " FROM a", new Scan(known))) {
        assertEquals(Collections.singletonList(ROW_KEY), rows.getHeader().getColumnRoles());
        assertEquals(0, rows.getHeader().getFieldSize());
        assertFalse(rows.hasNext());
      }
      assertEquals(0, known.probes);
      assertEquals(1, known.closes);
    }
    assertThrows(
        SQLParserException.class,
        () -> open("SELECT KEY FROM a WHERE a.key=1 LIMIT 0", new Scan(new Source())));
  }

  @Test
  public void invalidLimitAndMissingPhysicalKeyCloseTheScan() throws Exception {
    Source source = new Source();
    assertThrows(
        SQLParserException.class,
        () -> open("SELECT KEY FROM a LIMIT 9223372036854775808", new Scan(source)));
    assertEquals(0, source.probes);
    assertEquals(1, source.closes);

    Source keyless = new Source();
    keyless.schema = new Header(SCHEMA.getFields());
    try (RowStream rows = open("SELECT KEY FROM a", new Scan(keyless))) {
      PhysicalException failure = assertThrows(PhysicalException.class, rows::hasNext);
      assertTrue(failure.getMessage().contains("No row key is available"));
      assertEquals(1, keyless.closes);
    }
  }

  @Test
  public void unsupportedQueriesDeclineBeforeOpeningAnySource() throws Exception {
    for (String sql :
        Arrays.asList(
            "SELECT KEY",
            "SELECT KEY FROM a ORDER BY KEY",
            "SELECT DISTINCT KEY FROM a",
            "SELECT x AS KEY FROM a",
            "SELECT KEY,sequence() FROM a",
            "SELECT KEY FROM a GROUP BY KEY",
            "SELECT KEY FROM a JOIN b USING KEY",
            "SELECT KEY FROM (SELECT KEY FROM a) AS t",
            "SELECT KEY,(SELECT x FROM a) FROM a",
            "SELECT KEY FROM a WHERE KEY IN (SELECT x FROM a)",
            "SELECT MAX(KEY) FROM a",
            "SELECT KEY FROM a WHERE f(x) IN (1)")) {
      Scan scan = new Scan();
      assertNull(sql, open(sql, scan));
      assertTrue(scan.ranges.isEmpty());
    }
  }

  @Test
  public void cancellationAlsoInvalidatesBufferedRows() throws Exception {
    Source source = new Source();
    SqlControl control = new SqlControl();
    try (SqlControl.Scope ignored = control.enter();
        RowStream rows = open("SELECT KEY FROM a", new Scan(source))) {
      assertTrue(rows.hasNext());
      control.cancel("cancelled");
      assertEquals("cancelled", assertThrows(PhysicalException.class, rows::next).getMessage());
      assertEquals(1, source.closes);
    } finally {
      control.finish();
    }
    assertEquals(1, source.reads);
    assertEquals(1, source.closes);
  }

  @Test
  public void preservesReadFailureWhenCloseAlsoFails() throws Exception {
    PhysicalException read = new PhysicalException("read");
    PhysicalException close = new PhysicalException("close");
    Source source =
        new Source() {
          @Override
          public Row next() throws PhysicalException {
            throw read;
          }

          @Override
          public void close() throws PhysicalException {
            super.close();
            throw close;
          }
        };
    try (RowStream rows = open("SELECT KEY FROM a", new Scan(source))) {
      assertSame(read, assertThrows(PhysicalException.class, rows::hasNext));
      assertArrayEquals(new Throwable[] {close}, read.getSuppressed());
    }
    assertEquals(1, source.closes);
  }
}
