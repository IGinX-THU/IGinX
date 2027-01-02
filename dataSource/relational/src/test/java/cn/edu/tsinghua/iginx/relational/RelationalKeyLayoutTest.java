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
package cn.edu.tsinghua.iginx.relational;

import static cn.edu.tsinghua.iginx.relational.tools.Constants.KEY_NAME;
import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.logical.utils.KeyRangeSet;
import cn.edu.tsinghua.iginx.engine.physical.storage.domain.DataArea;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.BoolFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.InFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.OrFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.metadata.entity.StorageEngineMeta;
import cn.edu.tsinghua.iginx.relational.meta.JDBCMeta;
import cn.edu.tsinghua.iginx.relational.query.entity.RelationQueryRowStream;
import cn.edu.tsinghua.iginx.thrift.StorageEngineType;
import java.io.InputStream;
import java.lang.reflect.Proxy;
import java.sql.DatabaseMetaData;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Types;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import javax.sql.rowset.CachedRowSet;
import javax.sql.rowset.RowSetMetaDataImpl;
import javax.sql.rowset.RowSetProvider;
import org.junit.jupiter.api.Test;

public class RelationalKeyLayoutTest {
  @Test
  public void nativeFullScanOmitsOnlySyntheticBounds() {
    DataArea full = new DataArea("unit1", KeyInterval.getDefaultKeyInterval());
    assertTrue(((BoolFilter) RelationalStorage.managedScanFilter(full, null)).isTrue());
    Filter explicit = new KeyFilter(Op.GE, -1);
    Filter copy = RelationalStorage.managedScanFilter(full, explicit);
    assertNotSame(explicit, copy);
    assertEquals(explicit, copy);
    DataArea left = new DataArea("unit1", new KeyInterval(Long.MIN_VALUE + 1, 0));
    assertEquals(
        Collections.singletonList(new KeyRange(-1, 0)),
        KeyRangeSet.fromFilter(RelationalStorage.managedScanFilter(left, explicit)).matches());
  }

  @Test
  public void selectRestrictsBothAlternativesToThePhysicalFragment() {
    Filter predicate = new OrFilter(Arrays.asList(new KeyFilter(Op.E, -1), new KeyFilter(Op.E, 0)));
    for (long start : new long[] {-1, 0}) {
      DataArea area = new DataArea("unit1", new KeyInterval(start, start + 1));
      Filter bounded = area.restrict(predicate);
      assertEquals(
          Collections.singletonList(new KeyRange(start, start + 1)),
          KeyRangeSet.fromFilter(bounded).matches());
    }
  }

  @Test
  public void historicalTableExpandsBothOperandsWithoutFoldingKeyNames() {
    List<List<String>> columns = Collections.singletonList(Arrays.asList("t.key", "t.KEY", "t.v"));
    PathFilter single =
        (PathFilter)
            RelationalStorage.expandFilter(
                new PathFilter("*.key", Op.G_AND, "*.KEY"), columns, true);
    assertEquals("t.key", single.getPathA());
    assertEquals("t.KEY", single.getPathB());

    Filter many =
        RelationalStorage.expandFilter(new PathFilter("*.v", Op.G_AND, "t.*"), columns, true);
    List<Filter> terms = ((AndFilter) many).getChildren();
    assertEquals(3, terms.size());
    for (int i = 0; i < terms.size(); i++) {
      PathFilter term = (PathFilter) terms.get(i);
      assertEquals("t.v", term.getPathA());
      assertEquals(columns.get(0).get(i), term.getPathB());
    }
  }

  @Test
  public void conditionsOnMissingColumnsAreFalseInManagedTables() {
    List<List<String>> columns =
        Collections.singletonList(Arrays.asList("t.v", "t.w-k=v1", "t.w-k=v2"));
    Value one = new Value(1);
    for (boolean dummy : new boolean[] {false, true}) {
      for (Filter missing :
          Arrays.asList(
              new ValueFilter("t.x", Op.G, one),
              new InFilter("t.x", InFilter.InOp.IN_OR, Collections.singleton(one)),
              new PathFilter("t.v", Op.G, "t.x"),
              new PathFilter("t.x", Op.G, "t.v"))) {
        Filter result = RelationalStorage.expandFilter(missing, columns, dummy);
        assertEquals(dummy, ((BoolFilter) result).isTrue());
      }
    }
    // a name without tags stands for the columns with any tags
    for (Filter tagged :
        Arrays.asList(
            new ValueFilter("t.w", Op.G, one),
            new InFilter("t.w", InFilter.InOp.IN_OR, Collections.singleton(one)),
            new PathFilter("t.w", Op.G, "t.v"))) {
      Filter result = RelationalStorage.expandFilter(tagged, columns, false);
      assertEquals(2, ((OrFilter) result).getChildren().size());
    }
  }

  @Test
  public void dictionaryNameUsesQuotedTableRulesOnly() {
    assertEquals("igx$column$v1", ColumnMappings.tableName(tableMetadata(true)));
    assertEquals("IGX$COLUMN$V1", ColumnMappings.tableName(tableMetadata(false)));
    assertEquals("IGX$COLUMN$V1", ColumnMappings.tableName(tableMetadata(null)));
  }

  private static DatabaseMetaData tableMetadata(Boolean lowerCase) {
    return (DatabaseMetaData)
        Proxy.newProxyInstance(
            DatabaseMetaData.class.getClassLoader(),
            new Class<?>[] {DatabaseMetaData.class},
            (proxy, method, args) -> {
              assertEquals("storesLowerCaseQuotedIdentifiers", method.getName());
              if (lowerCase == null) {
                throw new SQLFeatureNotSupportedException();
              }
              return lowerCase;
            });
  }

  @Test
  public void readsCaseVariantsAndDuplicateKeyLabelsByOrdinal() throws Exception {
    Properties properties = new Properties();
    try (InputStream in = getClass().getResourceAsStream("/default-meta.properties")) {
      properties.load(in);
    }
    JDBCMeta meta =
        new JDBCMeta(
            new StorageEngineMeta(
                1,
                "localhost",
                0,
                Collections.singletonMap("engine", "postgresql"),
                StorageEngineType.relational,
                1),
            properties);
    String[] labels = {KEY_NAME, "key", "KEY", "KeY", KEY_NAME};
    RowSetMetaDataImpl columns = new RowSetMetaDataImpl();
    columns.setColumnCount(labels.length);
    for (int i = 1; i <= labels.length; i++) {
      columns.setColumnType(i, Types.BIGINT);
      columns.setColumnTypeName(i, "INT8");
      columns.setTableName(i, "a_1");
      columns.setColumnName(i, labels[i - 1]);
      columns.setColumnLabel(i, labels[i - 1]);
    }
    CachedRowSet rs = RowSetProvider.newFactory().createCachedRowSet();
    rs.setMetaData(columns);
    rs.moveToInsertRow();
    for (int i = 1; i <= labels.length; i++) {
      rs.updateLong(i, 10L * i);
    }
    rs.updateLong(1, 0L);
    rs.insertRow();
    rs.updateNull(1);
    rs.insertRow();
    for (long reserved : new long[] {Long.MIN_VALUE, Long.MAX_VALUE}) {
      rs.updateLong(1, reserved);
      rs.insertRow();
    }
    rs.moveToCurrentRow();
    rs.beforeFirst();
    try (RelationQueryRowStream rows =
        new RelationQueryRowStream(
            Collections.singletonList("unit1"),
            Collections.singletonList(rs),
            false,
            new BoolFilter(true),
            null,
            Collections.emptyList(),
            meta)) {
      Row row = rows.next();
      assertEquals(0L, row.getKey());
      assertArrayEquals(new Object[] {20L, 30L, 40L, 50L}, row.getValues());
      for (int i = 1; i < labels.length; i++) {
        assertEquals("a." + labels[i], row.getHeader().getFields().get(i - 1).getName());
      }
      assertFalse(rows.hasNext());
    }
  }
}
