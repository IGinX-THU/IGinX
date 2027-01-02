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
package cn.edu.tsinghua.iginx.engine.shared.function.udf;

import static cn.edu.tsinghua.iginx.thrift.DataType.LONG;
import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.function.udf.utils.DataUtils;
import cn.edu.tsinghua.iginx.engine.shared.function.udf.utils.RowUtils;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

public class PythonKeyBridgeTest {

  @Test
  public void droppingTheReservedSlotDoesNotPromoteItsNeighbour() {
    List<String> paths = Arrays.asList("key", "`key`", "KEY", "a.key");
    Header header =
        new Header(
            Field.KEY,
            paths.stream().map(name -> new Field(name, LONG)).collect(Collectors.toList()));
    Row source = new Row(header, 101L, new Object[] {42L, 43L, 44L, 45L});
    List<List<Object>> data = DataUtils.dataFromRow(source, paths);
    assertEquals(Arrays.asList("key", "`key`", "``key``", "KEY", "a.key"), data.get(0));
    assertEquals(source, RowUtils.readRow(data, "echo", null));
    assertEquals(source, RowUtils.readTable(data, "echo").getRow(0));

    List<List<Object>> values =
        data.stream().map(row -> row.subList(1, row.size())).collect(Collectors.toList());
    Row aggregate = RowUtils.readRow(values, "echo", null);
    assertFalse(aggregate.getHeader().hasKey());
    assertEquals(header.getFields(), aggregate.getHeader().getFields());
    assertArrayEquals(source.getValues(), aggregate.getValues());
    assertEquals(source, RowUtils.readRow(values, "echo", source));
    assertEquals(aggregate, RowUtils.readTable(values, "echo").getRow(0));
  }

  @Test
  public void keylessEchoPreservesTheFirstArgumentEvenForAnEmptyResult() {
    Header header = new Header(Collections.singletonList(new Field("key", LONG)));
    Row source = new Row(header, new Object[] {5L});
    List<List<Object>> data =
        DataUtils.dataFromTable(new Table(source), Collections.singletonList("key"));
    assertNull(data.get(2).get(0));
    assertEquals(source, RowUtils.readTable(data, "echo").getRow(0));
    assertEquals(header, RowUtils.readTable(data.subList(0, 2), "echo").getHeader());
  }

  @Test
  public void onlyTheLeadingTypedTokenIsReserved() {
    List<List<Object>> result =
        Arrays.asList(
            Arrays.asList("key", "key"), Arrays.asList("DOUBLE", "LONG"), Arrays.asList(1.5, 9L));
    Row row = RowUtils.readRow(result, "echo", null);
    assertFalse(row.getHeader().hasKey());
    assertArrayEquals(new Object[] {1.5, 9L}, row.getValues());
  }
}
