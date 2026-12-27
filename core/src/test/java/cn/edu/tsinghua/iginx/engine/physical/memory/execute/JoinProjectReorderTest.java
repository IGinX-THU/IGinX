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
package cn.edu.tsinghua.iginx.engine.physical.memory.execute;

import static cn.edu.tsinghua.iginx.thrift.DataType.LONG;
import static java.util.Collections.singletonList;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream.ProjectLazyStream;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream.ReorderLazyStream;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionParams;
import cn.edu.tsinghua.iginx.engine.shared.function.MappingFunction;
import cn.edu.tsinghua.iginx.engine.shared.function.system.First;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Last;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.Reorder;
import cn.edu.tsinghua.iginx.engine.shared.source.EmptySource;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.Test;

public class JoinProjectReorderTest {

  private final Header header =
      new Header(
          Arrays.asList(
              new Field("a.key", LONG),
              new Field("a.x", LONG),
              new Field("b.key", LONG),
              new Field("b.y", LONG),
              new Field("v", LONG, null, "a.v", false),
              new Field("a.v", LONG, null, null, true),
              new Field("b.v", LONG, null, null, true)));

  private static List<String> names(Header header) {
    return header.getFields().stream().map(Field::getFullName).collect(Collectors.toList());
  }

  @Test
  public void wildcardSortsByOriginalPathAndExcludesHiddenColumns() throws Exception {
    Header projected = header.projectedHeader(Arrays.asList("*", "v", "a.v"), false).getK();
    assertEquals(Arrays.asList("a.key", "a.x", "b.key", "b.y", "v", "a.v"), names(projected));
    Header.ReorderedHeaderWrapped result =
        projected.reorderedHeaderWrapped(singletonList("*"), singletonList(false));
    assertEquals(Arrays.asList("a.key", "v", "a.x", "b.key", "b.y"), names(result.getHeader()));
    assertEquals(Integer.valueOf(4), result.getReorderMap().get(1));
    assertEquals("a.v", result.getHeader().getField(1).getSortKey());
    assertEquals(Arrays.asList(0, 1, 2, 3, 4), header.patternIndexOf("*"));
    assertEquals(Arrays.asList(0, 1, 5), header.patternIndexOf("a.*"));
    assertTrue(header.patternIndexOf("*.v").isEmpty());
    Field tagged = new Field("v", LONG, Collections.singletonMap("id", "1"));
    assertEquals(tagged.getFullName(), tagged.getSortKey());
  }

  @Test
  public void firstAndLastExpandOnlyVisibleJoinColumns() throws Exception {
    Table input = new Table(new Row(header, new Object[] {1L, 100L, 2L, 300L, 10L, 10L, 10L}));
    for (MappingFunction function : Arrays.asList(First.getInstance(), Last.getInstance())) {
      assertPaths(input, function, "*", "a.key", "a.x", "b.key", "b.y", "v");
      assertPaths(input, function, "a.*", "a.key", "a.v", "a.x");
      assertPaths(input, function, "b.v", "b.v");
    }
  }

  private static void assertPaths(
      Table input, MappingFunction function, String pattern, String... expected) throws Exception {
    RowStream result = function.transform(input, new FunctionParams(new BaseExpression(pattern)));
    List<String> paths = new ArrayList<>();
    while (result.hasNext()) {
      paths.add(new String((byte[]) result.next().getValue(0), StandardCharsets.UTF_8));
    }
    Collections.sort(paths);
    assertEquals(function.getIdentifier() + "(" + pattern + ")", Arrays.asList(expected), paths);
  }

  @Test
  public void ordinaryKeyIsNotPromotedAndKeepsItsOwnSortKey() throws Exception {
    Header merged =
        new Header(
            Arrays.asList(
                new Field("ka.key", LONG),
                new Field("ka.v", LONG),
                new Field("key", LONG, null, "ka.key", false),
                new Field("kb.key", LONG)));
    Header result = merged.reorderedHeader(singletonList("*"), singletonList(false));
    assertFalse(result.hasKey());
    assertEquals(Arrays.asList("ka.key", "key", "ka.v", "kb.key"), names(result));

    Header demoted = new Header(Arrays.asList(new Field("key", LONG), new Field("g.z", LONG)));
    result = demoted.reorderedHeader(singletonList("*"), singletonList(false));
    assertFalse(result.hasKey());
    assertEquals(Arrays.asList("g.z", "key"), names(result));
  }

  @Test
  public void projectionRetainsOnlyRequestedSortSlotsUntilReorder() throws Exception {
    List<String> selected = singletonList("v");
    assertEquals(selected, names(header.projectedHeader(selected, false).getK()));
    List<String> withSort = Arrays.asList("v", "a.v");
    Header projected = header.projectedHeader(withSort, false).getK();
    assertEquals(withSort, names(projected));
    assertTrue(projected.getFieldByName("a.v").isHidden());
    assertEquals(selected, names(projected.reorderedHeader(selected, singletonList(false))));

    Project project = new Project(EmptySource.EMPTY_SOURCE, withSort, null);
    project.setRetainAllNullRows(true);
    Row row = new Row(header, new Object[] {null, null, 3L, 400L, 30L, null, 30L});
    ProjectLazyStream stream = new ProjectLazyStream(project, new Table(row));
    assertEquals(projected, stream.getHeader());
    assertArrayEquals(new Object[] {30L, null}, stream.next().getValues());
  }

  @Test
  public void qualifiedWildcardAndExplicitColumnsExposeIndependentSourceValues() throws Exception {
    List<String> selected = Arrays.asList("a.*", "b.v", "v");
    Project project = new Project(EmptySource.EMPTY_SOURCE, selected, null);
    project.setRetainAllNullRows(true);
    Row row = new Row(header, new Object[] {null, null, 3L, 400L, 30L, null, 30L});
    ReorderLazyStream result =
        new ReorderLazyStream(
            new Reorder(EmptySource.EMPTY_SOURCE, selected),
            new ProjectLazyStream(project, new Table(row)));
    assertEquals(Arrays.asList("a.key", "a.v", "a.x", "b.v", "v"), names(result.getHeader()));
    assertArrayEquals(new Object[] {null, null, null, 30L, 30L}, result.next().getValues());
    // A surrounding SELECT * must see the columns selected by this subquery.
    assertFalse(result.getHeader().getFields().stream().anyMatch(Field::isHidden));
    assertTrue(header.getFieldByName("a.v").isHidden());
  }

  @Test
  public void retainAllNullRowsIsOptInAndSurvivesProjectCopies() throws Exception {
    Header keyed = new Header(Field.KEY, singletonList(new Field("b.y", LONG)));
    Row row = new Row(keyed, 42L, new Object[] {null});
    Project project = new Project(EmptySource.EMPTY_SOURCE, singletonList("b.*"), null);
    assertFalse(new ProjectLazyStream(project, new Table(row)).hasNext());
    project.setRetainAllNullRows(true);
    for (Project copy :
        Arrays.asList(
            (Project) project.copy(), (Project) project.copyWithSource(EmptySource.EMPTY_SOURCE))) {
      assertTrue(copy.isRetainAllNullRows());
      ProjectLazyStream stream = new ProjectLazyStream(copy, new Table(row));
      Row result = stream.next();
      assertEquals(42L, result.getKey());
      assertArrayEquals(new Object[] {null}, result.getValues());
      assertFalse(stream.hasNext());
    }
  }
}
