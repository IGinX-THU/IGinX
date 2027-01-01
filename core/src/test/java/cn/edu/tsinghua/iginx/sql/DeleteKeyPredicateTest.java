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

import static java.util.Collections.emptyList;
import static java.util.Collections.singletonList;
import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.logical.utils.KeyRangeSet;
import cn.edu.tsinghua.iginx.engine.logical.utils.LogicalFilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.operator.Delete;
import cn.edu.tsinghua.iginx.engine.shared.operator.Delete.State;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.NotFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.OrFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.BaseTagFilter;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.statement.DeleteStatement;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

public class DeleteKeyPredicateTest {
  private static final long L = Long.MIN_VALUE + 1;

  private static DeleteStatement parse(String clause) {
    return (DeleteStatement) TestUtils.buildStatement("DELETE FROM a.v WHERE " + clause + ";");
  }

  private static void assertRanges(String clause, KeyRange... ranges) {
    DeleteStatement stmt = parse(clause);
    assertEquals(State.EXACT, stmt.getState());
    assertFalse(stmt.isDeleteAll());
    assertEquals(Arrays.asList(ranges), stmt.getKeyRanges(), clause);
  }

  private static void assertEmpty(String clause) {
    SQLParserException error = assertThrows(SQLParserException.class, () -> parse(clause));
    assertTrue(error.getMessage().contains("This clause delete nothing"), error.getMessage());
  }

  @Test
  public void targetsAndOperandsHaveDifferentRoles() {
    String[] spellings = {"key", "keY", "kEy", "kEY", "Key", "KeY", "KEy", "KEY"};
    for (String spelling : spellings) {
      for (String target : Arrays.asList(spelling, "`" + spelling + "`")) {
        for (String key : spellings) {
          DeleteStatement stmt =
              (DeleteStatement)
                  TestUtils.buildStatement(
                      "DELETE FROM a." + target + " WHERE ((1))=(" + key + ");");
          assertEquals(singletonList("a." + spelling), stmt.getPaths());
          assertEquals(singletonList(new KeyRange(1, 2)), stmt.getKeyRanges());
          assertFalse(stmt.isDeleteAll());
        }
      }
    }
    assertRanges("1 < ((KeY)) && KEY &<= 4", new KeyRange(2, 5));
    for (String invalid :
        Arrays.asList(
            "`KEY`=1",
            "a.`key` IN (1)",
            "a.KEY=1",
            "1 < ((a.KeY))",
            "a.key IN (-1,0)",
            "bad.KEY=1",
            "key=1 AND NOT (v=1)",
            "KEY IN ()",
            "KEY IN (1,'2')",
            "KEY=TRUE",
            "KEY LIKE '1%'",
            "KEY + 1 = 2",
            "KEY=9223372036854775808",
            "KEY=-9223372036854775809")) {
      assertThrows(SQLParserException.class, () -> parse(invalid), invalid);
    }
  }

  @Test
  public void negationPreservesUnknownAndHoles() {
    assertRanges("((key)) IN (4,1,2,4,NULL)", new KeyRange(1, 3), new KeyRange(4, 5));
    assertRanges("NOT (key IN (1,NULL)) OR key=4", new KeyRange(4, 5));
    assertRanges("! (KEY = NULL AND KEY <> 2)", new KeyRange(2, 3));
    assertRanges("NOT KEY &NOT \n IN (1,2,NULL)", new KeyRange(1, 3));
    assertRanges("key |IN (4) || KEY &IN (1)", new KeyRange(1, 2), new KeyRange(4, 5));
    assertRanges("key>=1 AND NOT KEY=2", new KeyRange(1, 2), new KeyRange(3, Long.MAX_VALUE));
    assertRanges("key<2 OR key>4", new KeyRange(L, 2), new KeyRange(5, Long.MAX_VALUE));
    assertEmpty("KEY NOT IN (1,NULL)");
    assertEmpty("NOT (NULL=KEY OR KEY=7)");
    assertEmpty("KEY>0 AND KEY<=0");
    assertEmpty("KEY < now() AND KEY >= now()");
  }

  @Test
  public void exactDomainAndNoWhereAreDistinct() {
    DeleteStatement all = (DeleteStatement) TestUtils.buildStatement("DELETE FROM a.v;");
    assertEquals(State.DELETE_ALL_DATA, all.getState());
    assertFalse(all.isDeleteAll());
    assertEquals(singletonList(new KeyRange(L, Long.MAX_VALUE)), all.getKeyRanges());
    assertRanges("KEY < 61", new KeyRange(L, 61));
    assertRanges("KEY>=0", new KeyRange(0, Long.MAX_VALUE));
    assertRanges("KEY!=105", new KeyRange(L, 105), new KeyRange(106, Long.MAX_VALUE));
    assertRanges("KEY!=-1", new KeyRange(L, -1), new KeyRange(0, Long.MAX_VALUE));
    assertRanges("KEY>-9223372036854775808", new KeyRange(L, Long.MAX_VALUE));
    assertRanges("KEY<=9223372036854775807", new KeyRange(L, Long.MAX_VALUE));
    assertRanges("KEY=-9223372036854775807", new KeyRange(L, L + 1));
    assertRanges("KEY=9223372036854775806", new KeyRange(Long.MAX_VALUE - 1, Long.MAX_VALUE));
    assertRanges("KEY=9007199254740993", new KeyRange(9007199254740993L, 9007199254740994L));
    assertRanges("-1.5 < KEY AND KEY < 0.5", new KeyRange(-1, 1));
    assertRanges("KEY IN (-1,0,2)", new KeyRange(-1, 1), new KeyRange(2, 3));
    assertRanges("KEY < 0", new KeyRange(L, 0));
    assertRanges("KeY = -1", new KeyRange(-1, 0));
    assertRanges("0 > key", new KeyRange(L, 0));
    assertRanges("KEY = 0ns - 1ns", new KeyRange(-1, 0));
    assertEmpty("KEY >= 9223372036854775807");
    assertEmpty("KEY <= -9223372036854775808");
    assertEmpty("KEY=1.5");
  }

  @Test
  public void unresolvedAndEmptyCannotBeDispatched() {
    DeleteStatement pending = parse("(KEY IN (SELECT p FROM b) OR KEY=1) WITH zone='west'");
    assertEquals(State.PENDING, pending.getState());
    assertNotNull(pending.getPendingDelete());
    assertNotNull(pending.getTagFilter());
    assertEquals(singletonList("a.v"), pending.getPaths());
    assertTrue(pending.getKeyRanges().isEmpty());
    assertThrows(SQLParserException.class, pending::requireExecutable);
    assertThrows(IllegalStateException.class, pending::setDeleteAllData);
    pending.setKeyRanges(singletonList(new KeyRange(1, 2)));
    pending.setPendingDelete(null);
    assertNull(pending.getPendingDelete());
    assertEquals(State.EXACT, pending.getState());
    pending.requireExecutable();
    pending.setKeyRanges(emptyList());
    assertEquals(State.EMPTY, pending.getState());
    assertThrows(SQLParserException.class, pending::requireExecutable);
    assertNotNull(parse("KEY=((SELECT KEY FROM b) + 1)").getPendingDelete());
  }

  @Test
  public void filterRangesAndFragmentIntersections() {
    DeleteStatement stmt = new DeleteStatement();
    stmt.addPath("a.v");
    stmt.setKeyRanges(KeyRangeSet.fromFilter(new KeyFilter(Op.L, 61)).matches());
    assertEquals(singletonList(new KeyRange(L, 61)), stmt.getKeyRanges());
    assertEquals(
        singletonList(new KeyRange(-2, 0)),
        KeyRangeSet.overlap(new KeyInterval(-2, 0), stmt.getKeyRanges()));
    assertEquals(
        singletonList(new KeyRange(0, 61)),
        new DeleteStatement(singletonList("a.v"), 0, 61).getKeyRanges());
    stmt.setKeyRanges(
        KeyRangeSet.fromFilter(
                new AndFilter(
                    Arrays.asList(new KeyFilter(Op.GE, 1), new NotFilter(new KeyFilter(Op.E, 2)))))
            .matches());
    List<KeyRange> ranges = stmt.getKeyRanges();
    assertEquals(Arrays.asList(new KeyRange(1, 2), new KeyRange(3, Long.MAX_VALUE)), ranges);
    assertEquals(
        singletonList(new KeyRange(1, 2)), KeyRangeSet.overlap(new KeyInterval(0, 2), ranges));
    assertTrue(KeyRangeSet.overlap(new KeyInterval(2, 3), ranges).isEmpty());
    assertEquals(
        singletonList(new KeyRange(3, 6)), KeyRangeSet.overlap(new KeyInterval(3, 6), ranges));
    assertEquals(
        singletonList(new KeyRange(2, Long.MAX_VALUE)),
        KeyRangeSet.normalize(singletonList(new KeyRange(1, false, Long.MAX_VALUE, true))));
  }

  @Test
  public void queryPruningUsesTheSameSignedEndpointsAndKeepsResiduals() {
    assertEquals(
        singletonList(new KeyRange(L, Long.MAX_VALUE)),
        LogicalFilterUtils.getKeyRangesFromFilter(new KeyFilter(Op.LE, Long.MAX_VALUE)));
    assertEquals(
        Arrays.asList(new KeyRange(L, L + 1), new KeyRange(Long.MAX_VALUE - 1, Long.MAX_VALUE)),
        LogicalFilterUtils.getKeyRangesFromFilter(
            new OrFilter(
                Arrays.asList(new KeyFilter(Op.E, Long.MAX_VALUE - 1), new KeyFilter(Op.E, L)))));
    assertEquals(
        Arrays.asList(new KeyRange(L, -1), new KeyRange(0, 1)),
        LogicalFilterUtils.getKeyRangesFromFilter(
            new AndFilter(
                Arrays.asList(new KeyFilter(Op.L, 1), new NotFilter(new KeyFilter(Op.E, -1))))));
    assertTrue(
        LogicalFilterUtils.getKeyRangesFromFilter(
                new NotFilter(
                    new AndFilter(
                        Arrays.asList(
                            new KeyFilter(Op.E, -1), new ValueFilter("v", Op.E, new Value(2L))))))
            .isEmpty());
  }

  @Test
  public void copiesAndAuthorizationKeepTheDeleteKind() {
    FragmentSource source = new FragmentSource(new FragmentMeta("a", "b", L, Long.MAX_VALUE));
    List<String> paths = singletonList("a.v");
    BaseTagFilter tag = new BaseTagFilter("zone", "west");
    Delete drop = Delete.dropColumns(source, paths, tag);
    assertTrue(drop.isDropColumns());
    assertTrue(drop.getKeyRanges().isEmpty());
    assertEquals(drop, drop.copy());
    assertTrue(drop.withPatterns(singletonList("a.x")).isDropColumns());
    List<KeyRange> ranges = singletonList(new KeyRange(L, Long.MAX_VALUE));
    Delete exact = new Delete(source, ranges, paths, null);
    Delete all = new Delete(source, ranges, paths, null, State.DELETE_ALL_DATA);
    assertEquals(exact, exact.copyWithSource(source));
    assertEquals(all, all.copy());
    assertNotEquals(exact, all);
    assertThrows(UnsupportedOperationException.class, () -> exact.getKeyRanges().clear());
    assertThrows(IllegalArgumentException.class, () -> new Delete(source, null, paths, tag));
    assertEquals(drop, new Delete(source, emptyList(), paths, tag));
    assertTrue(new Delete(source, emptyList(), singletonList("*"), null).isDropColumns());
    assertThrows(
        IllegalArgumentException.class,
        () -> new Delete(source, emptyList(), paths, tag, State.EXACT));
    assertThrows(
        IllegalArgumentException.class,
        () -> new Delete(source, emptyList(), paths, tag, State.DELETE_ALL_DATA));
    assertThrows(
        IllegalArgumentException.class,
        () -> new Delete(source, singletonList(new KeyRange(2, 2)), paths, tag));
  }
}
