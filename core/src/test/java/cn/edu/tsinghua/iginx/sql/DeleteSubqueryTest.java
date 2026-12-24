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
import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.logical.utils.DeleteKeyRanges;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.operator.Delete.State;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.key.KeyQuery;
import cn.edu.tsinghua.iginx.sql.statement.DeleteStatement;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.math.BigDecimal;
import java.util.AbstractList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Test;

public class DeleteSubqueryTest {
  private static final String Q = "(SELECT p FROM b)";
  private static final long L = Long.MIN_VALUE + 1;
  private static final KeyRange DOMAIN = new KeyRange(L, Long.MAX_VALUE);

  private static DeleteStatement pending(String sql) {
    DeleteStatement statement =
        (DeleteStatement) TestUtils.buildStatement("DELETE FROM " + sql + ";");
    assertEquals(State.PENDING, statement.getState());
    assertTrue(statement.getKeyRanges().isEmpty());
    return statement;
  }

  private static void check(String where, List<Object> rows, KeyRange... expected) {
    DeleteStatement statement = pending("a.`key` WHERE " + where + " WITH zone='west'");
    AtomicInteger reads = new AtomicInteger();
    Runnable resolve =
        () ->
            DeletePredicate.resolve(
                statement,
                query -> {
                  reads.incrementAndGet();
                  return rows;
                });
    if (expected.length == 0) {
      SQLParserException e = assertThrows(SQLParserException.class, resolve::run);
      assertEquals(DeleteStatement.EMPTY_DELETE, e.getMessage());
      assertEquals(State.EMPTY, statement.getState());
      assertThrows(SQLParserException.class, statement::requireExecutable);
    } else {
      resolve.run();
      assertEquals(State.EXACT, statement.getState());
      statement.requireExecutable();
    }
    assertEquals(1, reads.get());
    assertFalse(statement.isDeleteAll());
    assertNull(statement.getPendingDelete());
    assertEquals(singletonList("a.key"), statement.getPaths());
    assertNotNull(statement.getTagFilter());
    assertEquals(where, Arrays.asList(expected), statement.getKeyRanges());
  }

  @Test
  public void membershipAndQuantifiedPredicates() {
    List<Object> values = Arrays.asList(4L, 1, 4.0, 3L, 2F, null, 8.5);
    check("((KEY)) IN " + Q, values, new KeyRange(1, 5));
    check("KEY &NOT IN " + Q, values);
    check("NOT (KEY |IN " + Q + ") OR KEY=9", values, new KeyRange(9, 10));
    check("KEY = SOME " + Q, values, new KeyRange(1, 5));
    check("KEY < ANY " + Q, values, new KeyRange(L, 9));
    check("KEY IN " + Q, Arrays.asList(-2, -1, 0, 2), new KeyRange(-2, 1), new KeyRange(2, 3));
    check("KEY IN " + Q, singletonList(-1), new KeyRange(-1, 0));
    check(
        "KEY NOT IN " + Q, singletonList(-1), new KeyRange(L, -1), new KeyRange(0, Long.MAX_VALUE));
    check("KEY <> ALL " + Q, values);
    check("KEY != ANY " + Q, values, DOMAIN);
    check("KEY >= ALL " + Q, Arrays.asList(0, 3.1, 2L), new KeyRange(4, Long.MAX_VALUE));
    check(
        "KEY &<> ALL " + Q + " AND key>=0 AND key<5",
        Arrays.asList(1, 2, 2),
        new KeyRange(0, 1),
        new KeyRange(3, 5));
  }

  @Test
  public void emptyAndNullResultsNeverPromoteToStructureDeletion() {
    check("KEY IN " + Q, emptyList());
    check("KEY NOT IN " + Q, emptyList(), DOMAIN);
    check("KEY <= ANY " + Q, emptyList());
    check("KEY > ALL " + Q, emptyList(), DOMAIN);
    check("KEY <> ALL " + Q, singletonList(null));
    check("NOT (KEY = " + Q + ")", emptyList());
    check("KEY = " + Q + " OR key=3", singletonList(null), new KeyRange(3, 4));
    check("EXISTS " + Q + " AND KEY=1", singletonList(null), new KeyRange(1, 2));
    check("NOT EXISTS " + Q, emptyList(), DOMAIN);
  }

  @Test
  public void scalarAndMembershipUseExactNumericValues() {
    check(
        "((SELECT MAX(p) FROM b)) < ((KEY))",
        singletonList(-1.5),
        new KeyRange(-1, Long.MAX_VALUE));
    check("KEY = " + Q, singletonList(new BigDecimal("2.00001")));
    check(
        "KEY = " + Q,
        singletonList(9007199254740993L),
        new KeyRange(9007199254740993L, 9007199254740994L));
    check(
        "KEY IN " + Q,
        Arrays.asList(Long.MIN_VALUE, L, Long.MAX_VALUE, 0x1p63, Long.MAX_VALUE - 1),
        new KeyRange(L, L + 1),
        new KeyRange(Long.MAX_VALUE - 1, Long.MAX_VALUE));
    check("KEY > " + Q, singletonList(0x1p63));
    check("KEY < " + Q, singletonList(0x1p63), DOMAIN);
    check("KEY = ALL " + Q, Arrays.asList(2L, 2F), new KeyRange(2, 3));
    check("KEY = ALL " + Q, Arrays.asList(2L, 2.5));
    check("KEY=3 AND " + Q + " > 2", singletonList(2.5), new KeyRange(3, 4));
  }

  @Test
  public void preflightInspectsEverySourceBeforeReading() {
    for (String sql :
        Arrays.asList(
            "a.v WHERE ((a.KEY)) IN (SELECT p FROM b)",
            "a.v WHERE a.KEY = (SELECT p FROM b)",
            "a.v WHERE KEY IN (SELECT p FROM `a` AS x)",
            "a.v WHERE KEY IN (SELECT x.p FROM (SELECT p FROM a) x)",
            "a.v WHERE KEY IN (SELECT p FROM b UNION SELECT p FROM a)",
            "a.v WHERE KEY IN (SELECT b.p FROM b JOIN a ON a.KEY=b.KEY)",
            "a.v WHERE KEY IN (SELECT p FROM b WHERE b.KEY=a.KEY)",
            "a.v WHERE KEY IN (SELECT p FROM b WHERE b.p=a.v)",
            "a.v WHERE KEY IN (SELECT p FROM b WHERE KEY IN (SELECT p FROM a))",
            "a.v WHERE KEY IN (SELECT p FROM b) OR KEY=(SELECT KEY FROM a)",
            "a.v WHERE KEY < now() AND KEY IN (SELECT p FROM b WHERE KEY < now())",
            "a.v,c.x WHERE KEY IN (SELECT KEY FROM c)",
            "root.a.* WHERE KEY IN (SELECT p FROM root.*)",
            "`root.a`.v WHERE KEY IN (SELECT p FROM root.a)",
            "* WHERE KEY IN (SELECT p FROM b)",
            "a.v WHERE KEY IN (SELECT p FROM (SHOW COLUMNS) t)",
            "a.v WHERE KEY IN (SELECT custom_func(p) FROM b)")) {
      DeleteStatement stmt = pending(sql);
      assertThrows(
          sql,
          SQLParserException.class,
          () ->
              DeletePredicate.resolve(
                  stmt,
                  query -> {
                    throw new AssertionError(sql);
                  }));
      assertEquals(State.PENDING, stmt.getState());
      assertThrows(SQLParserException.class, stmt::requireExecutable);
    }
    check("KEY IN (SELECT a.KEY FROM aa AS a)", singletonList(3L), new KeyRange(3, 4));
    check("KEY IN (SELECT part.key FROM b)", singletonList(-1L), new KeyRange(-1, 0));
  }

  @Test
  public void lateScanWarningCannotTurnNotInIntoUnrestrictedDeletion() {
    DeleteStatement stmt = pending("a.v WHERE KEY NOT IN " + Q);
    AtomicReference<String> warning = new AtomicReference<>();
    Header header = new Header(Field.KEY, singletonList(new Field("b.p", DataType.LONG)));
    KeyQuery.Scan scan =
        (path, tags) ->
            new Table(header, emptyList()) {
              @Override
              public void close() {
                warning.set("overlapped keys");
              }
            };
    SQLParserException error =
        assertThrows(
            SQLParserException.class,
            () ->
                DeletePredicate.resolve(
                    stmt,
                    query ->
                        DeleteReadGuard.readComplete(
                            warnings -> {
                              warnings.add(() -> null);
                              warnings.add(warning::get);
                              return KeyQuery.readDeleteValues(query, scan);
                            })));
    assertTrue(error.getMessage(), error.getMessage().contains("overlapped keys"));
    assertEquals(State.PENDING, stmt.getState());
    assertTrue(stmt.getKeyRanges().isEmpty());
    assertThrows(SQLParserException.class, stmt::requireExecutable);
  }

  @Test
  public void failureCannotPublishPartialResults() {
    DeleteStatement stmt = pending("a.v WHERE KEY NOT IN " + Q + " OR KEY=(SELECT k FROM c)");
    AtomicInteger calls = new AtomicInteger();
    assertThrows(
        SecurityException.class,
        () ->
            DeletePredicate.resolve(
                stmt,
                query -> {
                  if (calls.incrementAndGet() == 1) return emptyList();
                  throw new SecurityException("denied");
                }));
    assertEquals(2, calls.get());
    assertEquals(State.PENDING, stmt.getState());
    assertTrue(stmt.getKeyRanges().isEmpty());
    assertThrows(SQLParserException.class, stmt::requireExecutable);
    assertThrows(SQLParserException.class, () -> DeletePredicate.resolve(stmt, query -> null));
    assertThrows(
        SQLParserException.class,
        () -> DeletePredicate.resolve(stmt, query -> Arrays.asList(3, 3)));
    for (Object invalid :
        Arrays.asList(Double.NaN, Float.POSITIVE_INFINITY, "1", true, new byte[] {1})) {
      assertThrows(
          SQLParserException.class,
          () -> DeletePredicate.resolve(stmt, query -> singletonList(invalid)));
    }
    assertEquals(State.PENDING, stmt.getState());
  }

  @Test
  public void rangeBudgetCountsRunsNotRows() {
    int count = DeleteStatement.MAX_KEY_RANGES + 1;
    for (int step : new int[] {0, 1, 2}) {
      List<Object> rows =
          new AbstractList<Object>() {
            @Override
            public int size() {
              return count;
            }

            @Override
            public Object get(int index) {
              return (long) index * step;
            }
          };
      if (step < 2) {
        check("KEY IN " + Q, rows, new KeyRange(0, step == 0 ? 1 : count));
      } else {
        DeleteStatement stmt = pending("a.v WHERE KEY IN " + Q);
        assertThrows(SQLParserException.class, () -> DeletePredicate.resolve(stmt, q -> rows));
        assertThrows(SQLParserException.class, stmt::requireExecutable);
      }
    }
  }

  @Test
  public void quantifiedRangesMatchPerKeyThreeValuedReduction() {
    for (Op op : Arrays.asList(Op.E, Op.NE, Op.G, Op.GE, Op.L, Op.LE)) {
      for (boolean all : new boolean[] {false, true}) {
        for (List<Object> input :
            Arrays.<List<Object>>asList(
                emptyList(),
                singletonList(null),
                Arrays.asList(2, null),
                Arrays.asList(-1, 2, 2),
                Arrays.asList(-1, 2, null),
                singletonList(0.5))) {
          DeleteKeyRanges ranges = DeleteQueryValues.quantify(op, all, input);
          for (long key = -3; key <= 3; key++) {
            boolean unknown = false, decisive = false;
            for (Object value : input) {
              if (value == null) {
                unknown = true;
              } else {
                double v = ((Number) value).doubleValue();
                boolean test =
                    (op == Op.E && key == v)
                        || (op == Op.NE && key != v)
                        || (op == Op.G && key > v)
                        || (op == Op.GE && key >= v)
                        || (op == Op.L && key < v)
                        || (op == Op.LE && key <= v);
                decisive |= test != all;
              }
            }
            assertEquals(decisive ? !all : !unknown && all, contains(ranges, key));
            assertEquals(decisive ? all : !unknown && !all, contains(ranges.not(), key));
          }
        }
      }
    }
  }

  private static boolean contains(DeleteKeyRanges ranges, long key) {
    return ranges.matches().stream().anyMatch(r -> r.getBeginKey() <= key && key < r.getEndKey());
  }
}
