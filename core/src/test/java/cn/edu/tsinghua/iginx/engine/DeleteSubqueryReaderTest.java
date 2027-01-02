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

import static cn.edu.tsinghua.iginx.thrift.DataType.LONG;
import static java.util.Collections.singletonList;
import static java.util.stream.Collectors.toList;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.Result;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.operator.Delete.State;
import cn.edu.tsinghua.iginx.sql.DeletePredicate;
import cn.edu.tsinghua.iginx.sql.TestUtils;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.statement.DeleteStatement;
import cn.edu.tsinghua.iginx.sql.statement.ShowColumnsStatement;
import cn.edu.tsinghua.iginx.thrift.ColumnRole;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.RpcUtils;
import cn.edu.tsinghua.iginx.utils.SnowFlakeUtils;
import java.util.Arrays;
import java.util.Collections;
import java.util.function.Consumer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class DeleteSubqueryReaderTest {

  private static final Header COLUMN = new Header(Field.KEY, singletonList(new Field("b.p", LONG)));

  private static final Header KEY_ONLY =
      new Header(Field.KEY, Collections.emptyList(), singletonList(ColumnRole.ROW_KEY));

  @BeforeAll
  public static void setUp() {
    SnowFlakeUtils.init(0);
  }

  private static Table table(Header header, Object[]... rows) {
    return new Table(
        header, Arrays.stream(rows).map(row -> new Row(header, 1, row)).collect(toList()));
  }

  /** Execute the subqueries with this result, as if all of the stored columns existed. */
  private static void resolve(DeleteStatement delete, Table rows, Consumer<RequestContext> close) {
    DeleteSubqueryReader reader =
        new DeleteSubqueryReader(
            new RequestContext(1L, delete),
            ctx -> {
              Result result = new Result(RpcUtils.SUCCESS);
              result.setResultStream(
                  ctx.getStatement() instanceof ShowColumnsStatement
                      ? table(COLUMN, new Object[] {1L})
                      : new Table(rows.getHeader(), rows.getRows()) {
                        @Override
                        public void close() {
                          close.accept(ctx);
                        }
                      });
              ctx.setResult(result);
            });
    DeletePredicate.resolve(delete, reader::read);
  }

  private static DeleteStatement delete(String condition) {
    return (DeleteStatement) TestUtils.buildStatement("DELETE FROM a.v WHERE " + condition + ";");
  }

  private static void check(String condition, Table rows, KeyRange... expected) {
    DeleteStatement delete = delete(condition);
    resolve(delete, rows, ctx -> {});
    assertEquals(Arrays.asList(expected), delete.getKeyRanges(), condition);
  }

  private static void rejected(
      String condition, Table rows, Consumer<RequestContext> close, String message) {
    DeleteStatement delete = delete(condition);
    RuntimeException error =
        assertThrows(RuntimeException.class, () -> resolve(delete, rows, close), condition);
    assertTrue(error.getMessage().contains(message), error.getMessage());
    assertEquals(State.PENDING, delete.getState());
    assertTrue(delete.getKeyRanges().isEmpty());
    assertThrows(SQLParserException.class, delete::requireExecutable);
  }

  @Test
  public void theOnlyColumnIsReadWithItsNullValues() {
    check("KEY IN (SELECT p FROM b)", table(COLUMN, new Object[] {3L}), new KeyRange(3, 4));
    check(
        "KEY = 9 OR KEY NOT IN (SELECT p FROM b)",
        table(COLUMN, new Object[] {3L}, new Object[] {null}),
        new KeyRange(9, 10));
    check("KEY IN (SELECT KEY FROM b)", table(KEY_ONLY, new Object[0]), new KeyRange(1, 2));
    check(
        "KEY = 2 AND EXISTS (SELECT * FROM b)",
        table(COLUMN, new Object[] {null}),
        new KeyRange(2, 3));
  }

  @Test
  public void otherColumnsAreRejected() {
    Header text = new Header(Field.KEY, singletonList(new Field("b.p", DataType.BINARY)));
    for (String operator : Arrays.asList("KEY IN ", "KEY NOT IN ")) {
      String query = operator + "(SELECT p FROM b)";
      rejected(query, table(text, new Object[] {new byte[0]}), ctx -> {}, "a numeric column");
      rejected(query, table(text), ctx -> {}, "a numeric column");
      for (String items : Arrays.asList("*", "b.*", "KEY, KEY AS id", "KEY, p", "p AS KEY, q")) {
        // Even if the result happens to have a single column.
        for (Table rows : Arrays.asList(table(COLUMN), table(COLUMN, new Object[] {1L}))) {
          for (String set : Arrays.asList("", " UNION ALL SELECT p FROM b")) {
            query = operator + "(SELECT " + items + " FROM b" + set + ")";
            rejected(query, rows, ctx -> {}, "exactly one explicit column");
          }
        }
      }
    }
  }

  @Test
  public void lateScanWarningCannotTurnNotInIntoUnrestrictedDeletion() {
    rejected(
        "KEY NOT IN (SELECT p FROM b)",
        table(COLUMN),
        ctx -> ctx.setWarningMsg("overlapped keys"),
        "Incomplete DELETE source: overlapped keys");
  }
}
