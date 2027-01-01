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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.expr.ConstantExpression;
import cn.edu.tsinghua.iginx.engine.shared.operator.Delete.State;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.statement.DeleteStatement;
import cn.edu.tsinghua.iginx.sql.statement.InsertStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.SelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.UnarySelectStatement;
import cn.edu.tsinghua.iginx.thrift.TimePrecision;
import cn.edu.tsinghua.iginx.utils.TimeUtils;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Locale;
import org.junit.jupiter.api.Test;

public class TimeLiteralOverflowTest {
  private static final String WRAPPED_ONE = "18446744073709551617ns";

  private static long insertKey(String text) {
    InsertStatement statement =
        (InsertStatement)
            TestUtils.buildStatement("INSERT INTO a(KEY,v) VALUES (" + text + ",99);");
    return statement.getKeys().get(0);
  }

  private static DeleteStatement delete(String text) {
    return (DeleteStatement)
        TestUtils.buildStatement("DELETE FROM a.v WHERE KEY IN (SELECT " + text + ");");
  }

  private static void resolve(DeleteStatement statement) {
    DeletePredicate.resolve(
        statement,
        query -> {
          SelectStatement select = IginXSqlVisitor.parseIndependentSubQuery(query, new HashMap<>());
          return Collections.singletonList(
              ((ConstantExpression) select.getExpressions().get(0)).getValue());
        });
  }

  @Test
  public void overflowCannotInsertOrResolveADeleteKey() {
    for (String text :
        Arrays.asList(
            WRAPPED_ONE,
            "18446744074s",
            "9223372036854775807ns2ns",
            "4294967297mo",
            "now() + 9223372036854775807ns",
            "9223372036854775807ns + 1ns - 2ns",
            "0ns - 9223372036854775807ns - 2ns",
            "1600-01-01T00:00:00",
            "2400-01-01T00:00:00",
            "2023-02-29T00:00:00")) {
      assertThrows(SQLParserException.class, () -> insertKey(text), text);
      DeleteStatement statement = delete(text);
      assertThrows(SQLParserException.class, () -> resolve(statement), text);
      assertEquals(State.PENDING, statement.getState());
      assertTrue(statement.getKeyRanges().isEmpty());
      assertThrows(SQLParserException.class, statement::requireExecutable);
    }

    DeleteStatement valid = delete("1ns");
    resolve(valid);
    assertEquals(Collections.singletonList(new KeyRange(1, 2)), valid.getKeyRanges());
    DeleteStatement negative = delete("-9007199254740993");
    resolve(negative);
    assertEquals(
        Collections.singletonList(new KeyRange(-9007199254740993L, -9007199254740992L)),
        negative.getKeyRanges());
  }

  @Test
  public void exactBoundsIncludeTheFractionOfNegativeEpochSeconds() {
    DateTimeFormatter format =
        DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSSSSSSSS", Locale.ROOT)
            .withZone(ZoneId.systemDefault());
    Instant min = Instant.ofEpochSecond(0, Long.MIN_VALUE);
    Instant max = Instant.ofEpochSecond(0, Long.MAX_VALUE);
    assertEquals(Long.MIN_VALUE, TimeUtils.convertDatetimeStrToLong(format.format(min)));
    assertEquals(Long.MAX_VALUE, TimeUtils.convertDatetimeStrToLong(format.format(max)));
    assertThrows(SQLParserException.class, () -> insertKey(format.format(min.minusNanos(1))));
    assertThrows(SQLParserException.class, () -> insertKey(format.format(max.plusNanos(1))));
    assertEquals(Long.MIN_VALUE + 1, insertKey(format.format(min) + " + 1ns"));
    assertEquals(Long.MAX_VALUE - 2, insertKey(format.format(max) + " - 1ns1ns"));
    assertEquals(1_002_003_004L, insertKey("1S2ms3us4NS"));
  }

  @Test
  public void calendarOffsetsKeepNanosecondsAcrossMidnightAndLeapDay() {
    long leapDay = insertKey("2024-02-29T23:59:59.999999999");
    assertEquals(leapDay, insertKey("2024-01-31T23:59:59.999999999 + 1mo"));
    assertEquals(leapDay, insertKey("2024-03-31T23:59:59.999999999 - 1mo"));
    assertEquals(leapDay, insertKey("2024-03-01T00:00:00 - 1ns"));
    assertEquals(leapDay, insertKey("2024-04-01T00:00:00 - 1ns1mo"));
    assertThrows(SQLParserException.class, () -> insertKey("9223372036854775806ns + 1mo"));
  }

  @Test
  public void epochMinusOneIsNotTheNoCalendarSentinelInSql() {
    Instant shifted =
        Instant.ofEpochSecond(0, -1).atZone(ZoneId.systemDefault()).plusMonths(1).toInstant();
    assertEquals(TimeUtils.toEpochNanos(shifted), insertKey("0ns - 1ns + 1mo"));
    assertEquals(30L, TimeUtils.convertTimeWithUnitStrToLong(-1, 1, "mo", TimePrecision.DAY));
    assertThrows(
        ArithmeticException.class,
        () -> TimeUtils.convertTimeWithUnitStrToLong(0, Long.MAX_VALUE, "us", TimePrecision.NS));
  }

  @Test
  public void windowBoundsCannotWrapDuringHalfOpenNormalization() {
    String prefix = "SELECT AVG(v) FROM a OVER WINDOW (SIZE ";
    for (String window :
        Arrays.asList(
            WRAPPED_ONE, "1ns IN (9223372036854775807,5)", "1ns IN [0,9223372036854775808]")) {
      assertThrows(
          SQLParserException.class, () -> TestUtils.buildStatement(prefix + window + ");"), window);
    }
    UnarySelectStatement valid =
        (UnarySelectStatement)
            TestUtils.buildStatement(prefix + "1ns IN (0,9223372036854775806]);");
    assertEquals(1L, valid.getStartKey());
    assertEquals(Long.MAX_VALUE, valid.getEndKey());
    UnarySelectStatement signed =
        (UnarySelectStatement) TestUtils.buildStatement(prefix + "1ns IN (-2,0]);");
    assertEquals(-1L, signed.getStartKey());
    assertEquals(1L, signed.getEndKey());
    UnarySelectStatement unbounded =
        (UnarySelectStatement) TestUtils.buildStatement(prefix + "1ns IN [-INF,INF]);");
    assertEquals(Long.MIN_VALUE + 1, unbounded.getStartKey());
    assertEquals(Long.MAX_VALUE, unbounded.getEndKey());
  }
}
