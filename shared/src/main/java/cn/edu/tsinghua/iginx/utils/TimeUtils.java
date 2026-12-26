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
package cn.edu.tsinghua.iginx.utils;

import cn.edu.tsinghua.iginx.thrift.TimePrecision;
import java.math.BigDecimal;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.ResolverStyle;
import java.time.format.SignStyle;
import java.time.temporal.ChronoField;
import java.util.Locale;

public class TimeUtils {

  /* such as '2011-12-03'. */
  public static final DateTimeFormatter ISO_LOCAL_DATE_WIDTH_1_2;

  static {
    ISO_LOCAL_DATE_WIDTH_1_2 =
        new DateTimeFormatterBuilder()
            .appendValue(ChronoField.YEAR, 4, 19, SignStyle.NEVER)
            .appendLiteral('-')
            .appendValue(ChronoField.MONTH_OF_YEAR, 1, 2, SignStyle.NEVER)
            .appendLiteral('-')
            .appendValue(ChronoField.DAY_OF_MONTH, 1, 2, SignStyle.NEVER)
            .toFormatter();
  }

  /* such as '2011/12/03'. */
  public static final DateTimeFormatter ISO_LOCAL_DATE_WITH_SLASH;

  static {
    ISO_LOCAL_DATE_WITH_SLASH =
        new DateTimeFormatterBuilder()
            .appendValue(ChronoField.YEAR, 4, 19, SignStyle.NEVER)
            .appendLiteral('/')
            .appendValue(ChronoField.MONTH_OF_YEAR, 1, 2, SignStyle.NEVER)
            .appendLiteral('/')
            .appendValue(ChronoField.DAY_OF_MONTH, 1, 2, SignStyle.NEVER)
            .toFormatter();
  }

  /* such as '2011.12.03'. */
  public static final DateTimeFormatter ISO_LOCAL_DATE_WITH_DOT;

  static {
    ISO_LOCAL_DATE_WITH_DOT =
        new DateTimeFormatterBuilder()
            .appendValue(ChronoField.YEAR, 4, 19, SignStyle.NEVER)
            .appendLiteral('.')
            .appendValue(ChronoField.MONTH_OF_YEAR, 1, 2, SignStyle.NEVER)
            .appendLiteral('.')
            .appendValue(ChronoField.DAY_OF_MONTH, 1, 2, SignStyle.NEVER)
            .toFormatter();
  }

  /* such as '10:15:30' or '10:15:30.123'. */
  public static final DateTimeFormatter ISO_LOCAL_TIME_WITH_MS;

  static {
    ISO_LOCAL_TIME_WITH_MS =
        new DateTimeFormatterBuilder()
            .appendValue(ChronoField.HOUR_OF_DAY, 2)
            .appendLiteral(':')
            .appendValue(ChronoField.MINUTE_OF_HOUR, 2)
            .appendLiteral(':')
            .appendValue(ChronoField.SECOND_OF_MINUTE, 2)
            .optionalStart()
            .appendLiteral('.')
            .appendValue(ChronoField.MILLI_OF_SECOND, 3)
            .optionalEnd()
            .toFormatter();
  }

  /* such as '10:15:30' or '10:15:30.123456'. */
  public static final DateTimeFormatter ISO_LOCAL_TIME_WITH_US;

  static {
    ISO_LOCAL_TIME_WITH_US =
        new DateTimeFormatterBuilder()
            .appendValue(ChronoField.HOUR_OF_DAY, 2)
            .appendLiteral(':')
            .appendValue(ChronoField.MINUTE_OF_HOUR, 2)
            .appendLiteral(':')
            .appendValue(ChronoField.SECOND_OF_MINUTE, 2)
            .optionalStart()
            .appendLiteral('.')
            .appendValue(ChronoField.MICRO_OF_SECOND, 6)
            .optionalEnd()
            .toFormatter();
  }

  /* such as '10:15:30' or '10:15:30.123456789'. */
  public static final DateTimeFormatter ISO_LOCAL_TIME_WITH_NS;

  static {
    ISO_LOCAL_TIME_WITH_NS =
        new DateTimeFormatterBuilder()
            .appendValue(ChronoField.HOUR_OF_DAY, 2)
            .appendLiteral(':')
            .appendValue(ChronoField.MINUTE_OF_HOUR, 2)
            .appendLiteral(':')
            .appendValue(ChronoField.SECOND_OF_MINUTE, 2)
            .optionalStart()
            .appendLiteral('.')
            .appendValue(ChronoField.NANO_OF_SECOND, 9)
            .optionalEnd()
            .toFormatter();
  }

  /* such as '2011-12-03T10:15:30' or '2011-12-03T10:15:30.123'. */
  public static final DateTimeFormatter ISO_DATE_TIME_WITH_MS;

  static {
    ISO_DATE_TIME_WITH_MS =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(ISO_LOCAL_DATE_WIDTH_1_2)
            .appendLiteral('T')
            .append(ISO_LOCAL_TIME_WITH_MS)
            .toFormatter();
  }

  /* such as '2011-12-03T10:15:30' or '2011-12-03T10:15:30.123456'. */
  public static final DateTimeFormatter ISO_DATE_TIME_WITH_US;

  static {
    ISO_DATE_TIME_WITH_US =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(ISO_LOCAL_DATE_WIDTH_1_2)
            .appendLiteral('T')
            .append(ISO_LOCAL_TIME_WITH_US)
            .toFormatter();
  }

  /* such as '2011-12-03T10:15:30' or '2011-12-03T10:15:30.123456789'. */
  public static final DateTimeFormatter ISO_DATE_TIME_WITH_NS;

  static {
    ISO_DATE_TIME_WITH_NS =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(ISO_LOCAL_DATE_WIDTH_1_2)
            .appendLiteral('T')
            .append(ISO_LOCAL_TIME_WITH_NS)
            .toFormatter();
  }

  /* such as '2011/12/03T10:15:30' or '2011/12/03T10:15:30.123'. */
  public static final DateTimeFormatter ISO_DATE_TIME_WITH_SLASH;

  static {
    ISO_DATE_TIME_WITH_SLASH =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(ISO_LOCAL_DATE_WITH_SLASH)
            .appendLiteral('T')
            .append(ISO_LOCAL_TIME_WITH_MS)
            .toFormatter();
  }

  /* such as '2011/12/03T10:15:30' or '2011/12/03T10:15:30.123456'. */
  public static final DateTimeFormatter ISO_DATE_TIME_WITH_SLASH_US;

  static {
    ISO_DATE_TIME_WITH_SLASH_US =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(ISO_LOCAL_DATE_WITH_SLASH)
            .appendLiteral('T')
            .append(ISO_LOCAL_TIME_WITH_US)
            .toFormatter();
  }

  /* such as '2011/12/03T10:15:30' or '2011/12/03T10:15:30.123456789'. */
  public static final DateTimeFormatter ISO_DATE_TIME_WITH_SLASH_NS;

  static {
    ISO_DATE_TIME_WITH_SLASH_NS =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(ISO_LOCAL_DATE_WITH_SLASH)
            .appendLiteral('T')
            .append(ISO_LOCAL_TIME_WITH_NS)
            .toFormatter();
  }

  /* such as '2011.12.03T10:15:30' or '2011.12.03T10:15:30.123'. */
  public static final DateTimeFormatter ISO_DATE_TIME_WITH_DOT;

  static {
    ISO_DATE_TIME_WITH_DOT =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(ISO_LOCAL_DATE_WITH_DOT)
            .appendLiteral('T')
            .append(ISO_LOCAL_TIME_WITH_MS)
            .toFormatter();
  }

  /* such as '2011.12.03T10:15:30' or '2011.12.03T10:15:30.123456'. */
  public static final DateTimeFormatter ISO_DATE_TIME_WITH_DOT_US;

  static {
    ISO_DATE_TIME_WITH_DOT_US =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(ISO_LOCAL_DATE_WITH_DOT)
            .appendLiteral('T')
            .append(ISO_LOCAL_TIME_WITH_US)
            .toFormatter();
  }

  /* such as '2011.12.03T10:15:30' or '2011.12.03T10:15:30.123456789'. */
  public static final DateTimeFormatter ISO_DATE_TIME_WITH_DOT_NS;

  static {
    ISO_DATE_TIME_WITH_DOT_NS =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(ISO_LOCAL_DATE_WITH_DOT)
            .appendLiteral('T')
            .append(ISO_LOCAL_TIME_WITH_NS)
            .toFormatter();
  }

  /* such as '2011-12-03 10:15:30' or '2011-12-03 10:15:30.123'. */
  public static final DateTimeFormatter ISO_DATE_TIME_WITH_SPACE;

  static {
    ISO_DATE_TIME_WITH_SPACE =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(DateTimeFormatter.ISO_LOCAL_DATE)
            .appendLiteral(' ')
            .append(ISO_LOCAL_TIME_WITH_MS)
            .toFormatter();
  }

  /* such as '2011-12-03 10:15:30' or '2011-12-03 10:15:30.123456'. */
  public static final DateTimeFormatter ISO_DATE_TIME_WITH_SPACE_US;

  static {
    ISO_DATE_TIME_WITH_SPACE_US =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(DateTimeFormatter.ISO_LOCAL_DATE)
            .appendLiteral(' ')
            .append(ISO_LOCAL_TIME_WITH_US)
            .toFormatter();
  }

  /* such as '2011-12-03 10:15:30' or '2011-12-03 10:15:30.123456789'. */
  public static final DateTimeFormatter ISO_DATE_TIME_WITH_SPACE_NS;

  static {
    ISO_DATE_TIME_WITH_SPACE_NS =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(DateTimeFormatter.ISO_LOCAL_DATE)
            .appendLiteral(' ')
            .append(ISO_LOCAL_TIME_WITH_NS)
            .toFormatter();
  }

  /* such as '2011/12/03 10:15:30' or '2011/12/03 10:15:30.123'. */
  public static final DateTimeFormatter ISO_DATE_TIME_WITH_SLASH_WITH_SPACE;

  static {
    ISO_DATE_TIME_WITH_SLASH_WITH_SPACE =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(ISO_LOCAL_DATE_WITH_SLASH)
            .appendLiteral(' ')
            .append(ISO_LOCAL_TIME_WITH_MS)
            .toFormatter();
  }

  /* such as '2011/12/03 10:15:30' or '2011/12/03 10:15:30.123456'. */
  public static final DateTimeFormatter ISO_DATE_TIME_WITH_SLASH_WITH_SPACE_US;

  static {
    ISO_DATE_TIME_WITH_SLASH_WITH_SPACE_US =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(ISO_LOCAL_DATE_WITH_SLASH)
            .appendLiteral(' ')
            .append(ISO_LOCAL_TIME_WITH_US)
            .toFormatter();
  }

  /* such as '2011/12/03 10:15:30' or '2011/12/03 10:15:30.123456789'. */
  public static final DateTimeFormatter ISO_DATE_TIME_WITH_SLASH_WITH_SPACE_NS;

  static {
    ISO_DATE_TIME_WITH_SLASH_WITH_SPACE_NS =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(ISO_LOCAL_DATE_WITH_SLASH)
            .appendLiteral(' ')
            .append(ISO_LOCAL_TIME_WITH_NS)
            .toFormatter();
  }

  /* such as '2011.12.03 10:15:30' or '2011.12.03 10:15:30.123'. */
  public static final DateTimeFormatter ISO_DATE_TIME_WITH_DOT_WITH_SPACE;

  static {
    ISO_DATE_TIME_WITH_DOT_WITH_SPACE =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(ISO_LOCAL_DATE_WITH_DOT)
            .appendLiteral(' ')
            .append(ISO_LOCAL_TIME_WITH_MS)
            .toFormatter();
  }

  /* such as '2011.12.03 10:15:30' or '2011.12.03 10:15:30.123456'. */
  public static final DateTimeFormatter ISO_DATE_TIME_WITH_DOT_WITH_SPACE_US;

  static {
    ISO_DATE_TIME_WITH_DOT_WITH_SPACE_US =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(ISO_LOCAL_DATE_WITH_DOT)
            .appendLiteral(' ')
            .append(ISO_LOCAL_TIME_WITH_US)
            .toFormatter();
  }

  /* such as '2011.12.03 10:15:30' or '2011.12.03 10:15:30.123456789'. */
  public static final DateTimeFormatter ISO_DATE_TIME_WITH_DOT_WITH_SPACE_NS;

  static {
    ISO_DATE_TIME_WITH_DOT_WITH_SPACE_NS =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(ISO_LOCAL_DATE_WITH_DOT)
            .appendLiteral(' ')
            .append(ISO_LOCAL_TIME_WITH_NS)
            .toFormatter();
  }

  public static final DateTimeFormatter formatter =
      new DateTimeFormatterBuilder()
          .appendOptional(ISO_DATE_TIME_WITH_MS)
          .appendOptional(ISO_DATE_TIME_WITH_US)
          .appendOptional(ISO_DATE_TIME_WITH_NS)
          .appendOptional(ISO_DATE_TIME_WITH_SLASH)
          .appendOptional(ISO_DATE_TIME_WITH_SLASH_US)
          .appendOptional(ISO_DATE_TIME_WITH_SLASH_NS)
          .appendOptional(ISO_DATE_TIME_WITH_DOT)
          .appendOptional(ISO_DATE_TIME_WITH_DOT_US)
          .appendOptional(ISO_DATE_TIME_WITH_DOT_NS)
          .appendOptional(ISO_DATE_TIME_WITH_SPACE)
          .appendOptional(ISO_DATE_TIME_WITH_SPACE_US)
          .appendOptional(ISO_DATE_TIME_WITH_SPACE_NS)
          .appendOptional(ISO_DATE_TIME_WITH_SLASH_WITH_SPACE)
          .appendOptional(ISO_DATE_TIME_WITH_SLASH_WITH_SPACE_US)
          .appendOptional(ISO_DATE_TIME_WITH_SLASH_WITH_SPACE_NS)
          .appendOptional(ISO_DATE_TIME_WITH_DOT_WITH_SPACE)
          .appendOptional(ISO_DATE_TIME_WITH_DOT_WITH_SPACE_US)
          .appendOptional(ISO_DATE_TIME_WITH_DOT_WITH_SPACE_NS)
          .toFormatter();

  public static final DateTimeFormatter formatterU =
      new DateTimeFormatterBuilder()
          .appendOptional(ISO_DATE_TIME_WITH_US)
          .appendOptional(ISO_DATE_TIME_WITH_SLASH_US)
          .appendOptional(ISO_DATE_TIME_WITH_DOT_US)
          .appendOptional(ISO_DATE_TIME_WITH_SPACE_US)
          .appendOptional(ISO_DATE_TIME_WITH_SLASH_WITH_SPACE_US)
          .appendOptional(ISO_DATE_TIME_WITH_DOT_WITH_SPACE_US)
          .toFormatter();

  public static final DateTimeFormatter formatterN =
      new DateTimeFormatterBuilder()
          .appendOptional(ISO_DATE_TIME_WITH_NS)
          .appendOptional(ISO_DATE_TIME_WITH_SLASH_NS)
          .appendOptional(ISO_DATE_TIME_WITH_DOT_NS)
          .appendOptional(ISO_DATE_TIME_WITH_SPACE_NS)
          .appendOptional(ISO_DATE_TIME_WITH_SLASH_WITH_SPACE_NS)
          .appendOptional(ISO_DATE_TIME_WITH_DOT_WITH_SPACE_NS)
          .toFormatter();

  public static final TimePrecision DEFAULT_TIMESTAMP_PRECISION = TimePrecision.NS;

  public static long getTimeInMs(long timestamp, String timePrecision) {
    long timeInMs;
    switch (timePrecision) {
      case "s":
        timeInMs = timestamp * 1_000L;
        break;
      case "us":
        timeInMs = timestamp / 1_000L;
        break;
      case "ns":
        timeInMs = timestamp / 1_000_000L;
        break;
      default:
        timeInMs = timestamp;
    }
    return timeInMs;
  }

  public static long getTimeInNs(long timestamp, TimePrecision timePrecision) {
    long timeInNs;
    switch (timePrecision) {
      case WEEK:
        timeInNs = timestamp * 7 * 24 * 3600_000_000_000L;
        break;
      case DAY:
        timeInNs = timestamp * 24 * 3600_000_000_000L;
        break;
      case HOUR:
        timeInNs = timestamp * 3600_000_000_000L;
        break;
      case MIN:
        timeInNs = timestamp * 60_000_000_000L;
        break;
      case S:
        timeInNs = timestamp * 1000_000_000L;
        break;
      case MS:
        timeInNs = timestamp * 1000_000L;
        break;
      case US:
        timeInNs = timestamp * 1000L;
        break;
      case NS:
        timeInNs = timestamp;
        break;
      default:
        timeInNs = timestamp;
    }
    return timeInNs;
  }

  public static long getTimeFromNsToSpecPrecision(long timestamp, TimePrecision timePrecision) {
    long time;
    switch (timePrecision) {
      case WEEK:
        time = timestamp / 3600_000_000_000L / 24 / 7;
        break;
      case DAY:
        time = timestamp / 3600_000_000_000L / 24;
        break;
      case HOUR:
        time = timestamp / 3600_000_000_000L;
        break;
      case MIN:
        time = timestamp / 60_000_000_000L;
        break;
      case S:
        time = timestamp / 1000_000_000L;
        break;
      case MS:
        time = timestamp / 1000_000L;
        break;
      case US:
        time = timestamp / 1000L;
        break;
      case NS:
        time = timestamp;
        break;
      default:
        time = timestamp;
    }
    return time;
  }

  public static TimePrecision strToTimePrecision(String str) {
    switch (str.toLowerCase()) {
      case "week":
        return TimePrecision.WEEK;
      case "day":
        return TimePrecision.DAY;
      case "hour":
        return TimePrecision.HOUR;
      case "min":
        return TimePrecision.MIN;
      case "s":
        return TimePrecision.S;
      case "ms":
        return TimePrecision.MS;
      case "us":
        return TimePrecision.US;
      case "ns":
      default:
        return TimePrecision.NS;
    }
  }

  public static long getMicrosecond() {
    long currentTime = System.currentTimeMillis() * 1000;
    long nanoTime = System.nanoTime();
    return currentTime + (nanoTime - nanoTime / 1000000 * 1000000) / 1000;
  }

  public static long convertDatetimeStrToLong(String timestampStr) throws DateTimeException {
    for (DateTimeFormatter format : new DateTimeFormatter[] {formatter, formatterU, formatterN}) {
      try {
        LocalDateTime local =
            LocalDateTime.parse(timestampStr, format.withResolverStyle(ResolverStyle.STRICT));
        return toEpochNanos(local.atZone(ZoneId.systemDefault()).toInstant());
      } catch (DateTimeException ignored) {
        // Try the next supported fractional precision.
      }
    }
    throw new DateTimeException("Invalid timestamp: " + timestampStr);
  }

  public static long toEpochNanos(Instant time) {
    // At Long.MIN_VALUE the whole seconds alone underflow before the fraction is added.
    return BigDecimal.valueOf(time.getEpochSecond(), -9)
        .add(BigDecimal.valueOf(time.getNano()))
        .longValueExact();
  }

  public static long convertTimeWithUnitStrToLong(long currentTime, String timeWithUnit) {
    return parseDuration(currentTime == -1 ? null : currentTime, timeWithUnit, false);
  }

  public static long applyTimeOffset(long time, String timeWithUnit, boolean subtract) {
    // Unlike the standalone duration API, -1 here is a real instant (1 ns before the epoch).
    long delta = parseDuration(time, timeWithUnit, subtract);
    return subtract ? Math.subtractExact(time, delta) : Math.addExact(time, delta);
  }

  private static long parseDuration(Long base, String timeWithUnit, boolean subtract) {
    long total = 0;
    int i = 0;
    while (i < timeWithUnit.length()) {
      int start = i;
      while (i < timeWithUnit.length() && Character.isDigit(timeWithUnit.charAt(i))) {
        i++;
      }
      long value = Long.parseLong(timeWithUnit.substring(start, i));
      start = i;
      while (i < timeWithUnit.length() && !Character.isDigit(timeWithUnit.charAt(i))) {
        i++;
      }
      DurationUnit unit =
          DurationUnit.valueOf(timeWithUnit.substring(start, i).toLowerCase(Locale.ROOT));
      long part;
      if (unit == DurationUnit.mo && base != null) {
        long anchor = subtract ? Math.subtractExact(base, total) : Math.addExact(base, total);
        part = monthOffset(anchor, subtract ? -value : value);
        if (subtract) {
          part = Math.negateExact(part);
        }
      } else {
        part = fixedDurationInNs(value, unit);
      }
      total = Math.addExact(total, part);
    }
    return total;
  }

  private static long monthOffset(long time, long months) {
    Instant shifted =
        Instant.ofEpochSecond(0, time)
            .atZone(ZoneId.systemDefault())
            .plusMonths(Math.toIntExact(months))
            .toInstant();
    return Math.subtractExact(toEpochNanos(shifted), time);
  }

  public static long convertTimeWithUnitStrToLong(
      long currentTime, long value, String unit, TimePrecision timestampPrecision) {
    DurationUnit durationUnit = DurationUnit.valueOf(unit);
    long res =
        durationUnit == DurationUnit.mo && currentTime != -1
            ? monthOffset(currentTime, value)
            : fixedDurationInNs(value, durationUnit);
    return getTimeFromNsToSpecPrecision(res, timestampPrecision);
  }

  private static long fixedDurationInNs(long value, DurationUnit durationUnit) {
    switch (durationUnit) {
      case y:
        return Math.multiplyExact(value, 365 * 86_400_000_000_000L);
      case mo:
        return Math.multiplyExact(value, 30 * 86_400_000_000_000L);
      case w:
        return Math.multiplyExact(value, 7 * 86_400_000_000_000L);
      case d:
        return Math.multiplyExact(value, 86_400_000_000_000L);
      case h:
        return Math.multiplyExact(value, 3_600_000_000_000L);
      case m:
        return Math.multiplyExact(value, 60_000_000_000L);
      case s:
        return Math.multiplyExact(value, 1_000_000_000L);
      case ms:
        return Math.multiplyExact(value, 1_000_000L);
      case us:
        return Math.multiplyExact(value, 1_000L);
      default:
        return value;
    }
  }

  public enum DurationUnit {
    y,
    mo,
    w,
    d,
    h,
    m,
    s,
    ms,
    us,
    ns
  }
}
