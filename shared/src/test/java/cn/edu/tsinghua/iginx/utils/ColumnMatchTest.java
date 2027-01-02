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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** Matching column names happens once per column and pattern of every query. */
public class ColumnMatchTest {

  private static final com.sun.management.ThreadMXBean THREADS =
      (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();

  @Test
  public void matchDoesNotCompileThePatternForEveryColumn() {
    List<String> columns = new ArrayList<>();
    for (int i = 0; i < 6400; i++) columns.add("job.event.b" + i % 256 + ".column" + i / 256);
    List<String> patterns = new ArrayList<>();
    for (int i = 0; i < 16; i++) patterns.add("job.event.b" + i + ".*");

    int matched = 0;
    for (int round = 0; round < 2; round++) matched = count(columns, patterns); // load classes
    long id = Thread.currentThread().getId();
    long before = THREADS.getThreadAllocatedBytes(id);
    matched = count(columns, patterns);
    long perMatch =
        (THREADS.getThreadAllocatedBytes(id) - before) / ((long) columns.size() * patterns.size());

    assertEquals(16 * 25, matched);
    // Compiling a pattern takes more than a kilobyte. Comparing two strings takes nothing.
    assertTrue(perMatch < 100, "one match allocates " + perMatch + " bytes");
  }

  private static int count(List<String> columns, List<String> patterns) {
    int matched = 0;
    for (String column : columns)
      for (String pattern : patterns) if (StringUtils.match(column, pattern)) matched++;
    return matched;
  }

  @Test
  public void matchAgreesWithTheRegularExpression() {
    Random random = new Random(1);
    String alphabet = "ab.*\n\\E中";
    int matched = 0;
    for (int i = 0; i < 200_000; i++) {
      String pattern = text(random, alphabet, 7);
      String name = text(random, alphabet, 9);
      boolean expected =
          Pattern.compile(StringUtils.toRegexExpr(pattern), Pattern.DOTALL).matcher(name).matches();
      assertEquals(expected, StringUtils.match(name, pattern), () -> name + " against " + pattern);
      if (expected) matched++;
    }
    assertTrue(matched > 5_000, "only " + matched + " matches");
  }

  private static String text(Random random, String alphabet, int length) {
    StringBuilder builder = new StringBuilder();
    for (int i = random.nextInt(length + 1); i > 0; i--)
      builder.append(alphabet.charAt(random.nextInt(alphabet.length())));
    return builder.toString();
  }
}
