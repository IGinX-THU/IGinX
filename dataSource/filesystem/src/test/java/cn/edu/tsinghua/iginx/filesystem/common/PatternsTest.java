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
package cn.edu.tsinghua.iginx.filesystem.common;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;

public class PatternsTest {

  @Test
  public void matcherAgreesWithMatch() {
    List<String> names = Arrays.asList("", "a", "a.b", "a.b.c", "a.bc", "b", "a*", "中.b");
    List<Collection<String>> lists =
        Arrays.asList(
            Collections.emptyList(),
            Collections.singletonList("a.b"),
            Arrays.asList("a", "b"),
            Arrays.asList("a.*", "b"),
            Arrays.asList("*.b", "*.c"),
            Arrays.asList("a*c", "a*"),
            Arrays.asList("a", "*"));
    for (Collection<String> patterns : lists) {
      Predicate<String> matcher = Patterns.matcher(patterns);
      for (String name : names)
        assertEquals(
            Patterns.match(patterns, name),
            matcher.test(name),
            () -> name + " against " + patterns);
    }
  }

  @Test
  public void noPatternsMeansEveryName() {
    assertTrue(Patterns.matcher(null).test("a"));
    assertFalse(Patterns.matcher(Collections.emptyList()).test("a"));
  }
}
