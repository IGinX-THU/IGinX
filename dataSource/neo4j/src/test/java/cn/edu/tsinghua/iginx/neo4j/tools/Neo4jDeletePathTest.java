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
package cn.edu.tsinghua.iginx.neo4j.tools;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.util.Collections;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;
import org.neo4j.driver.Session;

public class Neo4jDeletePathTest {

  @Test
  public void exactPropertyIgnoresTagSuffixButNotOtherSuffixes() {
    Predicate<LabelProperty> matches = Neo4jClientUtils.deletePathMatcher("unit1", "a.key");
    assertTrue(matches.test(new LabelProperty("unit1.a", "key", "Long")));
    assertTrue(matches.test(new LabelProperty("unit1.a", "key-site=west", "Long")));
    assertFalse(matches.test(new LabelProperty("unit1.a", "key2-site=west", "Long")));
    assertFalse(matches.test(new LabelProperty("unit1.a", "KEY", "Long")));
    assertFalse(matches.test(new LabelProperty("unit1.a", "keY", "Long")));
    assertFalse(matches.test(new LabelProperty("unit1.a.key", "child", "Long")));
    assertFalse(matches.test(new LabelProperty("unit10.a", "key", "Long")));
  }

  @Test
  public void wildcardUsesLogicalNameOnly() {
    Predicate<LabelProperty> matches = Neo4jClientUtils.deletePathMatcher("unit1", "*.key*");
    assertTrue(matches.test(new LabelProperty("unit1.a.b", "key2-site=west", "Long")));
    assertFalse(matches.test(new LabelProperty("unit1.a", "other-site=key", "Long")));
    assertFalse(matches.test(new LabelProperty("unit1.a", "KEY", "Long")));
  }

  @Test
  public void metadataFailureIsNotAnEmptyMatch() {
    RuntimeException failure = new RuntimeException("schema unavailable");
    Session session =
        (Session)
            Proxy.newProxyInstance(
                Session.class.getClassLoader(),
                new Class<?>[] {Session.class},
                (proxy, method, args) -> {
                  throw failure;
                });
    IllegalStateException error =
        assertThrows(
            IllegalStateException.class,
            () ->
                Neo4jClientUtils.determineDeletePaths(
                    session, Collections.singletonList("a.key"), null, "unit1"));
    assertSame(failure, error.getCause());
  }
}
