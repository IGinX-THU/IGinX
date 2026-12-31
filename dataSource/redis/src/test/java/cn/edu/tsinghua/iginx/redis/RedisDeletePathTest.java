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
package cn.edu.tsinghua.iginx.redis;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.engine.shared.operator.tag.BaseTagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.WithoutTagFilter;
import cn.edu.tsinghua.iginx.redis.tools.TagKVUtils;
import java.util.Collections;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;

public class RedisDeletePathTest {

  @Test
  public void exactTargetDoesNotIncludePrefixMatches() {
    Predicate<String> matches = RedisStorage.deletePathMatcher("a.key", null);
    assertTrue(matches.test("a.key"));
    assertTrue(matches.test("a.key,site=one"));
    assertFalse(matches.test("a.KEY"));
    assertFalse(matches.test("a.keY"));
    assertFalse(matches.test("a.key2,site=one"));
    assertFalse(matches.test("a.key.child"));
    assertFalse(matches.test(TagKVUtils.toFullName("a.key,site=one", null)));
  }

  @Test
  public void wildcardAndTagsApplyToDecodedPath() {
    Predicate<String> matches =
        RedisStorage.deletePathMatcher("*.key*", new BaseTagFilter("site", "a,b"));
    assertTrue(
        matches.test(TagKVUtils.toFullName("a.b.key2", Collections.singletonMap("site", "a,b"))));
    assertFalse(matches.test("a.key2,site=other"));
    assertFalse(matches.test("a.key"));
    Predicate<String> untagged = RedisStorage.deletePathMatcher("a.*", new WithoutTagFilter());
    assertTrue(untagged.test("a.KEY"));
    assertFalse(untagged.test("a.KEY,site=one"));
  }
}
