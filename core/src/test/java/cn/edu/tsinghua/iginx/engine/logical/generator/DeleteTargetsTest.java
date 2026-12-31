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
package cn.edu.tsinghua.iginx.engine.logical.generator;

import static org.junit.jupiter.api.Assertions.assertEquals;

import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/**
 * Which paths of a delete a fragment is handed. The fragments are looked up by the span of the
 * delete, [first path, last path], so a fragment may overlap that span without holding a column of
 * any path: the column shards between two tables that are deleted together. Such a fragment must
 * get no delete; it used to get one, and ran it on its storage unit and every replica for nothing.
 */
public class DeleteTargetsTest {

  private static final FragmentMeta LOW = new FragmentMeta(null, "b", 0, Long.MAX_VALUE);
  private static final FragmentMeta GAP = new FragmentMeta("b", "c", 0, Long.MAX_VALUE);
  private static final FragmentMeta HIGH = new FragmentMeta("c", null, 0, Long.MAX_VALUE);

  /** The paths that {@link DeleteGenerator} keeps for a fragment; none means no delete. */
  private static List<String> targets(FragmentMeta fragment, List<String> paths) {
    return paths.stream()
        .filter(fragment.getColumnsInterval()::isContain)
        .collect(Collectors.toList());
  }

  private static void assertTargets(
      List<String> delete, List<String> low, List<String> gap, List<String> high) {
    assertEquals(low, targets(LOW, delete));
    assertEquals(gap, targets(GAP, delete));
    assertEquals(high, targets(HIGH, delete));
  }

  private static List<String> none() {
    return Collections.emptyList();
  }

  @Test
  public void columnShardBetweenThePathsGetsNoDelete() {
    List<String> delete = Arrays.asList("a.t1.x", "a.t1.y", "c.t3.z");
    assertTargets(delete, delete.subList(0, 2), none(), delete.subList(2, 3));
  }

  @Test
  public void shardBoundaryBelongsToTheShardThatStartsThere() {
    List<String> delete = Collections.singletonList("b");
    assertTargets(delete, none(), delete, none());
  }

  @Test
  public void prefixPatternReachesOnlyTheShardsOfItsPrefix() {
    List<String> low = Collections.singletonList("a.*");
    assertTargets(low, low, none(), none());
    List<String> gap = Collections.singletonList("b.t2.*");
    assertTargets(gap, none(), gap, none());
    List<String> both = Arrays.asList("a.*", "c.t3.*");
    assertTargets(both, both.subList(0, 1), none(), both.subList(1, 2));
  }

  @Test
  public void patternAcrossAShardBoundaryReachesBothSides() {
    FragmentMeta first = new FragmentMeta(null, "a.t5", 0, Long.MAX_VALUE);
    FragmentMeta second = new FragmentMeta("a.t5", null, 0, Long.MAX_VALUE);
    List<String> delete = Collections.singletonList("a.*");
    assertEquals(delete, targets(first, delete));
    assertEquals(delete, targets(second, delete));
  }

  @Test
  public void leadingWildcardReachesEveryShard() {
    for (String pattern : Arrays.asList("*", "*.x", "*.t1.*")) {
      List<String> delete = Collections.singletonList(pattern);
      assertTargets(delete, delete, delete, delete);
    }
  }

  @Test
  public void unboundedShardHoldsEveryPath() {
    FragmentMeta all = new FragmentMeta(null, null, 0, Long.MAX_VALUE);
    List<String> delete = Arrays.asList("a.t1.x", "z.*");
    assertEquals(delete, targets(all, delete));
  }
}
