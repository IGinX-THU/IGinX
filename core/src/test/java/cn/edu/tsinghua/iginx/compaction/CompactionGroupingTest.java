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
package cn.edu.tsinghua.iginx.compaction;

import static org.junit.jupiter.api.Assertions.assertEquals;

import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

/** 检查候选分片的分组。热度为空时，所有历史分片都是候选，因此分组只取决于分片的区间。 */
class CompactionGroupingTest {

  private static List<List<FragmentMeta>> group(FragmentMeta... fragments) {
    return new LowAccessFragmentCompaction(null, null)
        .judgeCompaction(
            new ArrayList<>(Arrays.asList(fragments)),
            Collections.emptyMap(),
            Collections.emptyMap());
  }

  @Test
  void everyKeyRangeKeepsItsFirstFragment() {
    FragmentMeta ab0 = new FragmentMeta("a", "b", 0, 100);
    FragmentMeta bc0 = new FragmentMeta("b", "c", 0, 100);
    FragmentMeta ab100 = new FragmentMeta("a", "b", 100, 200);
    FragmentMeta bc100 = new FragmentMeta("b", "c", 100, 200);
    FragmentMeta ab200 = new FragmentMeta("a", "b", 200, 300);
    FragmentMeta bc200 = new FragmentMeta("b", "c", 200, 300);

    assertEquals(
        Arrays.asList(
            Arrays.asList(ab0, bc0), Arrays.asList(ab100, bc100), Arrays.asList(ab200, bc200)),
        group(bc200, ab0, bc100, ab200, bc0, ab100));
  }

  @Test
  void groupAfterColumnGapKeepsItsFirstFragment() {
    FragmentMeta ab = new FragmentMeta("a", "b", 0, 100);
    FragmentMeta bc = new FragmentMeta("b", "c", 0, 100);
    FragmentMeta de = new FragmentMeta("d", "e", 0, 100);
    FragmentMeta ef = new FragmentMeta("e", "f", 0, 100);

    assertEquals(
        Arrays.asList(Arrays.asList(ab, bc), Arrays.asList(de, ef)), group(ab, bc, de, ef));
  }

  @Test
  void unboundedColumnsAreGroupedInEveryKeyRange() {
    FragmentMeta first0 = new FragmentMeta(null, "b", 0, 100);
    FragmentMeta last0 = new FragmentMeta("b", null, 0, 100);
    FragmentMeta first100 = new FragmentMeta(null, "b", 100, 200);
    FragmentMeta last100 = new FragmentMeta("b", null, 100, 200);

    assertEquals(
        Arrays.asList(Arrays.asList(first0, last0), Arrays.asList(first100, last100)),
        group(first0, first100, last0, last100));
  }

  @Test
  void singleFragmentIsNotAGroupWhereverItIs() {
    FragmentMeta ab0 = new FragmentMeta("a", "b", 0, 100);
    FragmentMeta ab100 = new FragmentMeta("a", "b", 100, 200);
    FragmentMeta bc100 = new FragmentMeta("b", "c", 100, 200);
    FragmentMeta ab200 = new FragmentMeta("a", "b", 200, 300);

    assertEquals(
        Collections.singletonList(Arrays.asList(ab100, bc100)), group(ab0, ab100, bc100, ab200));
    assertEquals(Collections.emptyList(), group(ab0));
    assertEquals(Collections.emptyList(), group());
  }
}
