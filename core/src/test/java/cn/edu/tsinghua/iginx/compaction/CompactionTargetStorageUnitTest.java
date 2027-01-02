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

import cn.edu.tsinghua.iginx.engine.physical.PhysicalEngine;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.metadata.IMetaManager;
import cn.edu.tsinghua.iginx.metadata.MetaManagerMock;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.StorageUnitMeta;
import cn.edu.tsinghua.iginx.utils.SnowFlakeUtils;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** 检查合并的目标：组内的分片应合并到点数最多的存储单元。 */
class CompactionTargetStorageUnitTest {

  private final PhysicalEngine physicalEngine = new PhysicalEngineMock();
  private final IMetaManager metaManager = MetaManagerMock.getInstance();

  private final StorageUnitMeta unit1 = new StorageUnitMeta("1", 1);
  private final StorageUnitMeta unit2 = new StorageUnitMeta("2", 1);

  private final List<FragmentMeta> group = new ArrayList<>();
  private final Map<FragmentMeta, Long> points = new HashMap<>();

  @BeforeEach
  void setUp() {
    SnowFlakeUtils.init(0);
  }

  @Test
  void lowWriteMergesIntoFirstUnitWhenItHasMostPoints() throws PhysicalException {
    addToGroup("a", "b", unit1, 100);
    addToGroup("b", "c", unit2, 10);

    assertEquals("1", compactLowWrite());
  }

  @Test
  void lowWriteComparesTheSumOfEachUnit() throws PhysicalException {
    addToGroup("a", "b", unit1, 60);
    addToGroup("b", "c", unit1, 60);
    addToGroup("c", "d", unit2, 100);

    assertEquals("1", compactLowWrite());
  }

  @Test
  void lowAccessMergesIntoFirstUnitWhenItHasMostPoints() throws PhysicalException {
    addToGroup("a", "b", unit1, 100);
    addToGroup("b", "c", unit2, 10);
    addPointsOnAnotherEngine();

    assertEquals("1", compactLowAccess());
  }

  @Test
  void lowAccessComparesTheSumOfEachUnit() throws PhysicalException {
    addToGroup("a", "b", unit1, 60);
    addToGroup("b", "c", unit1, 60);
    addToGroup("c", "d", unit2, 100);
    addPointsOnAnotherEngine();

    assertEquals("1", compactLowAccess());
  }

  private void addToGroup(
      String startColumn, String endColumn, StorageUnitMeta unit, long pointsNum) {
    FragmentMeta fragment = new FragmentMeta(startColumn, endColumn, 0, 100, unit);
    group.add(fragment);
    points.put(fragment, pointsNum);
  }

  /** LowAccessFragmentCompaction 只考虑点数最少的引擎，因此让另一个引擎的点数更多。 */
  private void addPointsOnAnotherEngine() {
    points.put(new FragmentMeta("x", "y", 0, 100, new StorageUnitMeta("3", 2)), 1000L);
  }

  private String compactLowWrite() throws PhysicalException {
    new LowWriteFragmentCompaction(physicalEngine, metaManager)
        .executeCompaction(Collections.singletonList(group), points);
    return takeMergedFragment().getMasterStorageUnitId();
  }

  private String compactLowAccess() throws PhysicalException {
    new LowAccessFragmentCompaction(physicalEngine, metaManager)
        .executeCompaction(Collections.singletonList(group), points);
    return takeMergedFragment().getMasterStorageUnitId();
  }

  /** MetaManagerMock 是单例，取出合并后的分片时把它删除，避免影响其他测试。 */
  private FragmentMeta takeMergedFragment() {
    List<FragmentMeta> fragments = new ArrayList<>(metaManager.getFragments());
    fragments.forEach(metaManager::removeFragment);
    assertEquals(1, fragments.size());
    return fragments.get(0);
  }
}
