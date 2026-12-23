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

import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.engine.logical.utils.DeleteKeyRanges;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.operator.CombineNonQuery;
import cn.edu.tsinghua.iginx.engine.shared.operator.Delete;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import cn.edu.tsinghua.iginx.metadata.DefaultMetaManager;
import cn.edu.tsinghua.iginx.metadata.IMetaManager;
import cn.edu.tsinghua.iginx.metadata.entity.*;
import cn.edu.tsinghua.iginx.policy.IPolicy;
import cn.edu.tsinghua.iginx.policy.PolicyManager;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.statement.DeleteStatement;
import cn.edu.tsinghua.iginx.sql.statement.Statement;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.utils.SortUtils;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DeleteGenerator extends AbstractGenerator {
  // Limit the complete routed plan, not the number of literals before normalization.
  private static final int MAX_ROUTED_RANGES = 65_536;

  @SuppressWarnings("unused")
  private static final Logger LOGGER = LoggerFactory.getLogger(DeleteGenerator.class);

  private static final DeleteGenerator instance = new DeleteGenerator();
  private static final IMetaManager metaManager = DefaultMetaManager.getInstance();
  private final IPolicy policy =
      PolicyManager.getInstance()
          .getPolicy(ConfigDescriptor.getInstance().getConfig().getPolicyClassName());

  private DeleteGenerator() {
    this.type = GeneratorType.Delete;
  }

  public static DeleteGenerator getInstance() {
    return instance;
  }

  @Override
  protected Operator generateRoot(Statement statement) {
    DeleteStatement deleteStatement = (DeleteStatement) statement;
    deleteStatement.requireExecutable();
    policy.notify(deleteStatement);

    List<String> pathList =
        SortUtils.mergeAndSortPaths(new ArrayList<>(deleteStatement.getPaths()));

    ColumnsInterval columnsInterval =
        new ColumnsInterval(pathList.get(0), pathList.get(pathList.size() - 1));

    Map<ColumnsInterval, List<FragmentMeta>> fragments =
        metaManager.getFragmentMapByColumnsInterval(columnsInterval);
    if (fragments.isEmpty()) {
      if (metaManager.hasWritableStorageEngines()) {
        // on startup
        Pair<List<FragmentMeta>, List<StorageUnitMeta>> fragmentsAndStorageUnits =
            policy.generateInitialFragmentsAndStorageUnits(deleteStatement);
        metaManager.createInitialFragmentsAndStorageUnits(
            fragmentsAndStorageUnits.v, fragmentsAndStorageUnits.k);
      } else {
        // no corresponding fragment and no writable engines, no need to execute delete
        deleteStatement.setNoWritableFragment(true);
        return null;
      }
      fragments = metaManager.getFragmentMapByColumnsInterval(columnsInterval);
    }

    // 为了判定是否删除的序列中包含dummy分片的数据
    if (metaManager.hasDummyFragment(columnsInterval)) {
      deleteStatement.setInvolveDummyData(true);
    }

    TagFilter tagFilter = deleteStatement.getTagFilter();

    List<Source> sources = new ArrayList<>();
    int remainingRanges = MAX_ROUTED_RANGES;
    for (List<FragmentMeta> group : fragments.values()) {
      for (FragmentMeta fragment : group) {
        List<KeyRange> ranges = deleteStatement.getKeyRanges();
        if (!deleteStatement.isDeleteAll()) {
          ranges = getOverlapTimeRange(fragment.getKeyInterval(), ranges);
          if (ranges.isEmpty()) {
            continue;
          }
          remainingRanges -= ranges.size();
          if (remainingRanges < 0) {
            throw new SQLParserException("DELETE exceeds the routed key range limit.");
          }
        }
        StorageUnitMeta master = fragment.getMasterStorageUnit();
        if (fragment.isDummyFragment() || master == null) {
          throw new SQLParserException("Cannot delete from a historical or unresolved fragment.");
        }
        requireWritable(master);
        master.getReplicas().forEach(DeleteGenerator::requireWritable);
        Delete delete =
            new Delete(
                new FragmentSource(fragment),
                ranges,
                pathList,
                tagFilter,
                deleteStatement.getState());
        sources.add(new OperatorSource(delete));
      }
    }
    if (sources.isEmpty()) {
      throw new SQLParserException(DeleteStatement.EMPTY_DELETE);
    }
    return new CombineNonQuery(sources);
  }

  private static void requireWritable(StorageUnitMeta unit) {
    StorageEngineMeta engine = metaManager.getStorageEngine(unit.getStorageEngineId());
    if (unit.isDummy() || engine == null || engine.isReadOnly()) {
      throw new SQLParserException("Cannot delete from read-only or unresolved storage.");
    }
  }

  private List<KeyRange> getOverlapTimeRange(KeyInterval interval, List<KeyRange> keyRanges) {
    return DeleteKeyRanges.overlap(interval, keyRanges);
  }
}
