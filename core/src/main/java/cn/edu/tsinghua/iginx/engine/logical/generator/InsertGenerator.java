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
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawData;
import cn.edu.tsinghua.iginx.engine.shared.operator.CombineNonQuery;
import cn.edu.tsinghua.iginx.engine.shared.operator.Insert;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import cn.edu.tsinghua.iginx.metadata.DefaultMetaManager;
import cn.edu.tsinghua.iginx.metadata.IMetaManager;
import cn.edu.tsinghua.iginx.metadata.entity.*;
import cn.edu.tsinghua.iginx.policy.IPolicy;
import cn.edu.tsinghua.iginx.policy.PolicyManager;
import cn.edu.tsinghua.iginx.sql.statement.InsertStatement;
import cn.edu.tsinghua.iginx.sql.statement.Statement;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class InsertGenerator extends AbstractGenerator {

  private static final Logger LOGGER = LoggerFactory.getLogger(InsertGenerator.class);
  private static final InsertGenerator instance = new InsertGenerator();
  private static final IMetaManager metaManager = DefaultMetaManager.getInstance();
  private final IPolicy policy =
      PolicyManager.getInstance()
          .getPolicy(ConfigDescriptor.getInstance().getConfig().getPolicyClassName());

  private InsertGenerator() {
    this.type = GeneratorType.Insert;
  }

  public static InsertGenerator getInstance() {
    return instance;
  }

  @Override
  protected Operator generateRoot(Statement statement) {
    InsertStatement insertStatement = (InsertStatement) statement;

    policy.notify(insertStatement);

    List<String> pathList = new ArrayList<>(insertStatement.getPaths());

    ColumnsInterval columnsInterval =
        new ColumnsInterval(pathList.get(0), pathList.get(pathList.size() - 1));
    KeyInterval keyInterval =
        new KeyInterval(insertStatement.getStartKey(), insertStatement.getEndKey() + 1);

    Map<ColumnsInterval, List<FragmentMeta>> fragments =
        metaManager.getFragmentMapByColumnsIntervalAndKeyInterval(columnsInterval, keyInterval);
    if (fragments.isEmpty()) {
      // on startup
      policy.setNeedReAllocate(false);
      if (metaManager.hasWritableStorageEngines()) {
        Pair<List<FragmentMeta>, List<StorageUnitMeta>> fragmentsAndStorageUnits =
            policy.generateInitialFragmentsAndStorageUnits(insertStatement);
        metaManager.createInitialFragmentsAndStorageUnits(
            fragmentsAndStorageUnits.v, fragmentsAndStorageUnits.k);
      }
      fragments = metaManager.getFragmentMapByColumnsInterval(columnsInterval);
    } else if (policy.isNeedReAllocate()) {
      // on scale-out or any events requiring reallocation
      LOGGER.debug("Trig ReAllocate!");
      Pair<List<FragmentMeta>, List<StorageUnitMeta>> fragmentsAndStorageUnits =
          policy.generateFragmentsAndStorageUnits(insertStatement);
      metaManager.createFragmentsAndStorageUnits(
          fragmentsAndStorageUnits.v, fragmentsAndStorageUnits.k);
    }

    RawData rawData = insertStatement.getRawData();
    List<Insert> insertList = new ArrayList<>();
    fragments.forEach(
        (k, v) ->
            v.forEach(
                fragmentMeta -> {
                  DataView section = InsertSections.of(fragmentMeta, rawData);
                  if (section != null) {
                    insertList.add(new Insert(new FragmentSource(fragmentMeta), section));
                  }
                }));

    List<Source> sources = new ArrayList<>();
    insertList.forEach(operator -> sources.add(new OperatorSource(operator)));
    return new CombineNonQuery(sources);
  }
}
