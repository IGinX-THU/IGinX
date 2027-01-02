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
package cn.edu.tsinghua.iginx.logical.optimizer.rbo;

import cn.edu.tsinghua.iginx.engine.logical.utils.OperatorUtils;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.storage.domain.Column;
import cn.edu.tsinghua.iginx.engine.physical.storage.execute.StoragePhysicalTaskExecutor;
import cn.edu.tsinghua.iginx.engine.shared.function.system.utils.ValueUtils;
import cn.edu.tsinghua.iginx.engine.shared.operator.AbstractJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.JoinLogicalSchema;
import cn.edu.tsinghua.iginx.engine.shared.operator.MarkJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.OuterJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.ShowColumns;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OuterJoinType;
import cn.edu.tsinghua.iginx.engine.shared.source.GlobalSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.Rule;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Validate SQL JOIN dependencies before calling optimizer extension rules. */
final class JoinRuleGuard {
  private static final Logger LOGGER = LoggerFactory.getLogger(JoinRuleGuard.class);

  private JoinRuleGuard() {}

  static boolean allows(
      Rule rule, Operator operator, Map<Operator, Operator> parents, List<Operator> children) {
    // The extension compares projected columns but skips residual WHERE dependencies.
    if ("OuterJoinEliminateRule".equals(rule.getRuleName())) {
      return canEliminate(operator, parents) && hasValidOnColumns((OuterJoin) operator);
    }
    // The aggregate extension dereferences input prefixes inside matches().
    return !"AggPushDownJoinRule".equals(rule.getClass().getSimpleName())
        || children == null
        || children.size() != 1
        || !requiresJoinOutput(operator, children.get(0));
  }

  // The extension builds grouping keys from ON paths and does not expand wildcards.
  // USING/NATURAL and COUNT(*) need the result schema produced by the JOIN itself.
  static boolean requiresJoinOutput(Operator aggregate, Operator input) {
    if (!(input instanceof AbstractJoin)) {
      return false;
    }
    AbstractJoin join = (AbstractJoin) input;
    if (join.getPrefixA() == null || join.getPrefixB() == null) {
      // A multi-table intermediate or anonymous subquery has no single source prefix.
      return true;
    }
    JoinLogicalSchema schema = join.getJoinLogicalSchema();
    return schema != null
        && (schema.getOnPaths().isEmpty()
            || OperatorUtils.getFunctionCallList(aggregate).stream()
                .flatMap(call -> call.getParams().getPaths().stream())
                .anyMatch(path -> path.contains("*")));
  }

  // A removed join never binds its physical headers. Only allow that rewrite
  // when both ON columns are known to exist and are comparable. Otherwise let
  // normal binding distinguish missing tables, missing columns and type errors.
  private static boolean hasValidOnColumns(OuterJoin join) {
    JoinLogicalSchema schema = join.getJoinLogicalSchema();
    if (schema == null || !schema.canProbeOnPaths(join.getPrefixA(), join.getPrefixB())) {
      return false;
    }
    ShowColumns lookup =
        new ShowColumns(new GlobalSource(), schema.getOnPaths(), null, Integer.MAX_VALUE, 0);
    Map<String, DataType> types = new HashMap<>();
    try {
      Iterator<Column> columns = StoragePhysicalTaskExecutor.getInstance().iterateColumns(lookup);
      while (columns.hasNext()) {
        Column column = columns.next();
        if (!schema.getOnPaths().contains(column.getPath())) {
          continue;
        }
        if ((column.getTags() != null && !column.getTags().isEmpty())
            || types.put(column.getPath(), column.getDataType()) != null) {
          return false;
        }
      }
    } catch (PhysicalException | RuntimeException e) {
      LOGGER.debug("Could not verify ON columns for outer join elimination", e);
      return false;
    }
    if (types.size() != 2) {
      return false;
    }
    Iterator<DataType> pair = types.values().iterator();
    DataType a = pair.next();
    DataType b = pair.next();
    return a == b || (ValueUtils.isNumericType(a) && ValueUtils.isNumericType(b));
  }

  static boolean canEliminate(Operator operator, Map<Operator, Operator> parentIndex) {
    if (!(operator instanceof OuterJoin)) {
      return false;
    }
    OuterJoin join = (OuterJoin) operator;
    // Removing the join would also remove common-column validation and the
    // merged projection. Only a known, preserved input can replace a join.
    if (join.isNaturalJoin()
        || !join.getJoinColumns().isEmpty()
        || join.isJoinByKey()
        || join.getOuterJoinType() == OuterJoinType.FULL) {
      return false;
    }
    boolean left = join.getOuterJoinType() == OuterJoinType.LEFT;
    String prefix = left ? join.getPrefixA() : join.getPrefixB();
    if (prefix == null) {
      return false;
    }
    Operator child = operator;
    for (Operator parent = parentIndex.get(child);
        parent != null;
        parent = parentIndex.get(child)) {
      if (parent.getType() == OperatorType.Distinct) {
        return true;
      }
      if (parent instanceof MarkJoin) {
        // Only the right input is tested for existence. Left duplicates remain observable.
        MarkJoin mark = (MarkJoin) parent;
        return mark.getSourceB() instanceof OperatorSource
            && ((OperatorSource) mark.getSourceB()).getOperator() == child;
      }
      // A residual predicate may read the eliminated side. LIMIT and aggregates
      // also observe multiplicity before a subsequent DISTINCT.
      switch (parent.getType()) {
        case Project:
          // Match a whole path prefix: a.* must not cover ba.v.
          for (String pattern : ((Project) parent).getPatterns()) {
            if (!pattern.startsWith(prefix + ".")) {
              return false;
            }
          }
          child = parent;
          break;
        case Reorder:
        case Rename:
        case ProjectKey:
        case RemoveNullColumn:
          child = parent;
          break;
        default:
          return false;
      }
    }
    return false;
  }
}
