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
package cn.edu.tsinghua.iginx.logical.optimizer.rules;

import cn.edu.tsinghua.iginx.engine.logical.utils.LogicalFilterUtils;
import cn.edu.tsinghua.iginx.engine.logical.utils.OperatorUtils;
import cn.edu.tsinghua.iginx.engine.shared.operator.AbstractJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.InnerJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.JoinLogicalSchema;
import cn.edu.tsinghua.iginx.engine.shared.operator.JoinLogicalSchema.Origin;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import java.util.ArrayList;
import java.util.List;

/** Classify complete predicates without distributing OR over AND or descending into NOT. */
final class JoinFilterUtils {
  private JoinFilterUtils() {}

  enum Target {
    LEFT,
    RIGHT,
    CROSS_INPUT,
    KEEP
  }

  // A child Select can move further down, so its presence cannot guard a fixed-point rule.
  // Mark the remaining conjunction locally, keeping the original OR for exact evaluation.
  static final class Prefiltered extends AndFilter {
    Prefiltered(List<Filter> remaining) {
      super(remaining);
    }

    @Override
    public Filter copy() {
      return new Prefiltered(((AndFilter) super.copy()).getChildren());
    }
  }

  static Filter residual(List<Filter> remaining, boolean prefiltered) {
    if (remaining.isEmpty()) {
      return null;
    }
    return prefiltered ? new Prefiltered(remaining) : new AndFilter(remaining);
  }

  static List<Filter> conjuncts(Filter filter) {
    List<Filter> result = new ArrayList<>();
    if (filter instanceof AndFilter) {
      for (Filter child : ((AndFilter) filter).getChildren()) {
        result.addAll(conjuncts(child));
      }
    } else if (filter != null) {
      result.add(filter);
    }
    return result;
  }

  static Target target(AbstractJoin join, Filter filter) {
    if (filter instanceof ValueFilter) {
      ValueFilter value = (ValueFilter) filter;
      return value.getValue().isNull() ? Target.KEEP : target(join, value.getPath());
    }
    if (filter instanceof PathFilter) {
      PathFilter path = (PathFilter) filter;
      Target a = target(join, path.getPathA());
      Target b = target(join, path.getPathB());
      if (a == Target.KEEP || b == Target.KEEP) {
        return Target.KEEP;
      }
      return a == b ? a : Target.CROSS_INPUT;
    }
    if (!isPlainInnerJoin(join)) {
      return Target.KEEP;
    }
    if (filter instanceof InFilter) {
      InFilter in = (InFilter) filter;
      if (in.getInOp().isNotOp()
          || in.getValues().isEmpty()
          || in.getValues().stream().anyMatch(v -> v == null || v.isNull())) {
        return Target.KEEP;
      }
      return target(join, in.getPath());
    }
    if (filter instanceof OrFilter || filter instanceof AndFilter) {
      List<Filter> children =
          filter instanceof OrFilter
              ? ((OrFilter) filter).getChildren()
              : ((AndFilter) filter).getChildren();
      Target result = null;
      for (Filter child : children) {
        Target side = target(join, child);
        if (side == Target.KEEP) {
          return Target.KEEP;
        }
        result = result == null || result == side ? side : Target.CROSS_INPUT;
      }
      return result == null ? Target.KEEP : result;
    }
    return Target.KEEP;
  }

  static boolean isPlainInnerJoin(AbstractJoin join) {
    if (!(join instanceof InnerJoin)) {
      return false;
    }
    InnerJoin inner = (InnerJoin) join;
    return !inner.isNaturalJoin()
        && !inner.isJoinByKey()
        && inner.getJoinColumns().isEmpty()
        && inner.getExtraJoinPrefix().isEmpty()
        && inner.getFilter() != null;
  }

  static boolean addPrefilters(
      AbstractJoin join, Filter filter, List<Filter> left, List<Filter> right) {
    boolean pushedLeft = addPrefilter(join, filter, Target.LEFT, left);
    boolean pushedRight = addPrefilter(join, filter, Target.RIGHT, right);
    return pushedLeft || pushedRight;
  }

  // Only called for a validated AND/OR tree. Replacing other inputs by TRUE weakens
  // each branch; a branch with no local restriction makes the whole OR useless.
  private static boolean addPrefilter(
      AbstractJoin join, Filter filter, Target input, List<Filter> pushed) {
    Filter projection =
        LogicalFilterUtils.transform(
            filter,
            f -> {
              if (f instanceof AndFilter || f instanceof OrFilter) {
                return f;
              }
              return target(join, f) == input ? f.copy() : new BoolFilter(true);
            });
    Filter necessary = LogicalFilterUtils.mergeTrue(projection);
    if (necessary instanceof BoolFilter) {
      return false;
    }
    pushed.add(necessary);
    return true;
  }

  private static Target target(AbstractJoin join, String path) {
    JoinLogicalSchema schema = join.getJoinLogicalSchema();
    if (schema == null) {
      // Decorrelation creates an INNER without a FROM schema. Only move a comparison
      // when its exact projected path belongs to one input (e.g. EXISTS in TPC-H Q4).
      if (!isPlainInnerJoin(join)
          || path.contains("*")
          || path.endsWith(".key")
          || !(join.getSourceA() instanceof OperatorSource)
          || !(join.getSourceB() instanceof OperatorSource)) {
        return Target.KEEP;
      }
      List<String> left =
          OperatorUtils.findPathList(((OperatorSource) join.getSourceA()).getOperator());
      List<String> right =
          OperatorUtils.findPathList(((OperatorSource) join.getSourceB()).getOperator());
      if (left.contains(path) && right.stream().noneMatch(p -> StringUtils.match(path, p))) {
        return Target.LEFT;
      }
      if (right.contains(path) && left.stream().noneMatch(p -> StringUtils.match(path, p))) {
        return Target.RIGHT;
      }
      return Target.KEEP;
    }
    Origin origin = schema.originOf(path);
    if (origin == Origin.LEFT) {
      return Target.LEFT;
    }
    if (origin == Origin.RIGHT) {
      return Target.RIGHT;
    }
    return Target.KEEP;
  }
}
