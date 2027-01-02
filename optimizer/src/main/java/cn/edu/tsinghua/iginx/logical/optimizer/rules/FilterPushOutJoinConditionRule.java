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
import cn.edu.tsinghua.iginx.engine.shared.operator.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.BoolFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.FilterType;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.OrFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OuterJoinType;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.logical.optimizer.core.RuleCall;
import com.google.auto.service.AutoService;
import java.util.*;

@AutoService(Rule.class)
public class FilterPushOutJoinConditionRule extends Rule {
  private static final Set<OperatorType> validOps =
      new HashSet<>(
          Arrays.asList(
              OperatorType.InnerJoin,
              OperatorType.OuterJoin,
              OperatorType.MarkJoin,
              OperatorType.SingleJoin));

  public FilterPushOutJoinConditionRule() {
    /*
     * we want to match the topology like:
     *    Inner/Outer/Mark/Single Join
     *       /       \
     *    any        any
     */
    super(
        "FilterPushOutJoinConditionRule",
        "FilterPushDownRule",
        operand(AbstractJoin.class, any(), any()));
  }

  @Override
  public boolean matches(RuleCall call) {
    AbstractJoin join = (AbstractJoin) call.getMatchedRoot();

    if (join instanceof MarkJoin
        || !validOps.contains(join.getType())
        || getJoinFilter(join) instanceof JoinFilterUtils.Prefiltered) {
      return false;
    }

    List<Filter> pushFilterA = new ArrayList<>(),
        pushFilterB = new ArrayList<>(),
        remainFilter = new ArrayList<>();
    boolean prefiltered = false;

    if (join instanceof SingleJoin) {
      // The left side of a correlated join is preserved.
      List<String> rightPatterns =
          OperatorUtils.findPathList(((OperatorSource) join.getSourceB()).getOperator());
      for (Filter filter : LogicalFilterUtils.splitFilter(getJoinFilter(join))) {
        Filter right = LogicalFilterUtils.getSubFilterFromPatterns(filter.copy(), rightPatterns);
        if (right.getType() != FilterType.Bool) {
          pushFilterB.add(right);
        }
        if (!filter.equals(right)) {
          remainFilter.add(filter);
        }
      }
    } else {
      OuterJoinType outer =
          join instanceof OuterJoin ? ((OuterJoin) join).getOuterJoinType() : null;
      for (Filter filter : JoinFilterUtils.conjuncts(getJoinFilter(join))) {
        JoinFilterUtils.Target target = JoinFilterUtils.target(join, filter);
        // An ON predicate may only move to a non-preserved input.
        if (target == JoinFilterUtils.Target.LEFT
            && (outer == null || outer == OuterJoinType.RIGHT)) {
          pushFilterA.add(filter);
        } else if (target == JoinFilterUtils.Target.RIGHT
            && (outer == null || outer == OuterJoinType.LEFT)) {
          pushFilterB.add(filter);
        } else {
          if (target == JoinFilterUtils.Target.CROSS_INPUT && filter instanceof OrFilter) {
            prefiltered |= JoinFilterUtils.addPrefilters(join, filter, pushFilterA, pushFilterB);
          }
          remainFilter.add(filter);
        }
      }
    }

    if (pushFilterA.isEmpty() && pushFilterB.isEmpty()) {
      return false;
    }

    Filter residual = JoinFilterUtils.residual(remainFilter, prefiltered);
    call.setContext(new Object[] {pushFilterA, pushFilterB, residual});

    return true;
  }

  @Override
  public void onMatch(RuleCall call) {
    List<Filter> pushFilterA = (List<Filter>) ((Object[]) call.getContext())[0];
    List<Filter> pushFilterB = (List<Filter>) ((Object[]) call.getContext())[1];
    Filter remainFilter = (Filter) ((Object[]) call.getContext())[2];

    AbstractJoin join = (AbstractJoin) call.getMatchedRoot();

    if (!pushFilterA.isEmpty()) {
      join.setSourceA(
          new OperatorSource(
              new Select(join.getSourceA(), new AndFilter(pushFilterA), getJoinTagFilter(join))));
    }
    if (!pushFilterB.isEmpty()) {
      join.setSourceB(
          new OperatorSource(
              new Select(join.getSourceB(), new AndFilter(pushFilterB), getJoinTagFilter(join))));
    }

    if (remainFilter == null && JoinFilterUtils.isPlainInnerJoin(join)) {
      join =
          join.copySchemaTo(
              new CrossJoin(
                  join.getSourceA(),
                  join.getSourceB(),
                  join.getPrefixA(),
                  join.getPrefixB(),
                  join.getExtraJoinPrefix()));
    } else {
      setJoinFilter(join, remainFilter == null ? new BoolFilter(true) : remainFilter);
    }
    reChooseJoinAlg(join);
    call.transformTo(join);
  }

  private Filter getJoinFilter(AbstractJoin join) {
    switch (join.getType()) {
      case InnerJoin:
        return ((InnerJoin) join).getFilter();
      case OuterJoin:
        return ((OuterJoin) join).getFilter();
      case MarkJoin:
        return ((MarkJoin) join).getFilter();
      case SingleJoin:
        return ((SingleJoin) join).getFilter();
    }
    throw new IllegalArgumentException("Invalid join type: " + join.getType());
  }

  private void setJoinFilter(AbstractJoin join, Filter filter) {
    switch (join.getType()) {
      case InnerJoin:
        ((InnerJoin) join).setFilter(filter);
        return;
      case OuterJoin:
        ((OuterJoin) join).setFilter(filter);
        return;
      case MarkJoin:
        ((MarkJoin) join).setFilter(filter);
        return;
      case SingleJoin:
        ((SingleJoin) join).setFilter(filter);
        return;
    }
    throw new IllegalArgumentException("Invalid join type: " + join.getType());
  }

  private TagFilter getJoinTagFilter(AbstractJoin join) {
    switch (join.getType()) {
      case InnerJoin:
        return ((InnerJoin) join).getTagFilter();
      case OuterJoin:
        return null;
      case MarkJoin:
        return ((MarkJoin) join).getTagFilter();
      case SingleJoin:
        return ((SingleJoin) join).getTagFilter();
    }
    throw new IllegalArgumentException("Invalid join type: " + join.getType());
  }

  private void reChooseJoinAlg(AbstractJoin join) {
    switch (join.getType()) {
      case InnerJoin:
        ((InnerJoin) join).reChooseJoinAlg();
        return;
      case OuterJoin:
        ((OuterJoin) join).reChooseJoinAlg();
        return;
      case MarkJoin:
        ((MarkJoin) join).reChooseJoinAlg();
        return;
      case SingleJoin:
        ((SingleJoin) join).reChooseJoinAlg();
        return;
    }
  }
}
