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

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.operator.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.logical.optimizer.core.RuleCall;
import com.google.auto.service.AutoService;
import java.util.*;

@AutoService(Rule.class)
public class FilterPushIntoJoinConditionRule extends Rule {
  private static final Set<OperatorType> validOps =
      new HashSet<>(Arrays.asList(OperatorType.InnerJoin, OperatorType.CrossJoin));

  public FilterPushIntoJoinConditionRule() {
    /*
     * we want to match the topology like:
     *        Select
     *         |
     *   CrossJoin/InnerJoin
     */
    super(
        "FilterPushIntoJoinConditionRule",
        "FilterPushDownRule",
        operand(Select.class, operand(AbstractJoin.class, any(), any())));
  }

  @Override
  public boolean matches(RuleCall call) {
    Select select = (Select) call.getMatchedRoot();
    AbstractJoin join = (AbstractJoin) call.getChildrenIndex().get(select).get(0);

    return validOps.contains(join.getType())
        && JoinFilterUtils.conjuncts(select.getFilter()).stream()
            .anyMatch(f -> JoinFilterUtils.target(join, f) != JoinFilterUtils.Target.KEEP);
  }

  @Override
  public void onMatch(RuleCall call) {
    Select select = (Select) call.getMatchedRoot();
    AbstractJoin join = (AbstractJoin) call.getChildrenIndex().get(select).get(0);

    List<Filter> pushed = new ArrayList<>();
    List<Filter> remaining = new ArrayList<>();
    for (Filter filter : JoinFilterUtils.conjuncts(select.getFilter())) {
      if (JoinFilterUtils.target(join, filter) == JoinFilterUtils.Target.KEEP) {
        remaining.add(filter);
      } else {
        pushed.add(filter);
      }
    }
    Filter condition = pushed.size() == 1 ? pushed.get(0) : new AndFilter(pushed);
    InnerJoin innerJoin;
    if (join.getType() == OperatorType.CrossJoin) {
      innerJoin =
          join.copySchemaTo(
              new InnerJoin(
                  join.getSourceA(),
                  join.getSourceB(),
                  join.getPrefixA(),
                  join.getPrefixB(),
                  condition,
                  new ArrayList<>()));
      innerJoin.setExtraJoinPrefix(join.getExtraJoinPrefix());
    } else {
      innerJoin = (InnerJoin) join;
      innerJoin.setFilter(FilterUtils.combineTwoFilter(innerJoin.getFilter(), condition));
    }
    innerJoin.reChooseJoinAlg();
    innerJoin.setTagFilter(select.getTagFilter());
    if (remaining.isEmpty()) {
      call.transformTo(innerJoin);
    } else {
      select.setFilter(new AndFilter(remaining));
      select.setSource(new OperatorSource(innerJoin));
      call.transformTo(select);
    }
  }
}
