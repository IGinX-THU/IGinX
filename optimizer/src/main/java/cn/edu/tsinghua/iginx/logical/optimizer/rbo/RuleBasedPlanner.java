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
import cn.edu.tsinghua.iginx.engine.shared.operator.AbstractJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.JoinLogicalSchema;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.operator.visitor.IndexVisitor;
import cn.edu.tsinghua.iginx.logical.optimizer.core.Operand;
import cn.edu.tsinghua.iginx.logical.optimizer.core.Planner;
import cn.edu.tsinghua.iginx.logical.optimizer.core.RuleCall;
import cn.edu.tsinghua.iginx.logical.optimizer.core.iterator.DeepFirstIterator;
import cn.edu.tsinghua.iginx.logical.optimizer.core.iterator.LeveledIterator;
import cn.edu.tsinghua.iginx.logical.optimizer.core.iterator.MatchOrder;
import cn.edu.tsinghua.iginx.logical.optimizer.core.iterator.ReverseDeepFirstIterator;
import cn.edu.tsinghua.iginx.logical.optimizer.core.iterator.ReverseLeveledIterator;
import cn.edu.tsinghua.iginx.logical.optimizer.core.iterator.TreeIterator;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.Rule;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.RuleCollection;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.RuleStrategy;
import java.util.*;

public class RuleBasedPlanner implements Planner {

  private Operator root;

  private final RuleCollection ruleCollection = RuleCollection.INSTANCE;

  private Map<Operator, Operator> parentIndex;
  private Map<Operator, List<Operator>> childrenIndex;

  private int matchCount = 0;
  private int matchLimit = Integer.MAX_VALUE;

  private final long startTime = System.currentTimeMillis();
  private long limitTime = Long.MAX_VALUE;

  private MatchOrder matchOrder = MatchOrder.DeepFirst;

  @Override
  public void unbanRule(Rule rule) {
    ruleCollection.unbanRule(rule);
  }

  @Override
  public void unbanRuleCollection(List<Rule> rules) {
    ruleCollection.unbanRules(rules);
  }

  @Override
  public void setRoot(Operator root) {
    this.root = root;
    updateIndex();
  }

  @Override
  public void setMatchLimit(int matchLimit) {
    this.matchLimit = matchLimit;
  }

  @Override
  public void setLimitTime(long limitTime) {
    this.limitTime = limitTime;
  }

  @Override
  public void setMatchOrder(MatchOrder matchOrder) {
    this.matchOrder = matchOrder;
  }

  @Override
  public Operator findBest() {
    Set<Rule> onceRules = new HashSet<>(); // 一次性规则执行后加入此集合，不再执行
    boolean hasMatched;
    while (!reachLimit()) {
      TreeIterator treeIt = getTreeIterator();
      hasMatched = false;
      while (treeIt.hasNext()) {
        Operator op = treeIt.next();
        Iterator<Rule> rulesIt = ruleCollection.iterator();
        while (rulesIt.hasNext()) {
          Rule rule = rulesIt.next();

          if (rule.getStrategy() == RuleStrategy.ONCE) {
            if (onceRules.contains(rule)) {
              continue;
            } else {
              onceRules.add(rule);
            }
          }

          Operand expected = rule.getOperand();

          if (!matchOperand(expected, op)) {
            continue;
          }

          // The extension's OuterJoinEliminateRule dereferences a null parent at the root.
          // Only DISTINCT and IN/EXISTS can make that rule applicable in the first place.
          if ("OuterJoinEliminateRule".equals(rule.getRuleName())
              && !hasEliminationAncestor(op, parentIndex)) {
            continue;
          }
          // The extension already calls startsWith(prefix) in matches(), before onMatch().
          if ("AggPushDownJoinRule".equals(rule.getClass().getSimpleName())) {
            List<Operator> children = childrenIndex.get(op);
            if (children != null
                && children.size() == 1
                && requiresJoinOutput(op, children.get(0))) {
              continue;
            }
          }
          RuleCall ruleCall = new RBORuleCall(op, parentIndex, childrenIndex, this);
          if (!rule.matches(ruleCall)) {
            continue;
          }

          rule.onMatch(ruleCall);
          matchCount++;

          treeIt = getTreeIterator();
          updateIndex();
          hasMatched = true;
          break;
        }
      }
      if (!hasMatched) {
        break;
      }
    }
    return root;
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

  static boolean hasEliminationAncestor(Operator operator, Map<Operator, Operator> parentIndex) {
    for (Operator parent = parentIndex.get(operator);
        parent != null;
        parent = parentIndex.get(parent)) {
      if (parent.getType() == OperatorType.Distinct || parent.getType() == OperatorType.MarkJoin) {
        return true;
      }
      if (OperatorType.isBinaryOperator(parent.getType())) {
        break;
      }
    }
    return false;
  }

  private boolean matchOperand(Operand expected, Operator actual) {
    if (expected == Operand.ANY_OPERAND) {
      return true;
    }
    if (!expected.matches(actual)) {
      return false;
    }
    List<Operand> expectedChildren = expected.getChildren();
    List<Operator> actualChildren = childrenIndex.get(actual);

    int expectedChildrenSize = expectedChildren.size();
    int actualChildrenSize = actualChildren == null ? 0 : actualChildren.size();
    if (expectedChildrenSize != actualChildrenSize) {
      return false;
    }

    for (int i = 0; i < expectedChildrenSize; i++) {
      Operand expectedChild = expectedChildren.get(i);
      Operator actualChild = actualChildren.get(i);
      if (!matchOperand(expectedChild, actualChild)) {
        return false;
      }
    }
    return true;
  }

  private void updateIndex() {
    IndexVisitor visitor = new IndexVisitor();
    root.accept(visitor);
    this.parentIndex = visitor.getParentMap();
    this.childrenIndex = visitor.getChildrenMap();
  }

  private boolean reachLimit() {
    long currentTime = System.currentTimeMillis();
    return matchCount >= matchLimit || currentTime - startTime >= limitTime;
  }

  private TreeIterator getTreeIterator() {
    switch (matchOrder) {
      case DeepFirst:
        return new DeepFirstIterator(root);
      case ReverseDeepFirst:
        return new ReverseDeepFirstIterator(root);
      case ReverseLeveled:
        return new ReverseLeveledIterator(root);
      case Leveled:
      default:
        return new LeveledIterator(root);
    }
  }
}
