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
import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.operator.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.operator.visitor.OperatorVisitor;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.logical.optimizer.core.RuleCall;
import cn.edu.tsinghua.iginx.metadata.IMetaManager;
import cn.edu.tsinghua.iginx.metadata.MetaManagerWrapper;
import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.metadata.utils.FragmentUtils;
import cn.edu.tsinghua.iginx.utils.Pair;
import com.google.auto.service.AutoService;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

@AutoService(Rule.class)
public class FragmentPruningByFilterRule extends Rule {

  public FragmentPruningByFilterRule() {
    /*
     * we want to match the topology like:
     *          Select
     *            |
     *           Any
     */
    super(
        "FragmentPruningByFilterRule",
        "FragmentPruningByFilterRule",
        operand(Select.class, any()),
        1,
        RuleStrategy.FIXED_POINT);
  }

  private static final IMetaManager metaManager = MetaManagerWrapper.getInstance();

  private static final List<Predicate<Operator>> onlyHasProjectAndJoinByKeyAndUnionConditions =
      new ArrayList<>();

  static {
    onlyHasProjectAndJoinByKeyAndUnionConditions.add(op -> op.getType() == OperatorType.Project);
    onlyHasProjectAndJoinByKeyAndUnionConditions.add(
        op -> op.getType() == OperatorType.Join && ((Join) op).getJoinBy().equals(Constants.KEY));
    onlyHasProjectAndJoinByKeyAndUnionConditions.add(op -> op.getType() == OperatorType.Union);
    onlyHasProjectAndJoinByKeyAndUnionConditions.add(op -> op.getType() == OperatorType.PathUnion);
  }

  /**
   * 判断是否匹配，如果有以下情况，则不匹配： (1) Select Operator的子树中包含非Project、Join(ByKey)、Union、PathUnion节点，子树包含子查询
   * (2) Select Operator没有keyFilter
   *
   * @param call RuleCall上下文
   * @return 是否匹配
   */
  @Override
  public boolean matches(RuleCall call) {
    Select selectOperator = (Select) call.getMatchedRoot();

    // 如果Select Operator的子树中包含非Project、Join(ByKey)、Union、PathUnion节点，那么无法进行优化，直接返回
    // 无法优化的情况有(1)Select Operator下含有子查询，(2)含有OUTER JOIN、INNER JOIN等会消除Key列的JOIN操作，在此排除。
    final boolean[] res = {true};
    Predicate<Operator> condition =
        operator ->
            onlyHasProjectAndJoinByKeyAndUnionConditions.stream()
                .anyMatch(innerCondition -> innerCondition.test(operator));

    Operator selectChild = ((OperatorSource) selectOperator.getSource()).getOperator();

    selectChild.accept(
        new OperatorVisitor() {
          @Override
          public void visit(UnaryOperator unaryOperator) {
            res[0] = res[0] && condition.test(unaryOperator);
          }

          @Override
          public void visit(BinaryOperator binaryOperator) {
            res[0] = res[0] && condition.test(binaryOperator);
          }

          @Override
          public void visit(MultipleOperator multipleOperator) {
            res[0] = res[0] && condition.test(multipleOperator);
          }
        });

    List<String> pathList = OperatorUtils.findPathList(selectOperator);
    List<KeyRange> keyRanges =
        LogicalFilterUtils.getKeyRangesFromFilter(selectOperator.getFilter());

    ColumnsInterval columnsInterval = null;
    if (!pathList.isEmpty()) {
      columnsInterval =
          new ColumnsInterval(pathList.get(0), pathList.get(pathList.size() - 1) + "~");
    }

    final boolean[] hasInvalidFragment = {false};
    ColumnsInterval finalColumnsInterval = columnsInterval;
    selectChild.accept(
        new OperatorVisitor() {
          @Override
          public void visit(UnaryOperator unaryOperator) {
            if (unaryOperator instanceof Project
                && unaryOperator.getSource() instanceof FragmentSource) {
              FragmentMeta fragmentMeta =
                  ((FragmentSource) unaryOperator.getSource()).getFragment();
              hasInvalidFragment[0] =
                  hasInvalidFragment[0]
                      || !fragmentMeta.isValid()
                      || !FragmentUtils.mayMatchKeys(fragmentMeta, keyRanges)
                      || (finalColumnsInterval != null
                          && !fragmentMeta.getColumnsInterval().isIntersect(finalColumnsInterval));
            }
          }

          @Override
          public void visit(BinaryOperator binaryOperator) {}

          @Override
          public void visit(MultipleOperator multipleOperator) {}
        });

    if (!res[0] || !hasInvalidFragment[0] || pathList.isEmpty()) {
      return false;
    }
    // 如果没有Fragment可以保留，则无法改写
    Predicate<FragmentMeta> isRemaining = getRemainingFragments(selectOperator);
    return getFragmentMap(pathList).values().stream().flatMap(List::stream).anyMatch(isRemaining);
  }

  @Override
  public void onMatch(RuleCall call) {
    Select selectOperator = (Select) call.getMatchedRoot();
    List<String> pathList = OperatorUtils.findPathList(selectOperator);
    Pair<Map<KeyInterval, List<FragmentMeta>>, List<FragmentMeta>> pair =
        FragmentUtils.keyFromColumnsIntervalToKeyInterval(getFragmentMap(pathList));
    Map<KeyInterval, List<FragmentMeta>> fragments = pair.k;
    List<FragmentMeta> dummyFragments = pair.v;

    Predicate<FragmentMeta> isRemaining = getRemainingFragments(selectOperator);

    // 将符合Key范围的Fragment Project节点用Join(ByKey)合成一个新的子树并设置为Select Operator的子节点
    List<Operator> unionList = new ArrayList<>();
    fragments.forEach(
        (k, v) -> {
          List<Operator> joinList = new ArrayList<>();
          v.forEach(
              meta -> {
                if (isRemaining.test(meta)) {
                  ColumnsInterval metaColumnsInterval = meta.getColumnsInterval();
                  List<String> validPaths = new ArrayList<>();
                  for (String path : pathList) {
                    if (metaColumnsInterval.isContainWithoutPrefix(path)) {
                      validPaths.add(path);
                    }
                  }

                  joinList.add(
                      new Project(
                          new FragmentSource(meta), validPaths, selectOperator.getTagFilter()));
                }
              });
          Operator operator = OperatorUtils.joinOperatorsByTime(joinList);
          if (operator != null) {
            unionList.add(operator);
          }
        });

    Operator root = OperatorUtils.unionOperators(unionList);
    if (!dummyFragments.isEmpty()) {
      List<Operator> joinList = new ArrayList<>();
      dummyFragments.forEach(
          meta -> {
            if (isRemaining.test(meta)) {
              joinList.add(
                  new Project(new FragmentSource(meta), pathList, selectOperator.getTagFilter()));
            }
          });
      if (root != null) {
        joinList.add(root);
      }
      root = OperatorUtils.joinOperatorsByTime(joinList);
    }
    if (root != null) {
      call.transformTo(
          new Select(
              new OperatorSource(root), selectOperator.getFilter(), selectOperator.getTagFilter()));
    }
  }

  private static Map<ColumnsInterval, List<FragmentMeta>> getFragmentMap(List<String> pathList) {
    return metaManager.getFragmentMapByColumnsInterval(
        new ColumnsInterval(pathList.get(0), pathList.get(pathList.size() - 1)), true);
  }

  /** 子树中符合Key范围的Fragment。Select下推到PathUnion或Join之下后，子树只包含部分Fragment，不能引入其他Select已经读取的Fragment */
  private static Predicate<FragmentMeta> getRemainingFragments(Select select) {
    List<KeyRange> keyRanges = LogicalFilterUtils.getKeyRangesFromFilter(select.getFilter());
    Set<FragmentMeta> fragments = new HashSet<>();
    select.accept(
        new OperatorVisitor() {
          @Override
          public void visit(UnaryOperator unaryOperator) {
            if (unaryOperator.getSource() instanceof FragmentSource) {
              fragments.add(((FragmentSource) unaryOperator.getSource()).getFragment());
            }
          }

          @Override
          public void visit(BinaryOperator binaryOperator) {}

          @Override
          public void visit(MultipleOperator multipleOperator) {}
        });
    return meta ->
        fragments.contains(meta) && meta.isValid() && FragmentUtils.mayMatchKeys(meta, keyRanges);
  }
}
