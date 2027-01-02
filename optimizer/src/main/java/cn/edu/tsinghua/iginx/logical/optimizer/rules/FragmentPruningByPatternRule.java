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

import cn.edu.tsinghua.iginx.engine.shared.operator.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import cn.edu.tsinghua.iginx.logical.optimizer.core.RuleCall;
import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.utils.Pair;
import com.google.auto.service.AutoService;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@AutoService(Rule.class)
public class FragmentPruningByPatternRule extends Rule {
  /*
     该规则是根据Project的Pattern来判断是否需要Fragment，与列裁剪规则有关，
     列裁剪规则裁剪了Project-Fragment中不需要的列，可能导致该Fragment不再需要
  */

  public FragmentPruningByPatternRule() {
    /*
     * we want to match the topology like:
     *          Project
     *              |
     *          Fragment
     */
    // Fragment的检测在matches中进行
    super("FragmentPruningByPatternRule", "ColumnPruningRule", operand(Project.class));
  }

  @Override
  public boolean matches(RuleCall call) {
    Project project = (Project) call.getMatchedRoot();
    if (!(project.getSource() instanceof FragmentSource)) {
      return false;
    }

    if (project.getPatterns().isEmpty()) {
      return findBinaryOperatorUp(call) != null;
    }

    return getValidPatterns(project).size() != project.getPatterns().size();
  }

  @Override
  public void onMatch(RuleCall call) {
    Project project = (Project) call.getMatchedRoot();
    List<String> validPatterns = getValidPatterns(project);
    project.setPatterns(validPatterns);

    if (validPatterns.size() == 0) {
      PruningFragment(call);
    }
  }

  private static List<String> getValidPatterns(Project project) {
    FragmentSource fragmentSource = (FragmentSource) project.getSource();

    List<String> patterns = project.getPatterns();

    ColumnsInterval columnsInterval = fragmentSource.getFragment().getColumnsInterval();
    List<String> validPatterns = new ArrayList<>();
    for (String pattern : patterns) {
      if (columnsInterval.isContainWithoutPrefix(pattern)) {
        validPatterns.add(pattern);
      }
    }
    return validPatterns;
  }

  /**
   * 从查询树中删除Fragment 向上寻找到Binary节点（如Join、Union等），删除这一侧的分支
   *
   * @param call RuleCall上下文
   */
  private void PruningFragment(RuleCall call) {
    Pair<Operator, Operator> pair = findBinaryOperatorUp(call);
    if (pair == null) {
      return;
    }
    Operator curOp = pair.k;
    Operator lastOp = pair.v;

    BinaryOperator binaryOperator = (BinaryOperator) curOp;
    Source savedSource;
    if (((OperatorSource) binaryOperator.getSourceA()).getOperator() == lastOp) {
      savedSource = binaryOperator.getSourceB();
    } else {
      savedSource = binaryOperator.getSourceA();
    }

    Operator parent = call.getParentIndexMap().get(curOp);

    if (parent != null) {
      if (OperatorType.isUnaryOperator(parent.getType())) {
        ((UnaryOperator) parent).setSource(savedSource);
      } else if (OperatorType.isBinaryOperator(parent.getType())) {
        if (((OperatorSource) ((BinaryOperator) parent).getSourceA()).getOperator() == curOp) {
          ((BinaryOperator) parent).setSourceA(savedSource);
        } else {
          ((BinaryOperator) parent).setSourceB(savedSource);
        }
      }
    }
  }

  /**
   * 从查询树中删除Fragment 向上寻找到Binary节点（如Join、Union等），找不到返回null
   *
   * @param call RuleCall上下文
   */
  private Pair<Operator, Operator> findBinaryOperatorUp(RuleCall call) {
    Map<Operator, Operator> parentIndexMap = call.getParentIndexMap();
    Operator curOp = parentIndexMap.get(call.getMatchedRoot());
    Operator lastOp = call.getMatchedRoot();
    if (curOp == null) {
      return null;
    }
    while (!OperatorType.isBinaryOperator(curOp.getType())) {
      lastOp = curOp;
      curOp = parentIndexMap.get(curOp);
      if (curOp == null) {
        return null;
      }
    }
    // The last empty scan is still an input of the SQL join, not a redundant fragment.
    if (curOp instanceof AbstractJoin && ((AbstractJoin) curOp).getJoinLogicalSchema() != null) {
      return null;
    }
    return new Pair<>(curOp, lastOp);
  }
}
