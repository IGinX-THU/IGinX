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
package cn.edu.tsinghua.iginx.engine.logical.utils;

import static cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils.*;
import static cn.edu.tsinghua.iginx.engine.shared.Constants.KEY;
import static cn.edu.tsinghua.iginx.engine.shared.function.system.ArithmeticExpr.ARITHMETIC_EXPR;
import static cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType.isBinaryOperator;
import static cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType.isMultipleOperator;
import static cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType.isUnaryOperator;

import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionCall;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionParams;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionUtils;
import cn.edu.tsinghua.iginx.engine.shared.function.manager.FunctionManager;
import cn.edu.tsinghua.iginx.engine.shared.operator.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.BoolFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.FilterType;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.JoinAlgType;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OuterJoinType;
import cn.edu.tsinghua.iginx.engine.shared.source.ConstantSource;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import cn.edu.tsinghua.iginx.engine.shared.source.SourceType;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

public class OperatorUtils {

  public static Operator unionOperators(List<Operator> operators) {
    if (operators == null || operators.isEmpty()) return null;
    if (operators.size() == 1) return operators.get(0);
    Operator union = operators.get(0);
    for (int i = 1; i < operators.size(); i++) {
      union = new PathUnion(new OperatorSource(union), new OperatorSource(operators.get(i)));
    }
    return union;
  }

  public static Operator joinOperatorsByTime(List<Operator> operators) {
    return joinOperators(operators, KEY);
  }

  public static Operator joinOperators(List<? extends Operator> operators, String joinBy) {
    if (operators == null || operators.isEmpty()) return null;
    if (operators.size() == 1) return operators.get(0);
    Operator join = operators.get(0);
    for (int i = 1; i < operators.size(); i++) {
      join = new Join(new OperatorSource(join), new OperatorSource(operators.get(i)), joinBy);
    }
    return join;
  }

  public static List<String> findPathList(Operator operator) {
    List<String> pathList = new ArrayList<>();
    if (operator.getType() == OperatorType.Project) {
      Project project = (Project) operator;
      pathList.addAll(project.getPatterns());
      return pathList.stream().distinct().collect(Collectors.toList());
    } else if (operator.getType() == OperatorType.Reorder) {
      Reorder reorder = (Reorder) operator;
      pathList.addAll(reorder.getPatterns());
      return pathList.stream().distinct().collect(Collectors.toList());
    } else if (OperatorType.isHasFunction(operator.getType())) {
      pathList.addAll(FunctionUtils.getFunctionsFullPath(operator));
      if (operator.getType() == OperatorType.GroupBy) {
        pathList.addAll(((GroupBy) operator).getGroupByCols());
      }
      return pathList.stream().distinct().collect(Collectors.toList());
    }

    if (OperatorType.isUnaryOperator(operator.getType())) {
      AbstractUnaryOperator unaryOperator = (AbstractUnaryOperator) operator;
      if (unaryOperator.getSource().getType() != SourceType.Fragment
          && unaryOperator.getSource().getType() != SourceType.Constant) {
        pathList.addAll(findPathList(((OperatorSource) unaryOperator.getSource()).getOperator()));
      }
    } else if (OperatorType.isBinaryOperator(operator.getType())) {
      AbstractBinaryOperator binaryOperator = (AbstractBinaryOperator) operator;
      pathList.addAll(findPathList(((OperatorSource) binaryOperator.getSourceA()).getOperator()));
      pathList.addAll(findPathList(((OperatorSource) binaryOperator.getSourceB()).getOperator()));
    } else if (OperatorType.isMultipleOperator(operator.getType())) {
      AbstractMultipleOperator multipleOperator = (AbstractMultipleOperator) operator;
      List<Source> sources = multipleOperator.getSources();
      for (Source source : sources) {
        pathList.addAll(findPathList(((OperatorSource) source).getOperator()));
      }
    }

    return pathList.stream().distinct().sorted().collect(Collectors.toList());
  }

  public static void findProjectOperators(List<Project> projectOperatorList, Operator operator) {
    if (operator.getType() == OperatorType.Project) {
      projectOperatorList.add((Project) operator);
      return;
    }

    // dfs to find project operator.
    if (OperatorType.isUnaryOperator(operator.getType())) {
      UnaryOperator unaryOp = (UnaryOperator) operator;
      Source source = unaryOp.getSource();
      if (source.getType() != SourceType.Fragment && source.getType() != SourceType.Constant) {
        findProjectOperators(projectOperatorList, ((OperatorSource) source).getOperator());
      }
    } else if (OperatorType.isBinaryOperator(operator.getType())) {
      BinaryOperator binaryOperator = (BinaryOperator) operator;
      findProjectOperators(
          projectOperatorList, ((OperatorSource) binaryOperator.getSourceA()).getOperator());
      findProjectOperators(
          projectOperatorList, ((OperatorSource) binaryOperator.getSourceB()).getOperator());
    } else if (OperatorType.isMultipleOperator(operator.getType())) {
      MultipleOperator multipleOperator = (MultipleOperator) operator;
      List<Source> sources = multipleOperator.getSources();
      for (Source source : sources) {
        findProjectOperators(projectOperatorList, ((OperatorSource) source).getOperator());
      }
    }
  }

  public static void findSelectOperators(List<Select> selectOperatorList, Operator operator) {
    if (operator.getType() == OperatorType.Select) {
      selectOperatorList.add((Select) operator);
    }

    // dfs to find select operator.
    if (OperatorType.isUnaryOperator(operator.getType())) {
      UnaryOperator unaryOp = (UnaryOperator) operator;
      Source source = unaryOp.getSource();
      if (source.getType() != SourceType.Fragment) {
        findSelectOperators(selectOperatorList, ((OperatorSource) source).getOperator());
      }
    } else if (OperatorType.isBinaryOperator(operator.getType())) {
      BinaryOperator binaryOperator = (BinaryOperator) operator;
      findSelectOperators(
          selectOperatorList, ((OperatorSource) binaryOperator.getSourceA()).getOperator());
      findSelectOperators(
          selectOperatorList, ((OperatorSource) binaryOperator.getSourceB()).getOperator());
    } else if (OperatorType.isMultipleOperator(operator.getType())) {
      MultipleOperator multipleOperator = (MultipleOperator) operator;
      List<Source> sources = multipleOperator.getSources();
      for (Source source : sources) {
        findSelectOperators(selectOperatorList, ((OperatorSource) source).getOperator());
      }
    }
  }

  public static Operator translateApply(Operator root, List<String> correlatedVariables) {
    if (!OperatorType.isJoinOperator(root.getType())) {
      return root;
    }

    AbstractJoin apply = (AbstractJoin) root;
    Operator operatorB = ((OperatorSource) apply.getSourceB()).getOperator();
    // 如果apply算子的右子树中不再有关联变量，则停止下推
    if (!hasPaths(operatorB, correlatedVariables)) {
      return root;
    }
    AbstractJoin applyCopy = (AbstractJoin) apply.copy();

    Operator left = ((OperatorSource) applyCopy.getSourceA()).getOperator();
    addCorVarsToLeft(left, correlatedVariables);
    Operator leftCopy = left.copy();
    // 关联变量的每一组值只计算一次子查询。外层查询中关联变量相同的行如果不去重，子查询的结果会重复，
    // 标量子查询因此返回多行，sum等聚合重复计算。Project保留的key列不参与去重
    Operator operatorA =
        new Distinct(
            new OperatorSource(
                new Project(new OperatorSource(left), correlatedVariables, null, false, true)),
            new ArrayList<>(correlatedVariables));
    applyCopy.setSourceA(new OperatorSource(operatorA));
    applyCopy.setPrefixA(null);
    if (applyCopy.getType() == OperatorType.MarkJoin) {
      MarkJoin markJoin = (MarkJoin) applyCopy;
      // NOT IN和ALL的结果取决于子查询是否有结果，以及比较的值是否为NULL，不能提前按filter去掉不满足的行
      if (markJoin.getFilter().getType().equals(FilterType.Bool)
          || markJoin.isAntiJoin()
          || isOutputComputed(operatorB, correlatedVariables)) {
        applyCopy =
            new CrossJoin(
                applyCopy.getSourceA(),
                applyCopy.getSourceB(),
                applyCopy.getPrefixA(),
                applyCopy.getPrefixB());
      } else {
        applyCopy =
            new InnerJoin(
                applyCopy.getSourceA(),
                applyCopy.getSourceB(),
                applyCopy.getPrefixA(),
                applyCopy.getPrefixB(),
                markJoin.getFilter(),
                new ArrayList<>());
        ((InnerJoin) applyCopy).reChooseJoinAlg();
      }
    }
    Operator right = pushDownApply(applyCopy, correlatedVariables);

    if (apply.getType() == OperatorType.CrossJoin) {
      apply =
          new InnerJoin(
              new OperatorSource(leftCopy),
              new OperatorSource(right),
              apply.getPrefixA(),
              apply.getPrefixB(),
              null,
              new ArrayList<>(),
              false,
              false,
              JoinAlgType.HashJoin,
              correlatedVariables);
    } else {
      apply.setSourceA(new OperatorSource(leftCopy));
      apply.setSourceB(new OperatorSource(right));
      apply.setExtraJoinPrefix(correlatedVariables);
      apply.setJoinAlgType(JoinAlgType.HashJoin);
    }
    return apply;
  }

  /**
   * 判断apply算子下推时，是否会越过计算或重命名子查询输出列的算子，或者进入连接的某一侧。
   *
   * <p>MarkJoin的filter使用的是子查询输出的列，这些列在上述算子的下方不一定存在，因此filter不能随apply算子一起下推，只在MarkJoin中判断
   */
  private static boolean isOutputComputed(Operator root, List<String> correlatedVariables) {
    if (!hasPaths(root, correlatedVariables)) {
      return false;
    }
    switch (root.getType()) {
      case SetTransform:
      case GroupBy:
      case RowTransform:
      case Rename:
        return true;
      case InnerJoin:
        // 只有连接条件使用关联变量时，apply算子停在该连接的上方
        InnerJoin innerJoin = (InnerJoin) root;
        return hasPaths(
                ((OperatorSource) innerJoin.getSourceA()).getOperator(), correlatedVariables)
            || hasPaths(
                ((OperatorSource) innerJoin.getSourceB()).getOperator(), correlatedVariables);
      default:
        break;
    }
    if (OperatorType.isJoinOperator(root.getType())) {
      return true;
    }
    if (isUnaryOperator(root.getType())) {
      Source source = ((UnaryOperator) root).getSource();
      return source.getType() == SourceType.Operator
          && isOutputComputed(((OperatorSource) source).getOperator(), correlatedVariables);
    } else if (isBinaryOperator(root.getType())) {
      BinaryOperator binaryOperator = (BinaryOperator) root;
      return isOutputComputed(
              ((OperatorSource) binaryOperator.getSourceA()).getOperator(), correlatedVariables)
          || isOutputComputed(
              ((OperatorSource) binaryOperator.getSourceB()).getOperator(), correlatedVariables);
    }
    return false;
  }

  /** 在外层查询读取的列中补充关联变量 */
  private static void addCorVarsToLeft(Operator root, List<String> corVars) {
    if (OperatorType.isUnaryOperator(root.getType())) {
      if (root.getType() == OperatorType.Project) {
        Project project = (Project) root;
        String longestCommonPrefix = StringUtils.getLongestCommonPrefix(project.getPatterns());
        for (String corVar : corVars) {
          if (StringUtils.hasCommonPrefix(longestCommonPrefix, corVar)
              && project.getPatterns().stream()
                  .noneMatch(pattern -> StringUtils.match(corVar, pattern))) {
            project.getPatterns().add(corVar);
          }
        }
      } else if (root.getType() == OperatorType.Rename) {
        corVars = PathUtils.recoverRenamedPatterns(((Rename) root).getAliasList(), corVars);
      }
      addCorVarsToLeft(((UnaryOperator) root).getSource(), corVars);
    } else if (OperatorType.isBinaryOperator(root.getType())) {
      BinaryOperator binaryOperator = (BinaryOperator) root;
      addCorVarsToLeft(binaryOperator.getSourceA(), corVars);
      // SingleJoin和MarkJoin的右侧是同一查询中前面的子查询，不是关联变量的来源。
      // 如果在其中补充关联变量，该子查询的过滤条件会被当作只与自己的表有关，导致结果错误
      if (root.getType() != OperatorType.SingleJoin && root.getType() != OperatorType.MarkJoin) {
        addCorVarsToLeft(binaryOperator.getSourceB(), corVars);
      }
    } else if (OperatorType.isMultipleOperator(root.getType())) {
      for (Source source : ((MultipleOperator) root).getSources()) {
        addCorVarsToLeft(source, corVars);
      }
    }
  }

  private static void addCorVarsToLeft(Source source, List<String> corVars) {
    if (source.getType() == SourceType.Operator) {
      addCorVarsToLeft(((OperatorSource) source).getOperator(), corVars);
    }
  }

  private static Operator pushDownApply(Operator root, List<String> correlatedVariables) {
    if (!OperatorType.isJoinOperator(root.getType())) {
      return root;
    }

    AbstractJoin apply = (AbstractJoin) root;
    Operator operatorB = ((OperatorSource) apply.getSourceB()).getOperator();
    // 如果apply算子的右子树中不再有关联变量，则停止下推
    if (!hasPaths(operatorB, correlatedVariables)) {
      return root;
    }

    if (OperatorType.isJoinOperator(operatorB.getType())) {
      apply = removeRowCheck(apply);
    }

    boolean aCorrelatedWithRoot, bCorrelatedWithRoot;
    switch (operatorB.getType()) {
      case Project:
        Project project = (Project) operatorB;
        if (project.getSource().getType().equals(SourceType.Fragment)) {
          return root;
        }
        apply.setSourceB(project.getSource());
        List<String> patternsAll = new ArrayList<>(correlatedVariables);
        patternsAll.addAll(project.getPatterns());
        root =
            new Project(
                new OperatorSource(pushDownApply(apply, correlatedVariables)),
                patternsAll,
                project.getTagFilter(),
                false,
                true);
        break;
      case Reorder:
        Reorder reorder = (Reorder) operatorB;
        apply.setSourceB(reorder.getSource());
        root = pushDownApply(apply, correlatedVariables);
        break;
      case Select:
        Select select = (Select) operatorB;
        apply.setSourceB(select.getSource());
        root =
            new Select(
                new OperatorSource(pushDownApply(apply, correlatedVariables)),
                select.getFilter(),
                select.getTagFilter());
        if (((OperatorSource) ((Select) root).getSource()).getOperator() == apply) {
          root = combineAdjacentSelectAndJoin((Select) root);
        }
        break;
      case Distinct:
        Distinct distinct = (Distinct) operatorB;
        apply.setSourceB(distinct.getSource());
        List<String> distinctPatterns = new ArrayList<>(distinct.getPatterns());
        if (!distinctPatterns.contains("*")) {
          distinctPatterns.addAll(correlatedVariables);
        }
        root =
            new Distinct(
                new OperatorSource(pushDownApply(removeRowCheck(apply), correlatedVariables)),
                distinctPatterns);
        break;
      case RowTransform:
        RowTransform rowTransform = (RowTransform) operatorB;
        apply.setSourceB(rowTransform.getSource());
        List<FunctionCall> functionCallList = new ArrayList<>(rowTransform.getFunctionCallList());
        for (String correlatedVariable : correlatedVariables) {
          FunctionParams params =
              new FunctionParams(Collections.singletonList(new BaseExpression(correlatedVariable)));
          functionCallList.add(
              new FunctionCall(FunctionManager.getInstance().getFunction(ARITHMETIC_EXPR), params));
        }
        root =
            new RowTransform(
                new OperatorSource(pushDownApply(apply, correlatedVariables)), functionCallList);
        break;
      case SetTransform:
        SetTransform setTransform = (SetTransform) operatorB;
        Operator newOperatorA =
            distinctCorrelatedValues(
                apply.getSourceA(), correlatedVariables, setTransform.getFunctionCallList());
        apply.setSourceA(new OperatorSource(newOperatorA));

        apply.setSourceB(setTransform.getSource());
        Operator setTransformSource;
        // 没有GROUP BY的聚合总是返回一行，例如没有匹配的行时count为0，因此要保留左侧的每一组关联变量
        if (apply.getType() == OperatorType.SingleJoin
            || apply.getType() == OperatorType.CrossJoin) {
          // 下推会修改算子，先复制一份不补空行的apply算子
          AbstractJoin unpaddedApply = (AbstractJoin) removeRowCheck(apply).copy();
          Filter applyFilter =
              apply.getType() == OperatorType.SingleJoin
                  ? ((SingleJoin) apply).getFilter()
                  : new BoolFilter(true);
          apply =
              new OuterJoin(
                  apply.getSourceA(),
                  apply.getSourceB(),
                  apply.getPrefixA(),
                  apply.getPrefixB(),
                  OuterJoinType.LEFT,
                  applyFilter,
                  new ArrayList<>(),
                  false,
                  false,
                  apply.getJoinAlgType(),
                  apply.getExtraJoinPrefix());
          setTransformSource = pushDownApply(apply, correlatedVariables);
          if (!isPaddingKept(setTransformSource, newOperatorA)) {
            // 空行补在子查询内层的连接或过滤条件下方时会被去掉，改为在它们之后按关联变量补
            setTransformSource =
                new OuterJoin(
                    new OperatorSource(newOperatorA.copy()),
                    new OperatorSource(pushDownApply(unpaddedApply, correlatedVariables)),
                    null,
                    null,
                    OuterJoinType.LEFT,
                    new BoolFilter(true),
                    new ArrayList<>(),
                    false,
                    false,
                    JoinAlgType.HashJoin,
                    new ArrayList<>(correlatedVariables));
          }
        } else {
          setTransformSource = pushDownApply(apply, correlatedVariables);
        }
        root =
            new GroupBy(
                new OperatorSource(setTransformSource),
                correlatedVariables.stream().map(BaseExpression::new).collect(Collectors.toList()),
                setTransform.getFunctionCallList());
        break;
      case GroupBy:
        GroupBy groupBy = (GroupBy) operatorB;
        // 左侧重复的关联变量会使聚合结果重复计算，需要去重
        apply.setSourceA(
            new OperatorSource(
                distinctCorrelatedValues(
                    apply.getSourceA(), correlatedVariables, Collections.emptyList())));
        apply.setSourceB(groupBy.getSource());
        apply = removeRowCheck(apply);
        List<Expression> groupByExpressions = groupBy.getGroupByExpressions();
        groupByExpressions.addAll(
            correlatedVariables.stream().map(BaseExpression::new).collect(Collectors.toList()));
        root =
            new GroupBy(
                new OperatorSource(pushDownApply(apply, correlatedVariables)),
                groupByExpressions,
                groupBy.getFunctionCallList());
        break;
      case Rename:
        Rename rename = (Rename) operatorB;
        apply.setSourceB(rename.getSource());
        List<String> ignorePatterns = rename.getIgnorePatterns();
        ignorePatterns.addAll(correlatedVariables);
        root =
            new Rename(
                new OperatorSource(pushDownApply(apply, correlatedVariables)),
                rename.getAliasList(),
                ignorePatterns);
        break;
      case CrossJoin:
        CrossJoin crossJoin = (CrossJoin) operatorB;
        Operator operatorACrossJoin = ((OperatorSource) crossJoin.getSourceA()).getOperator();
        Operator operatorBCrossJoin = ((OperatorSource) crossJoin.getSourceB()).getOperator();
        aCorrelatedWithRoot = hasPaths(operatorACrossJoin, correlatedVariables);
        bCorrelatedWithRoot = hasPaths(operatorBCrossJoin, correlatedVariables);
        if (!aCorrelatedWithRoot && bCorrelatedWithRoot) {
          apply.setSourceB(crossJoin.getSourceB());
          apply.setPrefixB(crossJoin.getPrefixB());
          crossJoin.setSourceB(new OperatorSource(pushDownApply(apply, correlatedVariables)));
          root = crossJoin;
        } else if (aCorrelatedWithRoot && !bCorrelatedWithRoot) {
          apply.setSourceB(crossJoin.getSourceA());
          apply.setPrefixB(crossJoin.getPrefixA());
          crossJoin.setSourceA(new OperatorSource(pushDownApply(apply, correlatedVariables)));
          root = crossJoin;
        } else if (aCorrelatedWithRoot) {
          AbstractJoin applyCopy = (AbstractJoin) apply.copy();
          apply.setSourceB(crossJoin.getSourceA());
          apply.setPrefixB(crossJoin.getPrefixA());
          applyCopy.setSourceB(crossJoin.getSourceB());
          applyCopy.setPrefixB(crossJoin.getPrefixB());
          root =
              new InnerJoin(
                  new OperatorSource(pushDownApply(apply, correlatedVariables)),
                  new OperatorSource(pushDownApply(applyCopy, correlatedVariables)),
                  null,
                  null,
                  new BoolFilter(true),
                  new ArrayList<>(),
                  false,
                  false,
                  JoinAlgType.HashJoin,
                  correlatedVariables);
        }
        break;
      case InnerJoin:
        InnerJoin innerJoin = (InnerJoin) operatorB;
        if (filterHasPaths(innerJoin, correlatedVariables)) {
          // 内连接的条件可以在连接之后判断，因此把使用关联变量的部分移到连接上方，按Select处理
          List<Filter> correlatedFilters = new ArrayList<>();
          List<Filter> remainFilters = new ArrayList<>();
          for (Filter child : LogicalFilterUtils.splitFilter(innerJoin.getFilter())) {
            if (Collections.disjoint(getAllPathsFromFilter(child), correlatedVariables)) {
              remainFilters.add(child);
            } else {
              correlatedFilters.add(child);
            }
          }
          innerJoin.setFilter(
              remainFilters.isEmpty() ? new BoolFilter(true) : new AndFilter(remainFilters));
          innerJoin.reChooseJoinAlg();
          apply.setSourceB(
              new OperatorSource(
                  new Select(
                      new OperatorSource(innerJoin), new AndFilter(correlatedFilters), null)));
          return pushDownApply(apply, correlatedVariables);
        }
        Operator operatorAInnerJoin = ((OperatorSource) innerJoin.getSourceA()).getOperator();
        Operator operatorBInnerJoin = ((OperatorSource) innerJoin.getSourceB()).getOperator();
        aCorrelatedWithRoot = hasPaths(operatorAInnerJoin, correlatedVariables);
        bCorrelatedWithRoot = hasPaths(operatorBInnerJoin, correlatedVariables);
        if (!aCorrelatedWithRoot && bCorrelatedWithRoot) {
          apply.setSourceB(innerJoin.getSourceB());
          apply.setPrefixB(innerJoin.getPrefixB());
          innerJoin.setSourceB(new OperatorSource(pushDownApply(apply, correlatedVariables)));
        } else if (aCorrelatedWithRoot && !bCorrelatedWithRoot) {
          apply.setSourceB(innerJoin.getSourceA());
          apply.setPrefixB(innerJoin.getPrefixA());
          innerJoin.setSourceA(new OperatorSource(pushDownApply(apply, correlatedVariables)));
        } else if (aCorrelatedWithRoot) {
          AbstractJoin applyCopy = (AbstractJoin) apply.copy();
          apply.setSourceB(innerJoin.getSourceA());
          apply.setPrefixB(innerJoin.getPrefixA());
          applyCopy.setSourceB(innerJoin.getSourceB());
          applyCopy.setPrefixB(innerJoin.getPrefixB());
          innerJoin.setSourceA(new OperatorSource(pushDownApply(apply, correlatedVariables)));
          innerJoin.setSourceB(new OperatorSource(pushDownApply(applyCopy, correlatedVariables)));
          innerJoin.setJoinAlgType(JoinAlgType.HashJoin);
          addExtraJoinPrefix(innerJoin, correlatedVariables);
        }
        root = innerJoin;
        break;
      case OuterJoin:
        OuterJoin outerJoin = (OuterJoin) operatorB;
        Operator operatorAOuterJoin = ((OperatorSource) outerJoin.getSourceA()).getOperator();
        Operator operatorBOuterJoin = ((OperatorSource) outerJoin.getSourceB()).getOperator();
        aCorrelatedWithRoot = hasPaths(operatorAOuterJoin, correlatedVariables);
        bCorrelatedWithRoot = hasPaths(operatorBOuterJoin, correlatedVariables);
        if (outerJoin.getOuterJoinType() == OuterJoinType.LEFT && !bCorrelatedWithRoot) {
          apply.setSourceB(outerJoin.getSourceA());
          apply.setPrefixB(outerJoin.getPrefixA());
          outerJoin.setSourceA(new OperatorSource(pushDownApply(apply, correlatedVariables)));
        } else if (outerJoin.getOuterJoinType() == OuterJoinType.RIGHT && !aCorrelatedWithRoot) {
          apply.setSourceB(outerJoin.getSourceB());
          apply.setPrefixB(outerJoin.getPrefixB());
          outerJoin.setSourceB(new OperatorSource(pushDownApply(apply, correlatedVariables)));
        } else {
          AbstractJoin applyCopy = (AbstractJoin) apply.copy();
          apply.setSourceB(outerJoin.getSourceA());
          apply.setPrefixB(outerJoin.getPrefixA());
          applyCopy.setSourceB(outerJoin.getSourceB());
          applyCopy.setPrefixB(outerJoin.getPrefixB());
          if (outerJoin.getOuterJoinType() == OuterJoinType.LEFT) {
            applyCopy = removePadding(applyCopy);
          } else if (outerJoin.getOuterJoinType() == OuterJoinType.RIGHT) {
            apply = removePadding(apply);
          }
          outerJoin.setSourceA(new OperatorSource(pushDownApply(apply, correlatedVariables)));
          outerJoin.setSourceB(new OperatorSource(pushDownApply(applyCopy, correlatedVariables)));
          outerJoin.setJoinAlgType(JoinAlgType.HashJoin);
          addExtraJoinPrefix(outerJoin, correlatedVariables);
        }
        root = outerJoin;
        break;
      case SingleJoin:
        SingleJoin singleJoin = (SingleJoin) operatorB;
        Operator operatorBSingleJoin = ((OperatorSource) singleJoin.getSourceB()).getOperator();
        bCorrelatedWithRoot = hasPaths(operatorBSingleJoin, correlatedVariables);
        if (!bCorrelatedWithRoot) {
          apply.setSourceB(singleJoin.getSourceA());
          apply.setPrefixB(null);
          singleJoin.setSourceA(new OperatorSource(pushDownApply(apply, correlatedVariables)));
        } else {
          AbstractJoin applyCopy = (AbstractJoin) apply.copy();
          apply.setSourceB(singleJoin.getSourceA());
          apply.setPrefixB(null);
          applyCopy.setSourceB(singleJoin.getSourceB());
          applyCopy.setPrefixB(null);
          singleJoin.setSourceA(new OperatorSource(pushDownApply(apply, correlatedVariables)));
          singleJoin.setSourceB(
              new OperatorSource(pushDownApply(removePadding(applyCopy), correlatedVariables)));
          singleJoin.setJoinAlgType(JoinAlgType.HashJoin);
          addExtraJoinPrefix(singleJoin, correlatedVariables);
        }
        root = singleJoin;
        break;
      case MarkJoin:
        MarkJoin markJoin = (MarkJoin) operatorB;
        Operator operatorBMarkJoin = ((OperatorSource) markJoin.getSourceB()).getOperator();
        bCorrelatedWithRoot = hasPaths(operatorBMarkJoin, correlatedVariables);
        if (!bCorrelatedWithRoot) {
          apply.setSourceB(markJoin.getSourceA());
          apply.setPrefixB(null);
          markJoin.setSourceA(new OperatorSource(pushDownApply(apply, correlatedVariables)));
        } else {
          AbstractJoin applyCopy = (AbstractJoin) apply.copy();
          apply.setSourceB(markJoin.getSourceA());
          apply.setPrefixB(null);
          applyCopy.setSourceB(markJoin.getSourceB());
          applyCopy.setPrefixB(null);
          markJoin.setSourceA(new OperatorSource(pushDownApply(apply, correlatedVariables)));
          markJoin.setSourceB(
              new OperatorSource(pushDownApply(removePadding(applyCopy), correlatedVariables)));
          markJoin.setJoinAlgType(JoinAlgType.HashJoin);
          addExtraJoinPrefix(markJoin, correlatedVariables);
        }
        root = markJoin;
        break;
      case Union:
      case Except:
      case Intersect:
        throw new RuntimeException("Correlated subquery is not supported to use set operator yet.");
      default:
        throw new RuntimeException("Unexpected operator type: " + operatorB.getType());
    }
    return root;
  }

  /**
   * 对左侧的关联变量去重，作为聚合的分组。
   *
   * <p>只读取关联变量时，关联变量全为NULL的行不存在，这些行在子查询中没有对应的分组。聚合函数在没有输入时的结果如果不是NULL，例如count为0，
   * 就不能缺少这一组，因此直接对外层查询的行去重，不单独读取关联变量
   */
  private static Operator distinctCorrelatedValues(
      Source sourceA, List<String> correlatedVariables, List<FunctionCall> functionCallList) {
    Operator operatorA = ((OperatorSource) sourceA).getOperator();
    if (operatorA.getType() != OperatorType.Distinct
        || !((Distinct) operatorA).getPatterns().equals(correlatedVariables)) {
      return new Distinct(sourceA, new ArrayList<>(correlatedVariables));
    }
    Source source = ((Distinct) operatorA).getSource();
    if (source.getType() == SourceType.Operator
        && functionCallList.stream().anyMatch(OperatorUtils::isNotNullOnEmptyInput)) {
      Operator child = ((OperatorSource) source).getOperator();
      if (child.getType() == OperatorType.Project
          && ((Project) child).getPatterns().equals(correlatedVariables)) {
        return new Distinct(((Project) child).getSource(), new ArrayList<>(correlatedVariables));
      }
    }
    return operatorA;
  }

  private static final Set<String> NULL_ON_EMPTY_INPUT_FUNCTIONS =
      new HashSet<>(
          Arrays.asList("avg", "sum", "max", "min", "first", "last", "first_value", "last_value"));

  /** 判断聚合函数在没有输入时的结果是否可能不是NULL，自定义函数的结果未知，按可能处理 */
  private static boolean isNotNullOnEmptyInput(FunctionCall functionCall) {
    return !NULL_ON_EMPTY_INPUT_FUNCTIONS.contains(
        functionCall.getFunction().getIdentifier().toLowerCase());
  }

  /**
   * 判断SetTransform下推后，左外连接补的空行是否都能到达聚合。
   *
   * <p>只有左外连接上方的算子都不会去掉行时才成立。如果左外连接进入了其他连接的一侧，或者上方还有过滤条件，没有匹配的分组会丢失
   *
   * @param root 下推后的子树
   * @param distinct 左外连接左侧的关联变量
   */
  private static boolean isPaddingKept(Operator root, Operator distinct) {
    while (true) {
      switch (root.getType()) {
        case Project:
        case Reorder:
        case Rename:
        case RowTransform:
        case GroupBy:
        case Distinct:
          Source source = ((UnaryOperator) root).getSource();
          if (source.getType() != SourceType.Operator) {
            return false;
          }
          root = ((OperatorSource) source).getOperator();
          break;
        case MarkJoin:
        case SingleJoin:
          // 左侧的每一行都会输出
          root = ((OperatorSource) ((BinaryOperator) root).getSourceA()).getOperator();
          break;
        case OuterJoin:
          OuterJoin outerJoin = (OuterJoin) root;
          return outerJoin.getOuterJoinType() == OuterJoinType.LEFT
              && isDistinctOf(((OperatorSource) outerJoin.getSourceA()).getOperator(), distinct);
        default:
          return false;
      }
    }
  }

  /** 内层的聚合会对关联变量再次去重 */
  private static boolean isDistinctOf(Operator operator, Operator distinct) {
    while (operator != distinct) {
      if (operator.getType() != OperatorType.Distinct) {
        return false;
      }
      Source source = ((Distinct) operator).getSource();
      if (source.getType() != SourceType.Operator) {
        return false;
      }
      operator = ((OperatorSource) source).getOperator();
    }
    return true;
  }

  /**
   * 标量子查询最多返回一行，由translateApply中最外层的SingleJoin检查。
   *
   * <p>apply算子越过聚合、去重或连接后，下方可以有多行匹配，不能再检查行数
   */
  private static AbstractJoin removeRowCheck(AbstractJoin apply) {
    if (apply.getType() != OperatorType.SingleJoin) {
      return apply;
    }
    Filter filter = ((SingleJoin) apply).getFilter();
    if (filter instanceof BoolFilter && ((BoolFilter) filter).isTrue()) {
      return new CrossJoin(
          apply.getSourceA(),
          apply.getSourceB(),
          apply.getPrefixA(),
          apply.getPrefixB(),
          apply.getExtraJoinPrefix());
    }
    return new InnerJoin(
        apply.getSourceA(),
        apply.getSourceB(),
        apply.getPrefixA(),
        apply.getPrefixB(),
        filter,
        new ArrayList<>(),
        false,
        false,
        apply.getJoinAlgType(),
        apply.getExtraJoinPrefix());
  }

  /**
   * SetTransform下推后的apply算子是左外连接，没有匹配的行时会补一个空行，使聚合仍然返回结果。
   *
   * <p>如果apply算子进入MarkJoin、SingleJoin的右侧，或左外连接的右侧，则不能补空行，否则没有匹配的行会被当作有匹配
   */
  private static AbstractJoin removePadding(AbstractJoin apply) {
    if (apply.getType() != OperatorType.OuterJoin) {
      return apply;
    }
    return new CrossJoin(
        apply.getSourceA(),
        apply.getSourceB(),
        apply.getPrefixA(),
        apply.getPrefixB(),
        apply.getExtraJoinPrefix());
  }

  /** 连接已有的extraJoinPrefix来自内层的关联变量，需要保留 */
  private static void addExtraJoinPrefix(AbstractJoin join, List<String> correlatedVariables) {
    List<String> extraJoinPrefix = new ArrayList<>(join.getExtraJoinPrefix());
    for (String correlatedVariable : correlatedVariables) {
      if (!extraJoinPrefix.contains(correlatedVariable)) {
        extraJoinPrefix.add(correlatedVariable);
      }
    }
    join.setExtraJoinPrefix(extraJoinPrefix);
  }

  /** 判断root的过滤条件或连接条件是否使用了paths中的列 */
  private static boolean filterHasPaths(Operator root, List<String> paths) {
    Filter filter;
    switch (root.getType()) {
      case Select:
        filter = ((Select) root).getFilter();
        break;
      case InnerJoin:
        filter = ((InnerJoin) root).getFilter();
        break;
      case OuterJoin:
        filter = ((OuterJoin) root).getFilter();
        break;
      case SingleJoin:
        filter = ((SingleJoin) root).getFilter();
        break;
      case MarkJoin:
        filter = ((MarkJoin) root).getFilter();
        break;
      default:
        return false;
    }
    return !Collections.disjoint(getAllPathsFromFilter(filter), paths);
  }

  /** 判断以root为根的子树中，是否有过滤条件或连接条件使用了paths中的列 */
  private static boolean hasPaths(Operator root, List<String> paths) {
    if (filterHasPaths(root, paths)) {
      return true;
    }
    if (isUnaryOperator(root.getType())) {
      // Select的条件中没有时要继续检查下层，例如HAVING的条件位于WHERE的条件上方
      Source source = ((UnaryOperator) root).getSource();
      return source.getType() == SourceType.Operator
          && hasPaths(((OperatorSource) source).getOperator(), paths);
    } else if (isBinaryOperator(root.getType())) {
      BinaryOperator binaryOperator = (BinaryOperator) root;
      Operator operatorA = ((OperatorSource) binaryOperator.getSourceA()).getOperator();
      Operator operatorB = ((OperatorSource) binaryOperator.getSourceB()).getOperator();
      if (hasPaths(operatorA, paths)) {
        return true;
      } else {
        return hasPaths(operatorB, paths);
      }
    } else if (isMultipleOperator(root.getType())) {
      MultipleOperator multipleOperator = (MultipleOperator) root;
      List<Source> sources = multipleOperator.getSources();
      for (Source source : sources) {
        if (hasPaths(((OperatorSource) source).getOperator(), paths)) {
          return true;
        }
      }
      return false;
    } else {
      throw new RuntimeException("Unexpected operator type: " + root.getType());
    }
  }

  private static Operator combineAdjacentSelectAndJoin(Select select) {
    Operator child = ((OperatorSource) select.getSource()).getOperator();
    if (!OperatorType.isJoinOperator(child.getType())) {
      throw new RuntimeException("Unexpected operator type: " + child.getType());
    }

    Filter newFilter;
    switch (child.getType()) {
      case CrossJoin:
        CrossJoin crossJoin = (CrossJoin) child;
        JoinAlgType algType = JoinAlgType.NestedLoopJoin;

        if (!crossJoin.getExtraJoinPrefix().isEmpty()) {
          algType = JoinAlgType.HashJoin;
        } else {
          // 如果select条件可以提取出等值条件，且条件中的变量在join子树左右两侧都有，则可以转换为hash join
          List<String> patternsA =
              getPatternFromOperatorChildren(
                  ((OperatorSource) crossJoin.getSourceA()).getOperator(), new ArrayList<>());
          List<String> patternsB =
              getPatternFromOperatorChildren(
                  ((OperatorSource) crossJoin.getSourceB()).getOperator(), new ArrayList<>());
          for (PathFilter pathFilter : getEqualPathFilter(select.getFilter())) {
            String pathA = pathFilter.getPathA();
            String pathB = pathFilter.getPathB();
            if (patternsA.stream().anyMatch(pattern -> isPatternMatched(pattern, pathA))
                    && patternsB.stream().anyMatch(pattern -> isPatternMatched(pattern, pathB))
                || patternsA.stream().anyMatch(pattern -> isPatternMatched(pattern, pathB))
                    && patternsB.stream().anyMatch(pattern -> isPatternMatched(pattern, pathA))) {
              algType = JoinAlgType.HashJoin;
              break;
            }
          }
        }

        return new InnerJoin(
            crossJoin.getSourceA(),
            crossJoin.getSourceB(),
            crossJoin.getPrefixA(),
            crossJoin.getPrefixB(),
            select.getFilter(),
            new ArrayList<>(),
            false,
            false,
            algType,
            crossJoin.getExtraJoinPrefix());
      case InnerJoin:
        InnerJoin innerJoin = (InnerJoin) child;
        newFilter = combineTwoFilter(innerJoin.getFilter(), select.getFilter());
        innerJoin.setFilter(newFilter);
        innerJoin.reChooseJoinAlg();
        return innerJoin;
      case OuterJoin:
        OuterJoin outerJoin = (OuterJoin) child;
        newFilter = combineTwoFilter(outerJoin.getFilter(), select.getFilter());
        outerJoin.setFilter(newFilter);
        outerJoin.reChooseJoinAlg();
        return outerJoin;
      case SingleJoin:
        SingleJoin singleJoin = (SingleJoin) child;
        newFilter = combineTwoFilter(singleJoin.getFilter(), select.getFilter());
        singleJoin.setFilter(newFilter);
        singleJoin.reChooseJoinAlg();
        return singleJoin;
      case MarkJoin:
        MarkJoin markJoin = (MarkJoin) child;
        newFilter = combineTwoFilter(markJoin.getFilter(), select.getFilter());
        markJoin.setFilter(newFilter);
        markJoin.reChooseJoinAlg();
        return markJoin;
      default:
        throw new RuntimeException("Unexpected operator type: " + child.getType());
    }
  }

  public static List<String> getPatternFromOperatorChildren(
      Operator operator, List<Operator> visitedOperators) {
    List<String> patterns = new ArrayList<>();
    if (operator.getType() == OperatorType.Project) {
      patterns.addAll(((Project) operator).getPatterns());
    } else if (operator.getType() == OperatorType.Reorder) {
      patterns.addAll(((Reorder) operator).getPatterns());
    } else if (OperatorType.isHasFunction(operator.getType())) {
      patterns.addAll(FunctionUtils.getFunctionsFullPath(operator));
    }

    if (!patterns.isEmpty()) {
      // 向上找Rename操作符，进行重命名
      for (int i = visitedOperators.size() - 1; i >= 0; i--) {
        Operator visitedOperator = visitedOperators.get(i);
        if (visitedOperator.getType() == OperatorType.Rename) {
          Rename rename = (Rename) visitedOperator;
          List<Pair<String, String>> aliasList = rename.getAliasList();
          patterns = renamePattern(aliasList, patterns);
        }
      }
      return patterns;
    }

    visitedOperators.add(operator);
    if (OperatorType.isUnaryOperator(operator.getType())
        && !(((UnaryOperator) operator).getSource() instanceof FragmentSource)) {
      return getPatternFromOperatorChildren(
          ((OperatorSource) ((UnaryOperator) operator).getSource()).getOperator(),
          visitedOperators);
    } else if (OperatorType.isBinaryOperator(operator.getType())) {
      List<String> leftPatterns =
          getPatternFromOperatorChildren(
              ((OperatorSource) ((BinaryOperator) operator).getSourceA()).getOperator(),
              visitedOperators);
      List<String> rightPatterns =
          getPatternFromOperatorChildren(
              ((OperatorSource) ((BinaryOperator) operator).getSourceB()).getOperator(),
              new ArrayList<>(visitedOperators));
      leftPatterns.addAll(rightPatterns);
      return leftPatterns;
    } else {
      return new ArrayList<>();
    }
  }

  /**
   * 判断两个Pattern是否匹配，Pattern中的*表示通配符，A能覆盖B或者B能覆盖A则返回true
   *
   * @param patternA
   * @param patternB
   * @return
   */
  private static boolean isPatternMatched(String patternA, String patternB) {
    return covers(patternA, patternB) || covers(patternB, patternA);
  }

  /**
   * 正向重命名模式列表中的pattern，将key中的pattern替换为value中的pattern
   *
   * @param aliasList 重命名规则, key为旧模式，value为新模式
   * @param patterns 要重命名的模式列表
   * @return
   */
  private static List<String> renamePattern(
      List<Pair<String, String>> aliasList, List<String> patterns) {
    List<String> renamedPatterns = new ArrayList<>();
    for (String pattern : patterns) {
      boolean matched = false;
      for (Pair<String, String> pair : aliasList) {
        String oldPattern = pair.k.replace("*", "(.*)");
        String newPattern = pair.v.replace("*", "$1");
        if (pattern.matches(oldPattern)) {
          if (newPattern.contains("$1") && !oldPattern.contains("*")) {
            newPattern = newPattern.replace("$1", "*");
          }
          String p = pattern.replaceAll(oldPattern, newPattern);
          renamedPatterns.add(p);
          matched = true;
          break;
        } else if (pattern.equals(oldPattern)) {
          renamedPatterns.add(pair.v);
          matched = true;
          break;
        } else if (pattern.contains(".*")
            && oldPattern.matches(StringUtils.reformatPath(pattern))) {
          renamedPatterns.add(pair.k);
          matched = true;
          break;
        }
      }
      if (!matched) { // 如果没有匹配的规则，添加原始模式
        renamedPatterns.add(pattern);
      }
    }
    return renamedPatterns;
  }

  // 判断是否Pattern a可以覆盖Pattern b
  public static boolean covers(String a, String b) {
    // 使用.*作为分隔符分割模式
    String[] partsA = a.split("\\*");
    String[] partsB = b.split("\\*");

    int indexB = 0;
    for (String part : partsA) {
      boolean found = false;
      while (indexB < partsB.length) {
        if (partsB[indexB].contains(part)) {
          found = true;
          indexB++; // 移动到下一个部分
          break;
        }
        indexB++;
      }
      if (!found) {
        return false; // 如果任何部分未找到匹配，则模式a不能覆盖模式b
      }
    }
    return true;
  }

  public static boolean isProjectFromConstant(Operator operator) {
    if (operator instanceof Project) {
      return ((Project) operator).getSource() instanceof ConstantSource;
    }
    return false;
  }

  public static List<FunctionCall> getFunctionCallList(Operator operator) {
    switch (operator.getType()) {
      case GroupBy:
        return ((GroupBy) operator).getFunctionCallList();
      case SetTransform:
        return ((SetTransform) operator).getFunctionCallList();
      case RowTransform:
        return ((RowTransform) operator).getFunctionCallList();
      case MappingTransform:
        return ((MappingTransform) operator).getFunctionCallList();
      default:
        return new ArrayList<>();
    }
  }

  public static Operator getUnaryChild(Operator operator) {
    if (isUnaryOperator(operator.getType())) {
      return ((OperatorSource) ((UnaryOperator) operator).getSource()).getOperator();
    }
    return null;
  }
}
