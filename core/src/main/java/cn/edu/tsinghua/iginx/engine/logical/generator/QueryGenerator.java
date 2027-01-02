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

import cn.edu.tsinghua.iginx.conf.Config;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.engine.logical.optimizer.LogicalOptimizerManager;
import cn.edu.tsinghua.iginx.engine.logical.utils.MetaUtils;
import cn.edu.tsinghua.iginx.engine.logical.utils.OperatorUtils;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.ExprUtils;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.expr.FromValueExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.FuncExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.SequenceExpression;
import cn.edu.tsinghua.iginx.engine.shared.function.Function;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionCall;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionParams;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionUtils;
import cn.edu.tsinghua.iginx.engine.shared.function.MappingType;
import cn.edu.tsinghua.iginx.engine.shared.function.manager.FunctionManager;
import cn.edu.tsinghua.iginx.engine.shared.operator.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.JoinAlgType;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OuterJoinType;
import cn.edu.tsinghua.iginx.engine.shared.source.ConstantSource;
import cn.edu.tsinghua.iginx.engine.shared.source.GlobalSource;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import cn.edu.tsinghua.iginx.metadata.DefaultMetaManager;
import cn.edu.tsinghua.iginx.metadata.IMetaManager;
import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.policy.IPolicy;
import cn.edu.tsinghua.iginx.policy.PolicyManager;
import cn.edu.tsinghua.iginx.sql.statement.Statement;
import cn.edu.tsinghua.iginx.sql.statement.frompart.CteFromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.FromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.PathFromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.ShowColumnsFromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.SubQueryFromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.join.JoinCondition;
import cn.edu.tsinghua.iginx.sql.statement.frompart.join.JoinType;
import cn.edu.tsinghua.iginx.sql.statement.select.BinarySelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.SelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.UnarySelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.UnarySelectStatement.QueryType;
import cn.edu.tsinghua.iginx.sql.statement.select.subclause.KeyClause;
import cn.edu.tsinghua.iginx.sql.statement.select.subclause.LimitClause;
import cn.edu.tsinghua.iginx.sql.statement.select.subclause.OrderByClause;
import cn.edu.tsinghua.iginx.sql.utils.ExpressionUtils;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.utils.SortUtils;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class QueryGenerator extends AbstractGenerator {

  private static final Logger LOGGER = LoggerFactory.getLogger(QueryGenerator.class);
  private static final Config config = ConfigDescriptor.getInstance().getConfig();
  private static final QueryGenerator instance = new QueryGenerator();
  private static final FunctionManager functionManager = FunctionManager.getInstance();
  private static final IMetaManager metaManager = DefaultMetaManager.getInstance();
  private final IPolicy policy =
      PolicyManager.getInstance()
          .getPolicy(ConfigDescriptor.getInstance().getConfig().getPolicyClassName());

  private QueryGenerator() {
    this.type = GeneratorType.Query;
    LogicalOptimizerManager optimizerManager = LogicalOptimizerManager.getInstance();
    String[] optimizers = config.getQueryOptimizer().split(",");
    for (String optimizer : optimizers) {
      registerOptimizer(optimizerManager.getOptimizer(optimizer));
    }
  }

  public static QueryGenerator getInstance() {
    return instance;
  }

  @Override
  protected Operator generateRoot(Statement statement) {
    SelectStatement selectStatement = (SelectStatement) statement;
    // 计算cte的操作符树
    selectStatement
        .getCteList()
        .forEach(
            cte -> {
              Operator root = generateRoot(cte.getStatement());
              root = rename(root, cte.getAliasList(), cte.getReferences());
              cte.setRoot(root);
            });

    // The result leaves out the columns behind a wildcard that have no value.
    if (selectStatement instanceof UnarySelectStatement
        && !selectStatement.isRetainAllNullColumns()) {
      ((UnarySelectStatement) selectStatement).setCompleteWildcards(false);
    }

    // 计算语句的操作符树
    Operator root = generateRoot(selectStatement);

    if (root == null || selectStatement.isRetainAllNullColumns()) {
      return root;
    }
    UnarySelectStatement select = selectStatement.getFirstUnarySelectStatement();
    // The select list names a column unless a wildcard is involved.
    List<Expression> named =
        select.getFromParts().isEmpty()
            ? Collections.emptyList()
            : select.getExpressions().stream()
                .filter(
                    expression ->
                        ExprUtils.getPathFromExpr(expression).stream()
                            .noneMatch(StringUtils::isPattern))
                .collect(Collectors.toList());
    boolean usesKey =
        selectStatement.showsKey() || (selectStatement == select && select.getKeyClause().isUsed());
    if (usesKey && named.size() == select.getExpressions().size()) {
      return root;
    }
    Set<String> namedColumns =
        named.stream()
            .map(
                expression ->
                    expression.hasAlias() ? expression.getAlias() : expression.getColumnName())
            .collect(Collectors.toSet());
    return new RemoveNullColumn(new OperatorSource(root), namedColumns);
  }

  private Operator generateRoot(SelectStatement selectStatement) {
    if (selectStatement.getSelectType() == SelectStatement.SelectStatementType.UNARY) {
      return generateRoot((UnarySelectStatement) selectStatement);
    } else if (selectStatement.getSelectType() == SelectStatement.SelectStatementType.BINARY) {
      return generateRoot((BinarySelectStatement) selectStatement);
    } else {
      throw new RuntimeException(
          "Unknown select statement type: " + selectStatement.getSelectType());
    }
  }

  /**
   * 根据BinarySelectStatement，生成一个操作符树
   *
   * @param selectStatement Select上下文
   * @return 生成的操作符树
   */
  /*
   大体步骤如下：
   1. 根据Set Operator Type，初始化一个Union或Except或Intersect操作符及子树
   2. 如果有Order By子句或Limit子句，构建相关操作符
  */
  private Operator generateRoot(BinarySelectStatement selectStatement) {
    Operator root;

    checkIsSetOperator(selectStatement);

    root = initUnion(selectStatement);
    root = root != null ? root : initExcept(selectStatement);
    root = root != null ? root : initIntersect(selectStatement);

    root = buildOrderByPaths(selectStatement, root);

    root = buildLimit(selectStatement, root);

    root = buildOuterClauses(selectStatement, root);

    return root;
  }

  /**
   * 根据UnarySelectStatement，生成一个操作符树
   *
   * @param selectStatement Select上下文
   * @return 生成的操作符树
   */
  /*
  大体步骤如下：
  1.首先根据SelectStatement的Project、Join、From部分，初始化一个操作符树，最终只会调用其中一个init函数
  2.检查操作符树是否为空，或者metaManager是否有可写的存储引擎，或者SubQuery是否有freeVariables
  3.按顺序处理其他相关操作符，并加入到操作符树中

  今后拓展generator时，应该该按照通过添加相应函数来拓展，而不是直接把逻辑写在该函数中
  1.添加初始化逻辑时，应该实现一个init函数，如果满足条件则返回一个操作符树，否则返回null。
  2.添加针对某个操作符的构建逻辑时，应该写一个build函数，如果满足条件则在root之上构建一个操作符，否则返回原root。
  3.添加检查逻辑时，应该写一个check函数，如果根据条件返回true/false,或者不满足条件时抛出异常。
  */
  private Operator generateRoot(UnarySelectStatement selectStatement) {
    Operator root;

    root = initProjectWaitingForPath(selectStatement);
    root = root != null ? root : initFilterAndMergeFragmentsWithJoin(selectStatement);
    root = root != null ? root : initFromPart(selectStatement);
    root = root != null ? root : initSelectConstArith(selectStatement);
    root = root != null ? root : initFilterAndMergeFragments(selectStatement);

    if (!checkRoot(root) && !checkIsMetaWritable()) {
      return null;
    }
    checkSubQueryHasFreeVariables(selectStatement);

    boolean isKeyFiltered = isKeyFiltered(selectStatement);
    if (isKeyFiltered) {
      root = buildAddKeyColumn(selectStatement, root);
    }

    root = buildWhereSubQuery(selectStatement, root);

    root = buildValueFilter(selectStatement, root);

    if (!isKeyFiltered) {
      root = buildAddKeyColumn(selectStatement, root);
    }

    root = buildSelectSubQuery(selectStatement, root);

    root = buildGroupByQuery(selectStatement, root);

    root = buildDownSampleQuery(selectStatement, root);

    root = buildAggregateQuery(selectStatement, root);

    root = buildMappingQuery(selectStatement, root);

    root = buildSimpleQuery(selectStatement, root);

    root = buildHavingSubQuery(selectStatement, root);

    root = buildHavingFilter(selectStatement, root);

    root = buildRowTransform(selectStatement, root);

    root = buildDistinct(selectStatement, root);

    root = buildOrderByPaths(selectStatement, root);

    root = buildLimit(selectStatement, root);

    root = buildAddSequence(selectStatement, root);

    root = buildReorder(selectStatement, root);

    root = buildRename(selectStatement, root);

    root = buildProjectKey(selectStatement, root);

    root = buildOuterClauses(selectStatement, root);

    root = buildValueToMeta(selectStatement, root);

    return root;
  }

  /**
   * 如果selectStatement是SubQuery,检查它的freeVariables是否为空，为空则抛出异常
   *
   * @param selectStatement Select上下文
   */
  private static void checkSubQueryHasFreeVariables(UnarySelectStatement selectStatement) {
    if (selectStatement.isSubQuery()) {
      return;
    }
    selectStatement.initFreeVariables();
    List<String> freeVariables = selectStatement.getFreeVariables();
    if (!freeVariables.isEmpty()) {
      throw new RuntimeException(
          String.format(
              "Unexpected paths' name: %s, check if there exists missing prefix.", freeVariables));
    }
  }

  /**
   * 如果root为空或者metaManager没有可写的存储引擎，返回false
   *
   * @param root 根节点
   * @return 如果root为空或者metaManager没有可写的存储引擎，返回false
   */
  private boolean checkRoot(Operator root) {
    return root != null;
  }

  private boolean checkIsMetaWritable() {
    return metaManager.hasWritableStorageEngines();
  }

  /**
   * 检查BinarySelectStatement的Set Operator Type是否是Union, Except, Intersect, 不是则抛出异常
   *
   * @param selectStatement Select上下文
   */
  private static void checkIsSetOperator(BinarySelectStatement selectStatement) {
    if (!OperatorType.isSetOperator(selectStatement.getSetOperator())) {
      throw new RuntimeException("Unknown set operator type: " + selectStatement.getSetOperator());
    }
  }

  /**
   * 获取SelectStatement的Column列表
   *
   * @param selectStatement Select上下文
   * @return Column列表
   */
  private List<String> getOrderList(SelectStatement selectStatement) {
    List<String> orderList = new ArrayList<>();
    selectStatement
        .getExpressions()
        .forEach(
            expression -> {
              String order =
                  expression.hasAlias() ? expression.getAlias() : expression.getColumnName();
              orderList.add(order);
            });

    return orderList;
  }

  /**
   * 如果BinarySelectStatement的Set Operator Type是Union, 根据它的左右子查询，初始化一个Union操作符及子树
   *
   * @param selectStatement Select上下文
   * @return Union操作符及子树；如果Set Operator Type不是Union，返回null
   */
  private Operator initUnion(BinarySelectStatement selectStatement) {
    if (selectStatement.getSetOperator() != OperatorType.Union) {
      return null;
    }

    SelectStatement leftQuery = selectStatement.getLeftQuery();
    SelectStatement rightQuery = selectStatement.getRightQuery();

    return new Union(
        new OperatorSource(generateRoot(leftQuery)),
        new OperatorSource(generateRoot(rightQuery)),
        getOrderList(leftQuery),
        getOrderList(rightQuery),
        selectStatement.isDistinct());
  }
  /**
   * 如果BinarySelectStatement的Set Operator Type是Except, 根据它的左右子查询，初始化一个Except操作符及子树
   *
   * @param selectStatement Select上下文
   * @return Except操作符及子树；如果Set Operator Type不是Except，返回null
   */
  private Operator initExcept(BinarySelectStatement selectStatement) {
    if (selectStatement.getSetOperator() != OperatorType.Except) {
      return null;
    }
    SelectStatement leftQuery = selectStatement.getLeftQuery();
    SelectStatement rightQuery = selectStatement.getRightQuery();

    return new Except(
        new OperatorSource(generateRoot(leftQuery)),
        new OperatorSource(generateRoot(rightQuery)),
        getOrderList(leftQuery),
        getOrderList(rightQuery),
        selectStatement.isDistinct());
  }

  /**
   * 如果BinarySelectStatement的Set Operator Type是Intersect, 根据它的左右子查询，初始化一个Intersect操作符及子树
   *
   * @param selectStatement Select上下文
   * @return Intersect操作符及子树；如果Set Operator Type不是Intersect，返回null
   */
  private Operator initIntersect(BinarySelectStatement selectStatement) {
    if (selectStatement.getSetOperator() != OperatorType.Intersect) {
      return null;
    }
    SelectStatement leftQuery = selectStatement.getLeftQuery();
    SelectStatement rightQuery = selectStatement.getRightQuery();

    return new Intersect(
        new OperatorSource(generateRoot(leftQuery)),
        new OperatorSource(generateRoot(rightQuery)),
        getOrderList(leftQuery),
        getOrderList(rightQuery),
        selectStatement.isDistinct());
  }

  /**
   * 如果SelectStatement的from部分不为空，从from部分初始化一个操作符树
   *
   * @param selectStatement select语句上下文
   * @return from部分的操作符树；如果from部分为空，返回null
   */
  private Operator initFromPart(UnarySelectStatement selectStatement) {
    if (selectStatement.getFromParts().isEmpty()) {
      return null;
    }

    Operator root;
    FromPart fromPart = selectStatement.getFromPart(0);
    switch (fromPart.getType()) {
      case Path:
        policy.notify(selectStatement);
        root =
            filterAndMergeFragments(selectStatement, new ArrayList<>(selectStatement.getPathSet()));
        break;
      case SubQuery:
        SubQueryFromPart subQueryFromPart = (SubQueryFromPart) fromPart;
        root = generateRoot(subQueryFromPart.getSubQuery());
        break;
      case Cte:
        CteFromPart cteFromPart = (CteFromPart) fromPart;
        root = cteFromPart.getRoot().copy();
        break;
      case ShowColumns:
        ShowColumnsFromPart showColumnsFromPart = (ShowColumnsFromPart) fromPart;
        root = new ShowColumns(new GlobalSource(), showColumnsFromPart.getShowColumnsStatement());
        break;
      default:
        throw new RuntimeException("Unknown FromPart type: " + fromPart.getType());
    }
    if (fromPart.isRenamed()) {
      root = rename(root, fromPart.getAliasList(), fromPart.getReferences());
    }
    return root;
  }

  private static Operator rename(
      Operator root, List<Pair<String, String>> aliasList, Map<String, String> references) {
    return new Rename(new OperatorSource(root), aliasList, new ArrayList<>(), references);
  }

  /**
   * 如果SelectStatement的select部分全为常数表达式且from部分为空，构造以ConstantSource为输入Project操作符来初始化操作符树
   *
   * @param selectStatement select语句上下文
   * @return 以ConstantSource为输入Project操作符的操作符树；
   */
  private Operator initSelectConstArith(UnarySelectStatement selectStatement) {
    if (!selectStatement.isAllConstArith() || !selectStatement.getFromParts().isEmpty()) {
      return null;
    }
    List<String> columnNames =
        selectStatement.getExpressions().stream()
            .map(Expression::getColumnName)
            .collect(Collectors.toList());
    return new Project(new ConstantSource(selectStatement.getExpressions()), columnNames, null);
  }

  /**
   * 如果SelectStatement有Join部分，根据Tag Filter和Path Prefix过滤选择Fragments,并将它们Join成一个操作符树
   *
   * @param selectStatement Select上下文
   * @return Join操作符树；如果没有Join部分，返回null
   */
  private Operator initFilterAndMergeFragmentsWithJoin(UnarySelectStatement selectStatement) {
    if (!selectStatement.hasJoinParts()) {
      return null;
    }
    TagFilter tagFilter = selectStatement.getTagFilter();

    List<Operator> joinList = new ArrayList<>();
    // 1. get all data of single prefix like a.* or b.*
    selectStatement
        .getFromParts()
        .forEach(
            fromPart -> {
              Operator root;
              switch (fromPart.getType()) {
                case Path:
                  PathFromPart pathFromPart = (PathFromPart) fromPart;
                  List<String> pathList;
                  List<String> pathSet = new ArrayList<>(selectStatement.getPathSet());
                  if (pathSet.stream()
                      .anyMatch(path -> path.startsWith("*") || path.endsWith("*"))) {
                    pathList = Collections.singletonList(pathFromPart.getOriginPrefix() + ".*");
                  } else {
                    pathList =
                        pathSet.stream()
                            .filter(path -> path.startsWith(pathFromPart.getOriginPrefix() + "."))
                            .collect(Collectors.toList());
                  }
                  if (pathList.isEmpty()) {
                    // 没有用到该部分的任何列，但它的行仍参与连接
                    pathList = Collections.singletonList(pathFromPart.getOriginPrefix() + ".*");
                  }
                  root = filterAndMergeFragments(selectStatement, pathList);
                  break;
                case SubQuery:
                  SubQueryFromPart subQueryFromPart = (SubQueryFromPart) fromPart;
                  root = generateRoot(subQueryFromPart.getSubQuery());
                  break;
                case Cte:
                  CteFromPart cteFromPart = (CteFromPart) fromPart;
                  root = cteFromPart.getRoot().copy();
                  break;
                case ShowColumns:
                  ShowColumnsFromPart showColumnsFromPart = (ShowColumnsFromPart) fromPart;
                  root =
                      new ShowColumns(
                          new GlobalSource(), showColumnsFromPart.getShowColumnsStatement());
                  break;
                default:
                  throw new RuntimeException("Unknown FromPart type: " + fromPart.getType());
              }
              if (fromPart.isRenamed()) {
                root = rename(root, fromPart.getAliasList(), fromPart.getReferences());
              }
              joinList.add(root);
            });
    // 2. merge by declare
    List<String> keyColumns = selectStatement.getKeyClause().getSourceColumns();
    int keyCount = 0;
    Operator left = joinList.get(0);
    String prefixA = selectStatement.getFromPart(0).getPrefix();
    for (int i = 1; i < joinList.size(); i++) {
      JoinCondition joinCondition = selectStatement.getFromPart(i).getJoinCondition();
      Operator right = joinList.get(i);

      String prefixB = selectStatement.getFromPart(i).getPrefix();

      Filter filter = joinCondition.getFilter();
      List<String> joinColumns = joinCondition.getJoinColumns();
      boolean isNaturalJoin = JoinType.isNaturalJoin(joinCondition.getJoinType());
      boolean isJoinByKey = joinCondition.isJoinByKey();

      if (!isJoinByKey && !keyColumns.isEmpty()) {
        // KEY是每个来源各自的行键
        if (keyCount == 0) {
          left = addKeyColumn(left, keyColumns.get(keyCount++), selectStatement, 0, i);
        }
        right = addKeyColumn(right, keyColumns.get(keyCount++), selectStatement, i, i + 1);
      }

      if (!joinColumns.isEmpty() || isNaturalJoin) {
        if (prefixA == null || prefixB == null) {
          throw new RuntimeException(
              "A natural join or a join with USING should have two public prefix");
        }
      }

      JoinAlgType joinAlgType = JoinAlgType.chooseJoinAlg(filter, isNaturalJoin, joinColumns);
      OuterJoinType outerJoinType = null;
      switch (joinCondition.getJoinType()) {
        case CrossJoin:
          left =
              new CrossJoin(new OperatorSource(left), new OperatorSource(right), prefixA, prefixB);
          break;
        case InnerJoin:
        case InnerNaturalJoin:
          left =
              new InnerJoin(
                  new OperatorSource(left),
                  new OperatorSource(right),
                  prefixA,
                  prefixB,
                  filter,
                  joinColumns,
                  isNaturalJoin,
                  isJoinByKey,
                  joinAlgType);
          break;
        case LeftOuterJoin:
        case LeftNaturalJoin:
          outerJoinType = OuterJoinType.LEFT;
        case RightOuterJoin:
        case RightNaturalJoin:
          outerJoinType = outerJoinType == null ? OuterJoinType.RIGHT : outerJoinType;
        case FullOuterJoin:
          outerJoinType = outerJoinType == null ? OuterJoinType.FULL : outerJoinType;
          left =
              new OuterJoin(
                  new OperatorSource(left),
                  new OperatorSource(right),
                  prefixA,
                  prefixB,
                  outerJoinType,
                  filter,
                  joinColumns,
                  isNaturalJoin,
                  isJoinByKey,
                  joinAlgType);
          break;
        default:
          break;
      }

      left =
          detectAndTranslateCorrelatedVariables(
              selectStatement.getFromPart(i).getFreeVariables(), selectStatement, i, left);

      prefixA = prefixB;
    }
    return left;
  }

  /**
   * 如果SelectStatement有ValueToSelectedPath，初始化生成一个ProjectWaitingForPath操作符
   *
   * @param selectStatement Select上下文
   * @return ProjectWaitingForPath操作符；如果没有ValueToSelectedPath，返回null
   */
  private static Operator initProjectWaitingForPath(UnarySelectStatement selectStatement) {
    if (selectStatement.hasValueToSelectedPath()) {
      return new ProjectWaitingForPath(selectStatement);
    }
    return null;
  }

  /**
   * 根据UnarySelectStatement，初始化一个根据Path过滤并合并Fragments的操作符树。
   * 该函数会在SelectStatement无From部分、无Join部分、无Project部分时被调用
   *
   * @param selectStatement Select上下文
   * @return 根据Path过滤并合并Fragments的操作符树
   */
  private Operator initFilterAndMergeFragments(UnarySelectStatement selectStatement) {
    policy.notify(selectStatement);
    return filterAndMergeFragments(selectStatement, new ArrayList<>(selectStatement.getPathSet()));
  }

  /**
   * 如果SelectStatement有LIMIT子句，在root之上构建一个Limit操作符
   *
   * @param selectStatement Select上下文
   * @param root 当前根节点
   * @return 添加了Limit操作符的根节点；如果没有LIMIT子句，返回原根节点
   */
  private static Operator buildLimit(SelectStatement selectStatement, Operator root) {
    if (!selectStatement.hasLimit()) {
      return root;
    }
    return new Limit(
        new OperatorSource(root),
        (int) selectStatement.getLimit(),
        (int) selectStatement.getOffset());
  }

  /**
   * 如果SelectStatement有Order By子句，在root之上构建一个Sort操作符
   *
   * @param selectStatement Select上下文
   * @param root 当前根节点
   * @return 添加了Sort操作符的根节点；如果没有Order By子句，返回原根节点
   */
  private static Operator buildOrderByPaths(SelectStatement selectStatement, Operator root) {
    if (selectStatement.getOrderByExpressions().isEmpty()) {
      return root;
    }
    List<Sort.SortType> sortTypes = new ArrayList<>();
    selectStatement
        .getAscendingList()
        .forEach(
            isAscending -> sortTypes.add(isAscending ? Sort.SortType.ASC : Sort.SortType.DESC));
    return new Sort(new OperatorSource(root), selectStatement.getOrderByExpressions(), sortTypes);
  }

  /**
   * 如果SelectStatement的QueryType是SimpleQuery，在root之上构建相关操作符
   *
   * @param selectStatement Select上下文
   * @param root 当前根节点
   * @return 添加了相关操作符的根节点；如果QueryType不是SimpleQuery，返回原根节点
   */
  private static Operator buildSimpleQuery(UnarySelectStatement selectStatement, Operator root) {
    if (selectStatement.getQueryType() != QueryType.SimpleQuery) {
      return root;
    }
    Set<String> selectedPath = new HashSet<>();
    selectStatement
        .getBaseExpressionList()
        .forEach(expression -> selectedPath.add(expression.getPathName()));
    if (!selectStatement.hasValueToSelectedPath()) {
      // 排序用到的列可能没有被选中
      ExpressionUtils.getBaseExpressionList(selectStatement.getOrderByExpressions(), false).stream()
          .map(BaseExpression::getPathName)
          .filter(path -> selectedPath.stream().noneMatch(p -> StringUtils.match(path, p)))
          .collect(Collectors.toList())
          .forEach(selectedPath::add);
    }

    Project project =
        new Project(
            new OperatorSource(root),
            new ArrayList<>(selectedPath),
            selectStatement.getTagFilter(),
            selectStatement.hasValueToSelectedPath());
    if (!selectStatement.hasValueToSelectedPath()) {
      project.setStoredColumns(getStoredColumns(selectStatement, selectedPath));
      List<String> valueColumns = getValueColumns(selectStatement);
      if (!selectStatement.needRowTransform() && readsOtherColumns(selectStatement, valueColumns)) {
        project.setValueColumns(valueColumns);
      }
    }
    return project;
  }

  /** The names in the storage engines of the columns, or patterns, that a query reads directly. */
  private static Map<String, String> getStoredColumns(
      UnarySelectStatement selectStatement, Set<String> columns) {
    Map<String, String> storedColumns = new HashMap<>();
    // USING merges the columns that it names, so that one of them is missing on purpose
    Set<String> merged = new HashSet<>();
    for (FromPart fromPart : selectStatement.getFromParts()) {
      JoinCondition joinCondition = fromPart.getJoinCondition();
      if (joinCondition != null) {
        if (JoinType.isNaturalJoin(joinCondition.getJoinType())) {
          return storedColumns;
        }
        merged.addAll(joinCondition.getJoinColumns());
      }
    }
    for (FromPart fromPart : selectStatement.getFromParts()) {
      if (!(fromPart instanceof PathFromPart)) {
        continue;
      }
      String prefix = fromPart.getPrefix();
      for (String column : columns) {
        if (KeyClause.isInternal(column)
            || (StringUtils.isPattern(column)
                && (!merged.isEmpty() || !selectStatement.isCompleteWildcards()))
            || (column.startsWith(prefix + ".")
                && merged.contains(column.substring(prefix.length() + 1)))) {
          continue;
        }
        if (column.equals(Constants.ALL_PATH)) {
          storedColumns.put(
              prefix + Constants.ALL_PATH_SUFFIX,
              fromPart.getOriginPrefix() + Constants.ALL_PATH_SUFFIX);
        } else if (column.startsWith(prefix + ".")) {
          storedColumns.put(column, fromPart.getOriginPrefix() + column.substring(prefix.length()));
        }
      }
    }
    return storedColumns;
  }

  /** The columns in which a row needs a value, empty if all rows belong to the result. */
  private static List<String> getValueColumns(UnarySelectStatement selectStatement) {
    if (selectStatement.getQueryType() != QueryType.SimpleQuery
        || selectStatement.hasValueToSelectedPath()
        || selectStatement.isRetainNullRows()
        || selectStatement.retainsAllNullRows()) {
      return Collections.emptyList();
    }
    return selectStatement.getExpressions().stream()
        .filter(
            expression ->
                expression.hasAlias()
                    || !selectStatement.getKeyClause().isKeyColumn(expression.getColumnName()))
        .map(Expression::getColumnName)
        .collect(Collectors.toList());
  }

  /** Whether a row can be there only because of columns that are not selected. */
  private static boolean readsOtherColumns(
      UnarySelectStatement selectStatement, List<String> selected) {
    List<String> columns =
        new ArrayList<>(FilterUtils.getAllPathsFromFilter(selectStatement.getFilter()));
    columns.addAll(ExprUtils.getPathFromExprList(selectStatement.getOrderByExpressions()));
    selectStatement
        .getWhereSubQueryParts()
        .forEach(part -> columns.addAll(part.getFreeVariables()));
    selectStatement.getFromParts().stream()
        .filter(part -> !(part instanceof PathFromPart))
        .forEach(part -> columns.addAll(part.getPatterns()));
    Set<String> names = new HashSet<>(selected);
    return columns.stream()
        .filter(column -> !KeyClause.isInternal(column) && !column.startsWith(MarkJoin.MARK_PREFIX))
        .anyMatch(
            column ->
                !names.contains(column)
                    && selected.stream()
                        .noneMatch(
                            pattern ->
                                StringUtils.isPattern(pattern)
                                    && StringUtils.match(column, pattern)));
  }

  /**
   * 如果SelectStatement的QueryType是MappingQuery，在root之上构建相关操作符
   *
   * @param selectStatement Select上下文
   * @param root 当前根节点
   * @return 添加了相关操作符的根节点；如果QueryType不是MappingQuery，返回原根节点
   */
  private static Operator buildMappingQuery(UnarySelectStatement selectStatement, Operator root) {
    if (selectStatement.getQueryType() != QueryType.MappingQuery) {
      return root;
    }
    List<FunctionCall> functionCallList = getFunctionCallList(selectStatement, MappingType.Mapping);
    return new MappingTransform(new OperatorSource(root), functionCallList);
  }

  /**
   * 如果SelectStatement的QueryType是AggregateQuery，在root之上构建相关操作符
   *
   * @param selectStatement Select上下文
   * @param root 当前根节点
   * @return 添加了相关操作符的根节点；如果QueryType不是AggregateQuery，返回原根节点
   */
  private static Operator buildAggregateQuery(UnarySelectStatement selectStatement, Operator root) {
    if (selectStatement.getQueryType() != QueryType.AggregateQuery) {
      return root;
    }
    List<FunctionCall> functionCallList =
        getFunctionCallList(selectStatement, MappingType.SetMapping);
    return new SetTransform(new OperatorSource(root), functionCallList);
  }

  /**
   * 如果SelectStatement的QueryType是GroupByQuery，在root之上构建相关操作符
   *
   * @param selectStatement Select上下文
   * @param root 当前根节点
   * @return 添加了相关操作符的根节点；如果QueryType不是GroupByQuery，返回原根节点
   */
  private Operator buildGroupByQuery(UnarySelectStatement selectStatement, Operator root) {
    if (selectStatement.getQueryType() != QueryType.GroupByQuery) {
      return root;
    }
    List<FunctionCall> functionCallList =
        getFunctionCallList(selectStatement, MappingType.SetMapping);
    return new GroupBy(
        new OperatorSource(root), selectStatement.getGroupByExpressions(), functionCallList);
  }

  /**
   * 如果SelectStatement的QueryType是DownSampleQuery，在root之上构建相关操作符
   *
   * @param selectStatement Select上下文
   * @param root 当前根节点
   * @return 添加了相关操作符的根节点；如果QueryType不是DownSampleQuery，返回原根节点
   */
  private Operator buildDownSampleQuery(UnarySelectStatement selectStatement, Operator root) {
    if (selectStatement.getQueryType() != QueryType.DownSampleQuery) {
      return root;
    }
    List<FunctionCall> functionCallList =
        getFunctionCallList(selectStatement, MappingType.SetMapping);
    root =
        new Downsample(
            new OperatorSource(root),
            selectStatement.getPrecision(),
            selectStatement.getSlideDistance(),
            functionCallList,
            new KeyRange(selectStatement.getStartKey(), selectStatement.getEndKey()),
            selectStatement.isImplicitDownsampleInterval());
    String windowColumn = selectStatement.getKeyClause().getWindowColumn();
    return windowColumn == null
        ? root
        : new AddKeyColumn(
            new OperatorSource(root), windowColumn, Collections.singletonList(Constants.ALL_PATH));
  }

  /**
   * 根据SelectStatement构建查询树的AddSequence操作符
   *
   * @param selectStatement Select上下文
   * @param root 当前根节点
   * @return 添加了AddSequence操作符的根节点；如果没有Sequence，返回原根节点
   */
  private Operator buildAddSequence(UnarySelectStatement selectStatement, Operator root) {
    List<SequenceExpression> sequences = selectStatement.getSequenceExpressionList();
    if (!sequences.isEmpty()) {
      List<Long> startList = new ArrayList<>();
      List<Long> incrementList = new ArrayList<>();
      List<String> columns = new ArrayList<>();
      sequences.forEach(
          sequence -> {
            startList.add(sequence.getStart());
            incrementList.add(sequence.getIncrement());
            columns.add(sequence.getColumnName());
          });
      root = new AddSequence(new OperatorSource(root), startList, incrementList, columns);
    }
    return root;
  }

  /** The names of the columns that such a function returns do not tell which call they are from. */
  private static boolean hasUDFWithArgs(UnarySelectStatement selectStatement) {
    return selectStatement.getExpressions().stream()
        .anyMatch(
            expression -> {
              if (!(expression instanceof FuncExpression)) {
                return false;
              }
              FuncExpression funcExpression = ((FuncExpression) expression);
              return funcExpression.isPyUDF()
                  && (!funcExpression.getArgs().isEmpty() || !funcExpression.getKvargs().isEmpty());
            });
  }

  /** Names like "n.v + 1" look like columns of "n.*", but they are not. */
  private static Set<String> getColumnsWithoutWildcard(List<Expression> expressions) {
    List<Expression> wildcards =
        expressions.stream()
            .filter(expression -> StringUtils.isPattern(expression.getColumnName()))
            .collect(Collectors.toList());
    if (wildcards.isEmpty()) {
      return Collections.emptySet();
    }
    return expressions.stream()
        .filter(
            expression ->
                !wildcards.contains(expression)
                    && wildcards.stream()
                        .noneMatch(wildcard -> ExpressionUtils.covers(wildcard, expression)))
        .map(Expression::getColumnName)
        .collect(Collectors.toSet());
  }

  /**
   * 根据SelectStatement构建查询树的Reorder操作符
   *
   * @param selectStatement Select上下文
   * @param root 当前根节点
   * @return 添加了Reorder操作符的根节点
   */
  private static Operator buildReorder(UnarySelectStatement selectStatement, Operator root) {
    if (selectStatement.isLastFirst()) {
      root = new Reorder(new OperatorSource(root), Arrays.asList("path", "value"));
    } else if (hasUDFWithArgs(selectStatement)) {
      root = new Reorder(new OperatorSource(root), new ArrayList<>(Collections.singletonList("*")));
    } else {
      List<String> order = new ArrayList<>();
      List<Boolean> isPyUDF = new ArrayList<>();
      selectStatement
          .getExpressions()
          .forEach(
              expression -> {
                if (expression.getType().equals(Expression.ExpressionType.FromValue)) {
                  return;
                }
                if (expression.getType().equals(Expression.ExpressionType.Function)) {
                  isPyUDF.add(((FuncExpression) expression).isPyUDF());
                } else {
                  isPyUDF.add(false);
                }
                String colName = expression.getColumnName();
                order.add(colName);
              });
      Reorder reorder =
          new Reorder(
              new OperatorSource(root), order, isPyUDF, selectStatement.hasValueToSelectedPath());
      reorder.setExcluded(getColumnsWithoutWildcard(selectStatement.getExpressions()));
      // AS may still give the columns different names
      reorder.setUnique(
          selectStatement.hasUniqueColumns() && selectStatement.getSelectAliasList().isEmpty());
      root = reorder;
    }
    return root;
  }

  /**
   * 如果SelectStatement有AliasList, 在root之上构建一个Rename操作符
   *
   * @param selectStatement Select上下文
   * @param root 当前根节点
   * @return 添加了Rename操作符的根节点；如果没有AliasList，返回原根节点
   */
  private static Operator buildRename(UnarySelectStatement selectStatement, Operator root) {
    List<Pair<String, String>> aliasList = selectStatement.getSelectAliasList();
    if (!aliasList.isEmpty()) {
      Rename rename = new Rename(new OperatorSource(root), aliasList);
      rename.setUnique(selectStatement.hasUniqueColumns() && !hasUDFWithArgs(selectStatement));
      root = rename;
    }
    return root;
  }

  /** Sort and limit the result by the clauses after the brackets around the query. */
  private static Operator buildOuterClauses(SelectStatement selectStatement, Operator root) {
    for (SelectStatement.OuterClauses clauses : selectStatement.getOuterClauses()) {
      OrderByClause orderBy = clauses.getOrderByClause();
      if (!orderBy.getOrderByExpressions().isEmpty()) {
        root =
            new Sort(
                new OperatorSource(root),
                orderBy.getOrderByExpressions(),
                orderBy.getAscendingList().stream()
                    .map(ascending -> ascending ? Sort.SortType.ASC : Sort.SortType.DESC)
                    .collect(Collectors.toList()));
      }
      LimitClause limit = clauses.getLimitClause();
      if (limit.getLimit() != Integer.MAX_VALUE || limit.getOffset() != 0) {
        root = new Limit(new OperatorSource(root), limit.getLimit(), limit.getOffset());
      }
    }
    return root;
  }

  /** Whether the condition needs the column with the row key, or an outer query moves it. */
  private static boolean isKeyFiltered(UnarySelectStatement selectStatement) {
    String column = selectStatement.getKeyClause().getInputColumn();
    if (column == null) {
      return false;
    }
    return !selectStatement.getWhereSubQueryParts().isEmpty()
        || (selectStatement.getFreeVariables() != null
            && !selectStatement.getFreeVariables().isEmpty())
        || FilterUtils.getAllPathsFromFilter(selectStatement.getFilter()).contains(column);
  }

  /** 将from部分中[start, end)这些来源的行键加为一列 */
  private static Operator addKeyColumn(
      Operator root, String column, UnarySelectStatement selectStatement, int start, int end) {
    List<String> patterns =
        selectStatement.getFromParts().subList(start, end).stream()
            .flatMap(part -> part.getPatterns().stream())
            .collect(Collectors.toList());
    return new AddKeyColumn(new OperatorSource(root), column, patterns);
  }

  /** Add the column that the expressions of the query read the row key from, if there are any. */
  private static Operator buildAddKeyColumn(UnarySelectStatement selectStatement, Operator root) {
    String column = selectStatement.getKeyClause().getInputColumn();
    if (column == null) {
      return root;
    }
    return new AddKeyColumn(
        new OperatorSource(root),
        column,
        selectStatement.retainsAllNullRows()
            ? Collections.singletonList(Constants.ALL_PATH)
            : new ArrayList<>(selectStatement.getPathSet()));
  }

  /** Decide on the row key of the result if the query uses the row key. */
  private static Operator buildProjectKey(UnarySelectStatement selectStatement, Operator root) {
    KeyClause keyClause = selectStatement.getKeyClause();
    if (keyClause.getResultUse() == KeyClause.ResultUse.Columns
        && keyClause.getReplacementColumn() != null) {
      return new ProjectKey(
          new OperatorSource(root),
          ProjectKey.KeyType.Checked,
          keyClause.getReplacementColumn(),
          true);
    }
    if (!keyClause.isUsed() || keyClause.getResultUse() != KeyClause.ResultUse.RowKey) {
      return root;
    }
    String selected =
        keyClause.getWindowColumn() != null
            ? keyClause.getWindowColumn()
            : keyClause.getInputColumn();
    ProjectKey.KeyType type;
    String keyColumn = null;
    if (keyClause.getReplacementColumn() != null) {
      type = ProjectKey.KeyType.Replaced;
      keyColumn = keyClause.getReplacementColumn();
    } else if (selectStatement.showsKey()) {
      type = ProjectKey.KeyType.Selected;
      keyColumn = selected;
    } else {
      type = selectStatement.selectsKey() ? ProjectKey.KeyType.None : ProjectKey.KeyType.Unchanged;
    }
    return new ProjectKey(
        new OperatorSource(root), type, keyColumn, selectStatement.retainsAllNullRows());
  }

  /**
   * 如果SelectStatement有ValueToSelectedPath, 在root之上构建一个ValueToSelectedPath操作符
   *
   * @param selectStatement Select上下文
   * @param root 当前根节点
   * @return 添加了ValueToSelectedPath操作符的根节点；如果没有ValueToSelectedPath，返回原根节点
   */
  private Operator buildValueToMeta(UnarySelectStatement selectStatement, Operator root) {
    if (!selectStatement.hasValueToSelectedPath()) {
      return root;
    }
    List<Source> valueToMetaList = new ArrayList<>();
    selectStatement
        .getExpressions()
        .forEach(
            expression -> {
              if (expression.getType().equals(Expression.ExpressionType.FromValue)) {
                FromValueExpression fvExpression = (FromValueExpression) expression;
                Operator child = generateRoot(fvExpression.getSubStatement());

                String prefix = "";
                if (selectStatement.isFromSinglePath()) {
                  prefix = selectStatement.getFromPart(0).getOriginPrefix();
                }

                valueToMetaList.add(
                    new OperatorSource(new ValueToSelectedPath(new OperatorSource(child), prefix)));
              }
            });
    root = new FoldedOperator(valueToMetaList, root);

    return root;
  }

  /**
   * 如果SelectStatement有Distinct, 在root之上构建一个Distinct操作符
   *
   * @param selectStatement Select上下文
   * @param root 当前根节点
   * @return 添加了Distinct操作符的根节点；如果没有Distinct，返回原根节点
   */
  private static Operator buildDistinct(UnarySelectStatement selectStatement, Operator root) {
    if (!selectStatement.isDistinct()) {
      return root;
    }
    List<String> patterns = new ArrayList<>();
    for (Expression expression : selectStatement.getExpressions()) {
      patterns.add(expression.getColumnName());
    }
    root = new Distinct(new OperatorSource(root), patterns);

    return root;
  }

  /**
   * 如果SelectStatement有RowTransform, 在root之上构建一个RowTransform操作符
   *
   * @param selectStatement Select上下文
   * @param root 当前根节点
   * @return 添加了RowTransform操作符的根节点；如果没有RowTransform，返回原根节点
   */
  private static Operator buildRowTransform(UnarySelectStatement selectStatement, Operator root) {
    if (!selectStatement.needRowTransform()) {
      return root;
    }
    List<Expression> expressions = selectStatement.getExpressions();
    if (!selectStatement.isDistinct()) {
      // ORDER BY may use columns that the query does not select.
      Set<String> selected =
          expressions.stream().map(Expression::getColumnName).collect(Collectors.toSet());
      for (Expression orderBy : selectStatement.getOrderByExpressions()) {
        if (selected.contains(orderBy.getColumnName())) {
          continue;
        }
        ExpressionUtils.getBaseExpressionList(Collections.singletonList(orderBy), false).stream()
            .filter(
                column -> expressions.stream().noneMatch(e -> ExpressionUtils.covers(e, column)))
            .filter(column -> selected.add(column.getColumnName()))
            .forEach(expressions::add);
      }
    }
    List<FunctionCall> functionCallList = FunctionUtils.getFunctionCalls(expressions);
    RowTransform rowTransform = new RowTransform(new OperatorSource(root), functionCallList);
    List<String> valueColumns = getValueColumns(selectStatement);
    if (!valueColumns.isEmpty()) {
      Set<String> auxiliaryColumns =
          expressions.stream().map(Expression::getColumnName).collect(Collectors.toSet());
      valueColumns.forEach(auxiliaryColumns::remove);
      rowTransform.setAuxiliaryColumns(auxiliaryColumns);
    }

    return rowTransform;
  }

  /**
   * 如果SelectStatement有HavingSubQuery, 以root为基础构建一个Join起来的树
   *
   * @param selectStatement Select上下文
   * @param root 当前根节点
   * @return Join起来的带Having子查询的树；如果没有HavingSubQuery，返回原根节点
   */
  private Operator buildHavingSubQuery(UnarySelectStatement selectStatement, Operator root) {
    if (selectStatement.getHavingSubQueryParts().isEmpty()) {
      return root;
    }
    return buildJoinOperatorFromSubQueries(
        selectStatement, root, selectStatement.getHavingSubQueryParts());
  }

  /**
   * 如果SelectStatement有HavingFilter, 在root之上构建一个Select操作符
   *
   * @param selectStatement Select上下文
   * @param root 当前根节点
   * @return 添加了Select操作符的根节点；如果没有HavingFilter，返回原根节点
   */
  private Operator buildHavingFilter(UnarySelectStatement selectStatement, Operator root) {
    if (selectStatement.getHavingFilter() != null) {
      root = new Select(new OperatorSource(root), selectStatement.getHavingFilter(), null);
    }
    return root;
  }

  /**
   * 如果SelectStatement有SelectSubQuery, 以root为基础构建一个Join起来的树
   *
   * @param selectStatement Select上下文
   * @param root 当前根节点
   * @return Join起来的带Select子查询的树；如果没有SelectSubQuery，返回原根节点
   */
  private Operator buildSelectSubQuery(UnarySelectStatement selectStatement, Operator root) {
    if (selectStatement.getSelectSubQueryParts().isEmpty()) {
      return root;
    }
    return buildJoinOperatorFromSubQueries(
        selectStatement, root, selectStatement.getSelectSubQueryParts());
  }

  /**
   * 如果SelectStatement有ValueFilter, 在root之上构建一个Select操作符
   *
   * @param selectStatement Select上下文
   * @param root 当前根节点
   * @return 添加了Select操作符的根节点；如果没有ValueFilter，返回原根节点
   */
  private static Operator buildValueFilter(UnarySelectStatement selectStatement, Operator root) {
    if (!selectStatement.hasValueFilter()) {
      return root;
    }
    return new Select(
        new OperatorSource(root), selectStatement.getFilter(), selectStatement.getTagFilter());
  }

  /**
   * 如果SelectStatement有WhereSubQuery, 以root为基础构建一个Join起来的树
   *
   * @param selectStatement Select上下文
   * @param root 当前根节点
   * @return Join起来的带Where子查询的树；如果没有WhereSubQuery，返回原根节点
   */
  private Operator buildWhereSubQuery(UnarySelectStatement selectStatement, Operator root) {
    if (selectStatement.getWhereSubQueryParts().isEmpty()) {
      return root;
    }
    return buildJoinOperatorFromSubQueries(
        selectStatement, root, selectStatement.getWhereSubQueryParts());
  }

  /** 从子查询构建一个Join起来的子树，用于处理where子查询和having子查询 */
  private Operator buildJoinOperatorFromSubQueries(
      UnarySelectStatement selectStatement, Operator root, List<SubQueryFromPart> subQueryParts) {
    for (SubQueryFromPart whereSubQueryPart : subQueryParts) {
      Operator right = generateRoot(whereSubQueryPart.getSubQuery());

      Filter filter = whereSubQueryPart.getJoinCondition().getFilter();
      String markColumn = whereSubQueryPart.getJoinCondition().getMarkColumn();
      boolean isAntiJoin = whereSubQueryPart.getJoinCondition().isAntiJoin();
      JoinAlgType joinAlgType = JoinAlgType.chooseJoinAlg(filter);

      if (whereSubQueryPart.getJoinCondition().getJoinType() == JoinType.MarkJoin) {
        root =
            new MarkJoin(
                new OperatorSource(root),
                new OperatorSource(right),
                filter,
                markColumn,
                isAntiJoin,
                joinAlgType);
      } else if (whereSubQueryPart.getJoinCondition().getJoinType() == JoinType.SingleJoin) {
        root =
            new SingleJoin(
                new OperatorSource(root), new OperatorSource(right), filter, joinAlgType);
      }
      root =
          detectAndTranslateCorrelatedVariables(
              whereSubQueryPart.getFreeVariables(),
              selectStatement,
              selectStatement.getFromParts().size(),
              root);
    }
    return root;
  }

  /** 根据自由变量判断是否需要将apply算子下推 */
  private static Operator detectAndTranslateCorrelatedVariables(
      List<String> freeVariables, UnarySelectStatement selectStatement, int index, Operator root) {
    List<String> correlatedVariables = new ArrayList<>();
    // 判断右子树中的自由变量是否来自左子树，如果是，记为关联变量
    for (String freeVariable : freeVariables) {
      if (selectStatement.hasAttribute(freeVariable, index)) {
        correlatedVariables.add(freeVariable);
      }
    }
    // 如果存在关联变量，则将apply算子下推
    if (!correlatedVariables.isEmpty()) {
      root = OperatorUtils.translateApply(root, correlatedVariables);
    }
    return root;
  }

  /** 根据Tag Filter和Project Path，过滤并合并Fragments，生成一棵树 */
  private Operator filterAndMergeFragments(
      UnarySelectStatement selectStatement, List<String> pathList) {
    pathList = SortUtils.mergeAndSortPaths(pathList);
    TagFilter tagFilter = selectStatement.getTagFilter();

    ColumnsInterval columnsInterval =
        new ColumnsInterval(pathList.get(0), pathList.get(pathList.size() - 1));

    Pair<Map<KeyInterval, List<FragmentMeta>>, List<FragmentMeta>> pair =
        MetaUtils.getFragmentsByColumnsInterval(selectStatement, columnsInterval);
    Map<KeyInterval, List<FragmentMeta>> fragments = pair.k;
    List<FragmentMeta> dummyFragments = pair.v;

    return MetaUtils.mergeRawData(fragments, dummyFragments, pathList, tagFilter);
  }

  /** 获取对应类型的FunctionCall */
  private static List<FunctionCall> getFunctionCallList(
      UnarySelectStatement selectStatement, MappingType mappingType) {
    List<FunctionCall> functionCallList = new ArrayList<>();
    List<FuncExpression> target = selectStatement.getTargetTypeFuncExprList(mappingType);
    target.forEach(
        expression -> {
          Function function = functionManager.getFunction(expression.getFuncName());
          FunctionParams params = getFunctionParams(expression.getFuncName(), expression);
          functionCallList.add(new FunctionCall(function, params));
        });
    return functionCallList;
  }

  /** 从Expression中获取params */
  private static FunctionParams getFunctionParams(String functionName, FuncExpression expression) {
    FunctionParams params =
        FunctionUtils.isCanUseSetQuantifierFunction(functionName)
            ? new FunctionParams(
                expression.getExpressions(),
                expression.getArgs(),
                expression.getKvargs(),
                expression.isDistinct())
            : new FunctionParams(
                expression.getExpressions(), expression.getArgs(), expression.getKvargs());
    params.setExact(expression.isExact());
    return params;
  }
}
