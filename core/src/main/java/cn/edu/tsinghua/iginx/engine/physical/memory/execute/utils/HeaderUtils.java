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
package cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils;

import static cn.edu.tsinghua.iginx.engine.shared.Constants.WINDOW_END_COL;
import static cn.edu.tsinghua.iginx.engine.shared.Constants.WINDOW_START_COL;
import static cn.edu.tsinghua.iginx.engine.shared.function.system.utils.ValueUtils.isNumericType;
import static cn.edu.tsinghua.iginx.sql.SQLConstant.DOT;
import static cn.edu.tsinghua.iginx.thrift.DataType.BOOLEAN;

import cn.edu.tsinghua.iginx.engine.physical.exception.InvalidOperatorParameterException;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.expr.FuncExpression;
import cn.edu.tsinghua.iginx.engine.shared.function.Function;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionCall;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionParams;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionType;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionUtils;
import cn.edu.tsinghua.iginx.engine.shared.function.SetMappingFunction;
import cn.edu.tsinghua.iginx.engine.shared.function.system.ArithmeticExpr;
import cn.edu.tsinghua.iginx.engine.shared.operator.AbstractJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.GroupBy;
import cn.edu.tsinghua.iginx.engine.shared.operator.InnerJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.OuterJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.RowTransform;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.JoinAlgType;
import cn.edu.tsinghua.iginx.engine.shared.source.EmptySource;
import cn.edu.tsinghua.iginx.sql.utils.ExpressionUtils;
import cn.edu.tsinghua.iginx.thrift.ColumnRole;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

public class HeaderUtils {

  public static boolean checkFragmentOverlap(Header left, Header right) throws PhysicalException {
    boolean overlap = false;
    for (Field field : left.getFields()) {
      Field other = right.getFieldByName(field.getFullName());
      if (other == null) {
        continue;
      }
      if (field.getRole() == other.getRole()
          && field.getType() != other.getType()
          && right.indexOf(field) < 0) {
        throw new PhysicalException(
            "path "
                + field.getFullName()
                + " has two different types: "
                + field.getType()
                + ", "
                + other.getType());
      }
      overlap = true;
    }
    return overlap;
  }

  public static Header constructNewHead(Header header, String markColumn) {
    List<Field> fields = new ArrayList<>(header.getFields());
    fields.add(new Field(markColumn, BOOLEAN));
    return header.hasKey() ? new Header(Field.KEY, fields) : new Header(fields);
  }

  public static Header constructNewHead(Header headerA, Header headerB, boolean remainKeyA) {
    return constructNewHead(headerA, headerB, remainKeyA, Collections.emptyList());
  }

  public static Header constructNewHead(
      Header headerA, Header headerB, boolean remainKeyA, List<String> extraJoinPaths) {
    List<Field> fields = new ArrayList<>(headerA.getFields());
    headerB
        .getFields()
        .forEach(
            fieldB -> {
              if (!extraJoinPaths.contains(fieldB.getName())) {
                fields.add(fieldB);
              }
            });
    return remainKeyA && headerA.hasKey() ? new Header(Field.KEY, fields) : new Header(fields);
  }

  public static Header constructNewHead(
      Header headerA, Header headerB, String prefixA, String prefixB) {
    List<Field> fields = new ArrayList<>();
    if (headerA.hasKey() && prefixA != null) {
      fields.add(Field.sourceKey(prefixA));
    }
    fields.addAll(headerA.getFields());
    if (headerB.hasKey() && prefixB != null) {
      fields.add(Field.sourceKey(prefixB));
    }
    fields.addAll(headerB.getFields());
    return new Header(fields);
  }

  public static Header constructNewHead(
      Header headerA, Header headerB, String prefixA, String prefixB, List<String> extraJoinPaths) {
    List<Field> fields = new ArrayList<>();
    if (headerA.hasKey()) {
      fields.add(Field.sourceKey(prefixA));
    }
    fields.addAll(headerA.getFields());
    if (headerB.hasKey()) {
      fields.add(Field.sourceKey(prefixB));
    }
    headerB
        .getFields()
        .forEach(
            field -> {
              if (!extraJoinPaths.contains(field.getName())) {
                fields.add(field);
              }
            });
    return new Header(fields);
  }

  public static Header constructNewHead(
      Header headerA,
      Header headerB,
      String prefixA,
      String prefixB,
      boolean cutRight,
      List<String> joinColumns,
      List<String> extraJoinPaths) {
    List<Field> fields = new ArrayList<>();
    if (headerA.hasKey() && prefixA != null) {
      fields.add(Field.sourceKey(prefixA));
    }

    if (cutRight) {
      fields.addAll(headerA.getFields());
    } else {
      List<String> joinPathA = new ArrayList<>();
      joinColumns.forEach(
          joinColumn -> {
            joinPathA.add(prefixA + DOT + joinColumn);
          });
      headerA
          .getFields()
          .forEach(
              field -> {
                if (extraJoinPaths.contains(field.getName())) {
                  return;
                } else if (joinPathA.contains(field.getName())) {
                  return;
                }
                fields.add(field);
              });
    }

    if (headerB.hasKey() && prefixB != null) {
      fields.add(Field.sourceKey(prefixB));
    }

    if (cutRight) {
      List<String> joinPathB = new ArrayList<>();
      joinColumns.forEach(
          joinColumn -> {
            joinPathB.add(prefixB + DOT + joinColumn);
          });
      headerB
          .getFields()
          .forEach(
              field -> {
                if (extraJoinPaths.contains(field.getName())) {
                  return;
                } else if (joinPathB.contains(field.getName())) {
                  return;
                }
                fields.add(field);
              });
    } else {
      fields.addAll(headerB.getFields());
    }

    return new Header(fields);
  }

  public static Pair<int[], Header> constructNewHead(
      Header headerA,
      Header headerB,
      String prefixA,
      String prefixB,
      List<String> joinColumns,
      boolean cutRight) {
    List<Field> fieldsA = headerA.getFields();
    List<Field> fieldsB = headerB.getFields();
    int[] indexOfJoinColumnsInTable = new int[joinColumns.size()];

    List<Field> fields = new ArrayList<>();
    if (headerA.hasKey()) {
      fields.add(Field.sourceKey(prefixA));
    }
    if (cutRight) {
      fields.addAll(fieldsA);
      if (headerB.hasKey()) {
        fields.add(Field.sourceKey(prefixB));
      }
      int i = 0;
      flag:
      for (Field fieldB : fieldsB) {
        for (String joinColumn : joinColumns) {
          if (Objects.equals(fieldB.getName(), prefixB + '.' + joinColumn)) {
            indexOfJoinColumnsInTable[i++] = headerB.indexOf(fieldB);
            continue flag;
          }
        }
        fields.add(fieldB);
      }
    } else {
      int i = 0;
      flag:
      for (Field fieldA : fieldsA) {
        for (String joinColumn : joinColumns) {
          if (Objects.equals(fieldA.getName(), prefixA + '.' + joinColumn)) {
            indexOfJoinColumnsInTable[i++] = headerA.indexOf(fieldA);
            continue flag;
          }
        }
        fields.add(fieldA);
      }
      if (headerB.hasKey()) {
        fields.add(Field.sourceKey(prefixB));
      }
      fields.addAll(fieldsB);
    }
    return new Pair<>(indexOfJoinColumnsInTable, new Header(fields));
  }

  public static Pair<String, String> calculateHashJoinPath(
      Header headerA,
      Header headerB,
      String prefixA,
      String prefixB,
      Filter filter,
      List<String> joinColumns,
      List<String> extraJoinPaths)
      throws InvalidOperatorParameterException {
    String joinPathA = null, joinPathB = null;
    if (!extraJoinPaths.isEmpty()) {
      joinPathA = extraJoinPaths.get(0);
      joinPathB = extraJoinPaths.get(0);
    } else {
      if (!joinColumns.isEmpty()) {
        joinPathA = prefixA + '.' + joinColumns.get(0);
        joinPathB = prefixB + '.' + joinColumns.get(0);
      } else {
        Pair<String, String> path = findHashJoinPath(headerA, headerB, filter);
        if (path == null) {
          throw new InvalidOperatorParameterException(
              String.format(
                  "filter: %s can't be used in hash join, headerA: %s, headerB: %s.",
                  filter, headerA, headerB));
        }
        return path;
      }
    }
    return new Pair<>(joinPathA, joinPathB);
  }

  /** 从一定成立的等值条件中，找出两侧各有一列的条件作为哈希键。没有时返回null */
  private static Pair<String, String> findHashJoinPath(
      Header headerA, Header headerB, Filter filter) {
    if (filter == null) {
      return null;
    }
    for (PathFilter equal : FilterUtils.getEqualPathFilter(filter)) {
      String pathA = equal.getPathA(), pathB = equal.getPathB();
      if (headerA.indexOf(pathA) != -1 && headerB.indexOf(pathB) != -1) {
        return new Pair<>(pathA, pathB);
      } else if (headerA.indexOf(pathB) != -1 && headerB.indexOf(pathA) != -1) {
        return new Pair<>(pathB, pathA);
      }
    }
    return null;
  }

  public static JoinAlgType checkJoinAlg(InnerJoin join, Header headerA, Header headerB) {
    boolean hasJoinColumns = join.isNaturalJoin() || !join.getJoinColumns().isEmpty();
    return checkJoinAlg(join, hasJoinColumns ? null : join.getFilter(), headerA, headerB);
  }

  public static JoinAlgType checkJoinAlg(OuterJoin join, Header headerA, Header headerB) {
    boolean hasJoinColumns = join.isNaturalJoin() || !join.getJoinColumns().isEmpty();
    return checkJoinAlg(join, hasJoinColumns ? null : join.getFilter(), headerA, headerB);
  }

  /**
   * 生成计划时不知道两侧各有哪些列，只要有等值条件就选择哈希连接。执行前再确认一次：等值条件都只涉及一张表时，没有可用的哈希键，改为逐行比较。条件中有不存在的列时不改变，由哈希连接报错
   *
   * @param filter 用来得到哈希键的条件。哈希键来自连接列时为null
   */
  public static JoinAlgType checkJoinAlg(
      AbstractJoin join, Filter filter, Header headerA, Header headerB) {
    JoinAlgType type = join.getJoinAlgType();
    if (type != JoinAlgType.HashJoin
        || filter == null
        || !join.getExtraJoinPrefix().isEmpty()
        || findHashJoinPath(headerA, headerB, filter) != null) {
      return type;
    }
    for (PathFilter equal : FilterUtils.getEqualPathFilter(filter)) {
      if (!hasBothPaths(headerA, equal) && !hasBothPaths(headerB, equal)) {
        return type;
      }
    }
    return JoinAlgType.NestedLoopJoin;
  }

  private static boolean hasBothPaths(Header header, PathFilter filter) {
    return header.indexOf(filter.getPathA()) != -1 && header.indexOf(filter.getPathB()) != -1;
  }

  public static void checkHeadersComparable(Header headerA, Header headerB)
      throws PhysicalException {
    // 检查是否同时有或没有key列
    if (headerA.hasKey() ^ headerB.hasKey()) {
      throw new InvalidOperatorParameterException(
          "Row stream to be union, except or intersect must have key or have not key at the same time. "
              + "Select KEY explicitly or convert it to an ordinary column.");
    }

    // 检查fields数量是否相等
    if (headerA.getFieldSize() != headerB.getFieldSize()) {
      throw new InvalidOperatorParameterException(
          "Row stream to be union, except or intersect must have the same number of fields.");
    }

    // 检查key列的位置是否相同
    List<ColumnRole> rolesA = headerA.getColumnRoles();
    List<ColumnRole> rolesB = headerB.getColumnRoles();
    for (int i = 0; i < Math.max(rolesA.size(), rolesB.size()); i++) {
      if ((i < rolesA.size() && rolesA.get(i) == ColumnRole.ROW_KEY)
          != (i < rolesB.size() && rolesB.get(i) == ColumnRole.ROW_KEY)) {
        throw new InvalidOperatorParameterException(
            "The set operands disagree on the row key at column " + (i + 1) + ".");
      }
    }

    // 没有key列时，fields不能为空
    if (!headerA.hasKey() && headerA.getFieldSize() < 1) {
      throw new InvalidOperatorParameterException(
          "Row stream with no key to be union, except or intersect must have more than one field.");
    }

    // 检查对应位置的field是否可比较
    int size = headerA.getFieldSize();
    DataType typeA, typeB;
    for (int index = 0; index < size; index++) {
      typeA = headerA.getField(index).getType();
      typeB = headerB.getField(index).getType();
      boolean comparable = isNumericType(typeA) && isNumericType(typeB) || typeA.equals(typeB);
      if (!comparable) {
        throw new InvalidOperatorParameterException(
            "Field "
                + headerA.getField(index).getName()
                + "("
                + typeA
                + ") and field "
                + headerB.getField(index).getName()
                + "("
                + typeB
                + ") are incomparable.");
      }
    }
  }

  public static RowTransform checkGroupByHeader(Header header, GroupBy groupBy) {
    Set<Expression> appendExpressions = new HashSet<>();
    for (Expression groupByExpr : groupBy.getGroupByExpressions()) {
      String exprName = groupByExpr.getColumnName();
      boolean found =
          header.getFields().stream().anyMatch(field -> field.getName().equals(exprName));
      if (!found) {
        appendExpressions.add(groupByExpr);
      }
    }

    if (appendExpressions.isEmpty()) {
      return null;
    }
    return appendArithExpressions(header, new ArrayList<>(appendExpressions));
  }

  /**
   * 推断GroupBy没有输入行时的输出表头。此时结果没有行，但仍要带上分组列和聚合列，否则上层的连接等算子会找不到列
   *
   * <p>推断不出类型的列不会出现在结果中：没有数据时分组列可能不存在，Python UDF的返回类型执行后才能得到
   *
   * @param header GroupBy的输入表头
   * @param groupBy GroupBy操作符
   * @return 由分组列和聚合列组成的表头
   */
  public static Header inferGroupByHeader(Header header, GroupBy groupBy) throws PhysicalException {
    List<Field> fields = new ArrayList<>();
    // 分组表达式会先作为新的列加入输入，聚合函数的通配符参数也能匹配到这些列
    List<Field> inputFields = new ArrayList<>(header.getFields());
    for (Expression expression : groupBy.getGroupByExpressions()) {
      String name = expression.getColumnName();
      int index = header.indexOf(name);
      if (index != -1) {
        fields.add(header.getField(index));
      } else {
        addInferredField(fields, header, expression);
        addInferredField(inputFields, header, expression);
      }
    }
    addInferredFields(fields, new Header(inputFields), groupBy.getFunctionCallList());
    return new Header(fields);
  }

  /** 推断Downsample没有输入行时的输出表头，规则与{@link #inferGroupByHeader}相同 */
  public static Header inferDownsampleHeader(Header header, List<FunctionCall> functionCallList) {
    List<Field> fields = new ArrayList<>();
    fields.add(new Field(WINDOW_START_COL, DataType.LONG));
    fields.add(new Field(WINDOW_END_COL, DataType.LONG));
    addInferredFields(fields, header, functionCallList);
    return new Header(Field.KEY, fields);
  }

  /**
   * 推断RowTransform没有输入行时的输出表头
   *
   * <p>算式引用的列不在输入中时，无法区分列不存在和列暂时没有数据，因此仍保留算式的列，供上层算子引用
   *
   * <p>Python UDF的列名执行后才能得到，不会出现在结果中
   */
  public static Header inferRowTransformHeader(Header header, List<FunctionCall> functionCallList) {
    List<Field> fields = new ArrayList<>();
    for (FunctionCall functionCall : functionCallList) {
      Function function = functionCall.getFunction();
      FunctionParams params = functionCall.getParams();
      if (function.getFunctionType() == FunctionType.UDF) {
        continue;
      }
      if (!(function instanceof ArithmeticExpr)) {
        addExpressionField(
            fields,
            header,
            new FuncExpression(
                function.getIdentifier(),
                params.getExpressions(),
                params.getArgs() == null ? Collections.emptyList() : params.getArgs(),
                params.getKwargs() == null ? Collections.emptyMap() : params.getKwargs(),
                params.isDistinct()));
      } else if (ExpressionUtils.isWildcard(params.getExpression(0))) {
        header.patternIndexOf(params.getExpression(0).getColumnName()).stream()
            .map(header::getField)
            .forEach(fields::add);
      } else {
        addExpressionField(fields, header, params.getExpression(0));
      }
    }
    return new Header(header.getKey(), fields);
  }

  private static void addInferredFields(
      List<Field> fields, Header header, List<FunctionCall> functionCallList) {
    for (FunctionCall functionCall : functionCallList) {
      SetMappingFunction function = (SetMappingFunction) functionCall.getFunction();
      if (function.getFunctionType() == FunctionType.UDF) {
        continue;
      }
      FunctionParams params = functionCall.getParams();
      Header paramHeader = header;
      if (functionCall.isNeedPreRowTransform()) {
        List<Field> paramFields = new ArrayList<>();
        for (Expression expression : params.getExpressions()) {
          addInferredField(paramFields, header, expression);
        }
        paramHeader = new Header(paramFields);
      }
      Table emptyTable = new Table(paramHeader, Collections.emptyList());
      fields.addAll(FunctionUtils.getFieldAndIndices(emptyTable, params, function).k);
    }
  }

  private static void addInferredField(List<Field> fields, Header header, Expression expression) {
    DataType type = ExprUtils.getDataType(header, expression);
    if (type != null) {
      fields.add(new Field(expression.getColumnName(), type));
    }
  }

  /** 推断不出类型的算式按DOUBLE处理，单独的列与Project一致，不存在时不出现在结果中 */
  private static void addExpressionField(List<Field> fields, Header header, Expression expression) {
    DataType type = ExprUtils.getDataType(header, expression);
    if (type == null && expression instanceof FuncExpression) {
      type = ExprUtils.getReturnType((FuncExpression) expression);
    } else if (type == null && !(expression instanceof BaseExpression)) {
      type = DataType.DOUBLE;
    }
    if (type != null) {
      fields.add(new Field(expression.getColumnName(), type));
    }
  }

  private static RowTransform appendArithExpressions(Header header, List<Expression> expressions) {
    List<FunctionCall> functionCallList = new ArrayList<>();
    Function function = ArithmeticExpr.getInstance();
    for (Field field : header.getFields()) {
      functionCallList.add(
          new FunctionCall(function, new FunctionParams(new BaseExpression(field.getName()))));
    }
    for (Expression expr : expressions) {
      functionCallList.add(new FunctionCall(function, new FunctionParams(expr)));
    }
    return new RowTransform(EmptySource.EMPTY_SOURCE, functionCallList);
  }
}
