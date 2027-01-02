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
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.ExprUtils;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.expr.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.Select;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.logical.optimizer.core.RuleCall;
import cn.edu.tsinghua.iginx.utils.Pair;
import com.google.auto.service.AutoService;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Logger;

@AutoService(Rule.class)
public class ConstantPropagationRule extends Rule {

  private static final Logger LOGGER = Logger.getLogger(ConstantPropagationRule.class.getName());

  public ConstantPropagationRule() {
    /*
     * we want to match the topology like:
     *         SELECT
     *           |
     *          Any
     */
    super("ConstantPropagationRule", operand(Select.class, any()));
  }

  @Override
  public boolean matches(RuleCall call) {
    // 检测是否有可传播的常量，即存在=条件，且同AND级别中存在可替换的变量
    Select select = (Select) call.getMatchedRoot();
    Filter filter = select.getFilter();
    List<Pair<Filter, AndFilter>> constants = getEqualValueFilter(filter);
    if (constants.isEmpty()) {
      return false;
    }

    // 接下来检测每个常量是否有可以传播的机会
    if (constants.stream().noneMatch(pair -> hasPathInAndFilter(pair.getK(), pair.getV()))) {
      return false;
    }

    // 在副本上传播，只有Filter真的改变了才算匹配。有的表达式里的Path无法替换，如果仍然算匹配，优化器会一直重复匹配该规则
    Filter newFilter = propagateConstants(filter.copy());
    if (newFilter.toString().equals(filter.toString())) {
      return false;
    }
    call.setContext(newFilter);
    return true;
  }

  @Override
  public void onMatch(RuleCall call) {
    Select select = (Select) call.getMatchedRoot();
    select.setFilter((Filter) call.getContext());
  }

  /** 传播Filter中的所有常量，会修改传入的Filter */
  private Filter propagateConstants(Filter filter) {
    for (Pair<Filter, AndFilter> pair : getEqualValueFilter(filter)) {
      Filter constant = pair.getK();
      AndFilter parent = pair.getV();
      if (parent.getChildren().stream().noneMatch(child -> child == constant)) {
        // 该常量已经被前面的常量替换掉，不能再用它替换前面的常量，否则v = 6 and v = 6.0会变成恒真
        continue;
      }
      try {
        propagateConstant(constant, parent);
      } catch (PhysicalException e) {
        throw new RuntimeException(e);
      }
    }
    return LogicalFilterUtils.mergeTrue(mergeBoolInNot(filter));
  }

  /**
   * 检测给定的AND Filter是否包含指定的filter中的Path
   *
   * @param targetFilter Path对应的Filter，该Filter内的Path不算，要排除
   * @param parentAndFilter AND Filter，是指定Filter的父Filter
   * @return 是否包含指定的Path
   */
  private boolean hasPathInAndFilter(Filter targetFilter, AndFilter parentAndFilter) {
    String targetPath = getConstantPathFromFilter(targetFilter).getK();

    boolean[] hasPath = {false};
    parentAndFilter.accept(
        new FilterVisitor() {
          @Override
          public void visit(AndFilter filter) {}

          @Override
          public void visit(OrFilter filter) {}

          @Override
          public void visit(NotFilter filter) {}

          @Override
          public void visit(KeyFilter filter) {
            if (filter == targetFilter || !targetPath.equals(Constants.KEY)) {
              return;
            }
            hasPath[0] = true;
          }

          @Override
          public void visit(ValueFilter filter) {
            if (filter == targetFilter || filter.toString().equals(targetFilter.toString())) {
              return;
            }

            if (filter.getPath().equals(targetPath)) {
              hasPath[0] = true;
            }
          }

          @Override
          public void visit(PathFilter filter) {
            if (filter.getPathA().equals(targetPath) || filter.getPathB().equals(targetPath)) {
              hasPath[0] = true;
            }
          }

          @Override
          public void visit(BoolFilter filter) {}

          @Override
          public void visit(ExprFilter filter) {
            Expression exprA = filter.getExpressionA();
            Expression exprB = filter.getExpressionB();

            if (ExprUtils.getPathFromExpr(exprA).contains(targetPath)
                || ExprUtils.getPathFromExpr(exprB).contains(targetPath)) {
              hasPath[0] = true;
            }
          }

          @Override
          public void visit(InFilter inFilter) {
            if (inFilter.getPath().equals(targetPath)) {
              hasPath[0] = true;
            }
          }
        });
    return hasPath[0];
  }

  private Pair<String, Value> getConstantPathFromFilter(Filter filter) {
    if (filter instanceof KeyFilter) {
      return new Pair<>(Constants.KEY, new Value(((KeyFilter) filter).getValue()));
    } else if (filter instanceof ValueFilter) {
      return new Pair<>(((ValueFilter) filter).getPath(), ((ValueFilter) filter).getValue());
    }
    throw new IllegalArgumentException("Filter is not KeyFilter or ValueFilter.");
  }

  /**
   * 化简NOT中的布尔常量。mergeTrue不处理NOT，因为数据源会用True代替NOT中不支持的条件，不能对其取反；这里的布尔常量都是真实结果，可以取反。
   *
   * @param filter 常量传播后的filter
   * @return 化简后的filter，其中的NOT不再包含布尔常量
   */
  private Filter mergeBoolInNot(Filter filter) {
    switch (filter.getType()) {
      case And:
        ((AndFilter) filter).getChildren().replaceAll(this::mergeBoolInNot);
        return filter;
      case Or:
        ((OrFilter) filter).getChildren().replaceAll(this::mergeBoolInNot);
        return filter;
      case Not:
        Filter child =
            LogicalFilterUtils.mergeTrue(mergeBoolInNot(((NotFilter) filter).getChild()));
        return child instanceof BoolFilter
            ? new BoolFilter(!((BoolFilter) child).isTrue())
            : new NotFilter(child);
      default:
        return filter;
    }
  }

  /**
   * 获取Filter中的可传播的常量，以及如果他的父filter是AND的话，获取父filter
   *
   * @param filter 根filter
   * @return 可传播Filter及其AND父Filter的列表，没有AND父Filter的不包含在内
   */
  private List<Pair<Filter, AndFilter>> getEqualValueFilter(Filter filter) {
    List<Pair<Filter, AndFilter>> constants = new ArrayList<>();
    filter.accept(
        new FilterVisitor() {
          @Override
          public void visit(AndFilter filter) {
            for (Filter child : filter.getChildren()) {
              if (child instanceof ValueFilter && Op.isEqualOp(((ValueFilter) child).getOp())) {
                constants.add(new Pair<>(child, filter));
              } else if (child instanceof KeyFilter && Op.isEqualOp(((KeyFilter) child).getOp())) {
                constants.add(new Pair<>(child, filter));
              }
            }
          }

          @Override
          public void visit(OrFilter filter) {}

          @Override
          public void visit(NotFilter filter) {}

          @Override
          public void visit(KeyFilter filter) {}

          @Override
          public void visit(ValueFilter filter) {}

          @Override
          public void visit(PathFilter filter) {}

          @Override
          public void visit(BoolFilter filter) {}

          @Override
          public void visit(ExprFilter filter) {}

          @Override
          public void visit(InFilter inFilter) {}
        });

    return constants;
  }

  /**
   * 传播常量，给定一个Filter（对应了一个Path和对应的常量），将这个常量传播到replaceFilter中
   *
   * @param constantFilter 常量Filter
   * @param replaceFilter 需要传播的Filter，根调用时是常量Filter的父AndFilter，之后递归调用
   * @return 传播后的Filter
   */
  private Filter propagateConstant(Filter constantFilter, Filter replaceFilter)
      throws PhysicalException {
    if (replaceFilter == constantFilter) {
      return replaceFilter;
    }
    Pair<String, Value> constant = getConstantPathFromFilter(constantFilter);
    String constantPath = constant.getK();
    Value constantValue = constant.getV();

    switch (replaceFilter.getType()) {
      case And:
        AndFilter andFilter = (AndFilter) replaceFilter;
        List<Filter> andNewChildren = new ArrayList<>();
        for (Filter child : andFilter.getChildren()) {
          andNewChildren.add(propagateConstant(constantFilter, child));
        }
        andFilter.setChildren(andNewChildren);
        return andFilter;
      case Or:
        OrFilter orFilter = (OrFilter) replaceFilter;
        List<Filter> orNewChildren = new ArrayList<>();
        for (Filter child : orFilter.getChildren()) {
          orNewChildren.add(propagateConstant(constantFilter, child));
        }
        orFilter.setChildren(orNewChildren);
        return orFilter;
      case Not:
        // 先去掉Not再替换，否则与常量无法比较的条件（结果为False）会被Not变成True。
        // 去掉Not时会修改Filter，其中可能有其他待传播的常量，因此需要复制
        return propagateConstant(
            constantFilter, LogicalFilterUtils.removeNot(replaceFilter.copy()));
      case Path:
        PathFilter pathFilter = (PathFilter) replaceFilter;
        String pathA = pathFilter.getPathA();
        String pathB = pathFilter.getPathB();
        Op pathOp = pathFilter.getOp();
        if (pathA.equals(constantPath) && pathB.equals(constantPath)) {
          // 如果Path的两边都可以替换，那么根据Op直接返回true或false
          return new BoolFilter(
              FilterUtils.validateValueCompare(pathOp, constantValue, constantValue));
        } else if (pathA.equals(constantPath)) {
          // 如果其中一边可以替换，构造一个新的ValueFilter
          return new ValueFilter(pathB, Op.getDirectionOpposite(pathOp), constantValue);
        } else if (pathB.equals(constantPath)) {
          return new ValueFilter(pathA, pathOp, constantValue);
        }
        return pathFilter;
      case Expr:
        ExprFilter exprFilter = (ExprFilter) replaceFilter;
        Expression exprA = exprFilter.getExpressionA();
        Expression exprB = exprFilter.getExpressionB();
        return new ExprFilter(
            replacePathInExpr(exprA, constantPath, constantValue),
            exprFilter.getOp(),
            replacePathInExpr(exprB, constantPath, constantValue));
      case Value:
        ValueFilter valueFilter = (ValueFilter) replaceFilter;
        Op valueOp = valueFilter.getOp();
        Value valueValue = valueFilter.getValue();
        if (valueFilter.getPath().equals(constantPath)
            && !valueFilter.toString().equals(constantFilter.toString())) {
          return new BoolFilter(
              FilterUtils.validateValueCompare(valueOp, constantValue, valueValue));
        }
        return valueFilter;
      case Key:
        KeyFilter keyFilter = (KeyFilter) replaceFilter;
        Op keyOp = keyFilter.getOp();
        Value keyValue = new Value(keyFilter.getValue());
        if (constantPath.equals(Constants.KEY)) {
          return new BoolFilter(FilterUtils.validateValueCompare(keyOp, constantValue, keyValue));
        }
        return keyFilter;
      case In:
        InFilter inFilter = (InFilter) replaceFilter;
        if (constantPath.equals(inFilter.getPath())) {
          return new BoolFilter(inFilter.validate(constantValue));
        }
        return inFilter;
      default:
        return replaceFilter;
    }
  }

  /**
   * 在表达式Expression中将指定的Path替换为Value
   *
   * @param expr 表达式
   * @param path 要替换的Path
   * @param value 替换的Value
   * @return 替换后的表达式
   */
  private Expression replacePathInExpr(Expression expr, String path, Value value) {
    switch (expr.getType()) {
      case Base:
        BaseExpression baseExpr = (BaseExpression) expr;
        if (baseExpr.getPathName().equals(path)) {
          return new ConstantExpression(value.getValue());
        }
        return baseExpr;
      case Binary:
        BinaryExpression binaryExpr = (BinaryExpression) expr;
        Expression exprA = binaryExpr.getLeftExpression();
        Expression exprB = binaryExpr.getRightExpression();
        BinaryExpression newBinary =
            new BinaryExpression(
                replacePathInExpr(exprA, path, value),
                replacePathInExpr(exprB, path, value),
                binaryExpr.getOp());
        newBinary.setExact(binaryExpr.isExact());
        return newBinary;
      case Unary:
        UnaryExpression unaryExpr = (UnaryExpression) expr;
        UnaryExpression newUnary =
            new UnaryExpression(
                unaryExpr.getOperator(), replacePathInExpr(unaryExpr.getExpression(), path, value));
        newUnary.setExact(unaryExpr.isExact());
        return newUnary;
      case Bracket:
        BracketExpression bracketExpr = (BracketExpression) expr;
        return new BracketExpression(replacePathInExpr(bracketExpr.getExpression(), path, value));
      case Multiple:
        MultipleExpression multipleExpr = (MultipleExpression) expr;
        List<Expression> children = new ArrayList<>();
        for (Expression child : multipleExpr.getChildren()) {
          children.add(replacePathInExpr(child, path, value));
        }
        return new MultipleExpression(children, new ArrayList<>(multipleExpr.getOps()));
      default:
        return expr;
    }
  }
}
