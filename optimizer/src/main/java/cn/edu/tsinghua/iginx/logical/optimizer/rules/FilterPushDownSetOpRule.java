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

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.ExprUtils;
import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.expr.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.engine.shared.source.OperatorSource;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import cn.edu.tsinghua.iginx.logical.optimizer.core.RuleCall;
import cn.edu.tsinghua.iginx.utils.Pair;
import com.google.auto.service.AutoService;
import java.util.*;

@AutoService(Rule.class)
public class FilterPushDownSetOpRule extends Rule {

  static final Set<Class> validSetOps =
      new HashSet<>(Arrays.asList(Union.class, Intersect.class, Except.class));

  // 部分情况下Select只能下推到左侧，原位置的Select要保留，这时需要记录该Select，避免重复下推。使用弱引用，查询结束后可以被回收
  private static final Set<Select> remainedSelects =
      Collections.newSetFromMap(Collections.synchronizedMap(new WeakHashMap<>()));

  public FilterPushDownSetOpRule() {
    /*
     * we want to match the topology like:
     *         Select
     *           |
     *    Union/Intersect/Except
     */
    super(
        "FilterPushDownSetOpRule",
        "FilterPushDownRule",
        operand(Select.class, operand(AbstractBinaryOperator.class, any(), any())));
  }

  @Override
  public boolean matches(RuleCall call) {
    // 如果节点是SetOp, 且该Select没有被下推过（即不在remainedSelects中），那么可以进行下推
    Select select = (Select) call.getMatchedRoot();
    AbstractBinaryOperator operator =
        (AbstractBinaryOperator) ((OperatorSource) select.getSource()).getOperator();
    return validSetOps.contains(operator.getClass()) && !remainedSelects.contains(select);
  }

  @Override
  public void onMatch(RuleCall call) {
    Select select = (Select) call.getMatchedRoot();
    AbstractBinaryOperator setOp =
        (AbstractBinaryOperator) ((OperatorSource) select.getSource()).getOperator();
    Pair<List<String>, List<String>> order = getSetOpOrder(setOp);

    // SetOp的结果使用左侧的列名，所以Filter总是可以原样下推到左侧
    Filter rightFilter = getRightFilter(select.getFilter(), order.k, order.v);
    setOp.setSourceA(
        new OperatorSource(createSelect(setOp.getSourceA(), select.getFilter().copy(), select)));

    if (rightFilter != null) {
      setOp.setSourceB(new OperatorSource(createSelect(setOp.getSourceB(), rightFilter, select)));
      call.transformTo(setOp);
    } else {
      // 无法得到右侧对应的Filter，右侧的行还没有过滤，因此原位置的Select必须保留
      remainedSelects.add(select);
      call.transformTo(select);
    }
  }

  private static Select createSelect(Source source, Filter filter, Select origin) {
    // 没有指定tag条件时，tagFilter为null
    TagFilter tagFilter = origin.getTagFilter();
    return new Select(source, filter, tagFilter == null ? null : tagFilter.copy());
  }

  /**
   * 获取SetOp的左右输入的Order
   *
   * @param operator SetOp
   * @return Pair<左输入的Order, 右输入的Order>
   */
  private Pair<List<String>, List<String>> getSetOpOrder(AbstractBinaryOperator operator) {
    if (operator instanceof Union) {
      return new Pair<>(((Union) operator).getLeftOrder(), ((Union) operator).getRightOrder());
    } else if (operator instanceof Intersect) {
      return new Pair<>(
          ((Intersect) operator).getLeftOrder(), ((Intersect) operator).getRightOrder());
    } else if (operator instanceof Except) {
      return new Pair<>(((Except) operator).getLeftOrder(), ((Except) operator).getRightOrder());
    } else {
      return null;
    }
  }

  /**
   * SetOp的左右两侧按位置对应，将使用左侧列名的Filter转换为使用右侧列名的Filter
   *
   * @return 转换后的Filter，如果无法确定Filter中的列对应右侧的哪一列，返回null
   */
  private static Filter getRightFilter(
      Filter filter, List<String> leftOrder, List<String> rightOrder) {
    // 含有通配符时，即使左右两侧的Order相同，实际的列名也可能不同，例如select * from a union select * from b
    if (leftOrder.size() != rightOrder.size()
        || leftOrder.stream().anyMatch(path -> path.contains(Constants.ALL_PATH))
        || rightOrder.stream().anyMatch(path -> path.contains(Constants.ALL_PATH))) {
      return null;
    }

    Map<String, String> pathMap = new HashMap<>();
    Set<String> ambiguousPaths = new HashSet<>();
    for (int i = 0; i < leftOrder.size(); i++) {
      String previous = pathMap.put(leftOrder.get(i), rightOrder.get(i));
      if (previous != null && !previous.equals(rightOrder.get(i))) {
        ambiguousPaths.add(leftOrder.get(i));
      }
    }
    pathMap.keySet().removeAll(ambiguousPaths);

    Filter rightFilter = filter.copy();
    return replaceFilterPath(rightFilter, pathMap) ? rightFilter : null;
  }

  /**
   * 按照pathMap替换Filter中的路径
   *
   * @return 是否所有的路径都替换成功
   */
  private static boolean replaceFilterPath(Filter filter, Map<String, String> pathMap) {
    boolean[] replaced = {true};
    filter.accept(
        new FilterVisitor() {
          @Override
          public void visit(AndFilter filter) {}

          @Override
          public void visit(OrFilter filter) {}

          @Override
          public void visit(NotFilter filter) {}

          @Override
          public void visit(KeyFilter filter) {}

          @Override
          public void visit(ValueFilter filter) {
            filter.setPath(replacePath(filter.getPath()));
          }

          @Override
          public void visit(PathFilter filter) {
            filter.setPathA(replacePath(filter.getPathA()));
            filter.setPathB(replacePath(filter.getPathB()));
          }

          @Override
          public void visit(BoolFilter filter) {}

          @Override
          public void visit(ExprFilter filter) {
            filter.setExpressionA(replaceExpression(filter.getExpressionA()));
            filter.setExpressionB(replaceExpression(filter.getExpressionB()));
          }

          @Override
          public void visit(InFilter filter) {
            filter.setPath(replacePath(filter.getPath()));
          }

          private String replacePath(String path) {
            replaced[0] &= pathMap.containsKey(path);
            return pathMap.getOrDefault(path, path);
          }

          private Expression replaceExpression(Expression expression) {
            if (!isReplaceable(expression)
                || !pathMap.keySet().containsAll(ExprUtils.getPathFromExpr(expression))) {
              replaced[0] = false;
              return expression;
            }
            return ExprUtils.replacePaths(expression, pathMap);
          }
        });
    return replaced[0];
  }

  /** 只有算术表达式中的路径能够全部被替换，函数和CASE WHEN等表达式不能保证 */
  private static boolean isReplaceable(Expression expression) {
    switch (expression.getType()) {
      case Base:
      case Constant:
      case Key:
        return true;
      case Bracket:
        return isReplaceable(((BracketExpression) expression).getExpression());
      case Unary:
        return isReplaceable(((UnaryExpression) expression).getExpression());
      case Binary:
        BinaryExpression binary = (BinaryExpression) expression;
        return isReplaceable(binary.getLeftExpression())
            && isReplaceable(binary.getRightExpression());
      case Multiple:
        return ((MultipleExpression) expression)
            .getChildren().stream().allMatch(FilterPushDownSetOpRule::isReplaceable);
      default:
        return false;
    }
  }
}
