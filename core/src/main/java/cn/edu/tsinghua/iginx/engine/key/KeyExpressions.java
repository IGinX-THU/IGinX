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
package cn.edu.tsinghua.iginx.engine.key;

import static cn.edu.tsinghua.iginx.engine.key.KeyPlan.error;
import static cn.edu.tsinghua.iginx.utils.DataTypeUtils.isNumber;
import static cn.edu.tsinghua.iginx.utils.DataTypeUtils.isWholeNumber;

import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Binder;
import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Expr;
import cn.edu.tsinghua.iginx.engine.key.KeyPlan.Frame;
import cn.edu.tsinghua.iginx.engine.shared.expr.ConstantExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Operator;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.SqlParser.*;
import cn.edu.tsinghua.iginx.sql.key.KeyNames;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.BinaryValueUtils;
import cn.edu.tsinghua.iginx.utils.DataTypeUtils;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.IntConsumer;
import java.util.function.IntPredicate;
import java.util.function.Predicate;
import org.antlr.v4.runtime.tree.TerminalNode;

/** Bound scalar values. Names are for display only; only parentheses preserve a direct slot. */
final class KeyExpressions {
  private KeyExpressions() {}

  /** Optional wildcard binding; only the source binder knows the visible ordinary slots. */
  interface PathExpansion extends Binder {
    List<Expr> expand(PathContext path);
  }

  static Expr bind(Binder b, ExpressionContext ctx) {
    if (ctx.inBracketExpr != null) return b.expr(ctx.inBracketExpr);
    if (ctx.constant() != null) return constant(b, ctx.constant());
    if (ctx.path() != null) return b.path(ctx.path());
    if (ctx.function() != null) return bindFunction(b, ctx.function());
    if (ctx.subquery() != null) return KeyPredicates.scalar(b, ctx.subquery());
    if (ctx.caseSpecification() != null) return bindCase(b, ctx.caseSpecification());

    Dependencies deps = new Dependencies();
    if (ctx.expr != null) {
      Expr arg = deps.add(b.expr(ctx.expr));
      requireNumber(arg.type);
      boolean minus = ctx.MINUS() != null;
      String name = Operator.operatorToString(minus ? Operator.MINUS : Operator.PLUS);
      return deps.expr(name + " " + label(ctx.expr, arg), arg.type, f -> unary(arg.get(f), minus));
    }
    Expr left = deps.add(b.expr(ctx.leftExpr));
    Expr right = deps.add(b.expr(ctx.rightExpr));
    requireNumber(left.type);
    requireNumber(right.type);
    int op = ((TerminalNode) ctx.getChild(1)).getSymbol().getType();
    DataType type = arithmeticType(left.type, right.type, op);
    String name = label(ctx.leftExpr, left) + " " + symbol(op) + " " + label(ctx.rightExpr, right);
    return deps.expr(name, type, f -> binary(left.get(f), right.get(f), type, op));
  }

  /** The bound column names within the brackets as written, like a BracketExpression. */
  static String label(ExpressionContext ctx, Expr bound) {
    return ctx == null || ctx.inBracketExpr == null
        ? bound.name
        : "(" + label(ctx.inBracketExpr, bound) + ")";
  }

  private static String symbol(int op) {
    switch (op) {
      case SqlParser.PLUS:
        return Operator.operatorToString(Operator.PLUS);
      case SqlParser.MINUS:
        return Operator.operatorToString(Operator.MINUS);
      case SqlParser.STAR:
        return Operator.operatorToString(Operator.STAR);
      case SqlParser.DIV:
        return Operator.operatorToString(Operator.DIV);
      default:
        return Operator.operatorToString(Operator.MOD);
    }
  }

  private static Expr bindFunction(Binder binder, FunctionContext fn) {
    if (!(binder instanceof KeyScope) || !KeyFunctions.isAggregate(fn.functionName().getText())) {
      return KeyFunctions.bind(binder, fn);
    }
    // SUM((SELECT x.KEY)) runs the inner query once per sample of x. Only the scope owning
    // this aggregate is in the sample stage; ancestors keep their own grouping restrictions.
    KeyScope scope = (KeyScope) binder;
    IntConsumer grouped = scope.validateCapture;
    scope.validateCapture = index -> {};
    try {
      return KeyFunctions.bind(scope, fn);
    } finally {
      scope.validateCapture = grouped;
    }
  }

  static Expr condition(Binder b, OrExpressionContext ctx) {
    return KeyPredicates.bind(b, ctx);
  }

  /** NULL has no intrinsic type. A surrounding operation supplies the common type. */
  static Expr constant(Binder b, ConstantContext ctx) {
    Object value = b.constant(ctx);
    DataType type = DataTypeUtils.getDataTypeFromObject(value);
    String name = value == null ? "NULL" : new ConstantExpression(value).getColumnName();
    return new Expr(name, type, false, false, -1, f -> value);
  }

  /** Collect dependencies even for operands which may never be evaluated. */
  static final class Dependencies {
    boolean aggregate;
    boolean usesKey;

    Expr add(Expr expr) {
      aggregate |= expr.aggregate;
      usesKey |= expr.usesKey;
      return expr;
    }

    Expr expr(String name, DataType type, Function<Frame, Object> eval) {
      return new Expr(name, type, aggregate, usesKey, -1, eval);
    }
  }

  static DataType commonType(DataType a, DataType b) {
    if (a == null || a == b) return b;
    if (b == null) return a;
    if (isNumber(a) && isNumber(b)) {
      return isWholeNumber(a) && isWholeNumber(b) ? DataType.LONG : DataType.DOUBLE;
    }
    throw error("Incompatible types: " + a + " and " + b);
  }

  private static Expr bindCase(Binder b, CaseSpecificationContext ctx) {
    Dependencies deps = new Dependencies();
    List<BiPredicate<Frame, Object>> tests = new ArrayList<>();
    List<Expr> results = new ArrayList<>();
    SimpleCaseContext simple = ctx.simpleCase();
    Expr input = simple == null ? null : deps.add(b.expr(simple.expression()));
    ElseClauseContext otherwise;
    if (simple != null) {
      for (SimpleWhenClauseContext when : simple.simpleWhenClause()) {
        if (when.regex != null) {
          boolean negated = when.NOT() != null || when.EXCLAMATION() != null;
          Predicate<Object> like = KeyPredicates.like(input.type, when.regex, negated);
          tests.add((f, x) -> x != null && like.test(x));
        } else {
          Expr value = deps.add(b.expr(when.value));
          commonType(input.type, value.type);
          IntPredicate op = KeyPredicates.comparison(when.comparisonOperator());
          tests.add(
              (f, x) -> {
                Object y = value.get(f);
                return x != null && y != null && op.test(compare(x, y));
              });
        }
        results.add(deps.add(b.expr(when.result)));
      }
      otherwise = simple.elseClause();
    } else {
      for (SearchedWhenClauseContext when : ctx.searchedCase().searchedWhenClause()) {
        Expr condition = deps.add(b.condition(when.condition));
        tests.add((f, x) -> Boolean.TRUE.equals(condition.get(f)));
        results.add(deps.add(b.expr(when.result)));
      }
      otherwise = ctx.searchedCase().elseClause();
    }
    Expr fallback = otherwise == null ? null : deps.add(b.expr(otherwise.expression()));
    DataType common = fallback == null ? null : fallback.type;
    for (Expr result : results) common = commonType(common, result.type);
    DataType type = common;
    return deps.expr(
        KeyNames.expression(ctx),
        type,
        f -> {
          Object x = input == null ? null : input.get(f);
          for (int i = 0; i < tests.size(); i++) {
            if (tests.get(i).test(f, x)) return convert(results.get(i).get(f), type);
          }
          return fallback == null ? null : convert(fallback.get(f), type);
        });
  }

  private static Object convert(Object value, DataType type) {
    if (value == null) return null;
    if (type == DataType.DOUBLE) return ((Number) value).doubleValue();
    if (type == DataType.LONG) return ((Number) value).longValue();
    return value;
  }

  private static void requireNumber(DataType type) {
    if (type != null && !isNumber(type)) throw error("Expected numeric operand, got " + type);
  }

  // Match ExprUtils: mixed numeric arithmetic and integer division produce DOUBLE.
  private static DataType arithmeticType(DataType left, DataType right, int op) {
    if (left != null && right != null && left != right) return DataType.DOUBLE;
    DataType type = left == null ? right : left;
    return op == SqlParser.DIV && isWholeNumber(type) ? DataType.DOUBLE : type;
  }

  private static Object unary(Object value, boolean minus) {
    if (value == null || !minus) return value;
    if (value instanceof Long) return Math.negateExact((Long) value);
    if (value instanceof Integer) return Math.negateExact((Integer) value);
    if (value instanceof Float) return -(Float) value;
    return -(Double) value;
  }

  private static Object binary(Object a, Object b, DataType type, int op) {
    if (a == null || b == null) return null;
    Number x = (Number) a;
    Number y = (Number) b;
    if (isWholeNumber(type)) {
      long value = integerOp(x.longValue(), y.longValue(), op);
      if (type == DataType.INTEGER) return Math.toIntExact(value);
      return value;
    }
    if (type == DataType.FLOAT) {
      float l = x.floatValue();
      float r = y.floatValue();
      switch (op) {
        case SqlParser.PLUS:
          return l + r;
        case SqlParser.MINUS:
          return l - r;
        case SqlParser.STAR:
          return l * r;
        case SqlParser.DIV:
          return l / r;
        case SqlParser.MOD:
          return l % r;
        default:
          throw error("Invalid arithmetic operator.");
      }
    }
    double l = x.doubleValue();
    double r = y.doubleValue();
    switch (op) {
      case SqlParser.PLUS:
        return l + r;
      case SqlParser.MINUS:
        return l - r;
      case SqlParser.STAR:
        return l * r;
      case SqlParser.DIV:
        return l / r;
      case SqlParser.MOD:
        return l % r;
      default:
        throw error("Invalid arithmetic operator.");
    }
  }

  private static long integerOp(long x, long y, int op) {
    switch (op) {
      case SqlParser.PLUS:
        return Math.addExact(x, y);
      case SqlParser.MINUS:
        return Math.subtractExact(x, y);
      case SqlParser.STAR:
        return Math.multiplyExact(x, y);
      case SqlParser.MOD:
        return x % y;
      default:
        throw error("Invalid integer operator.");
    }
  }

  /** Non-null order. Never widen a LONG to double to compare it to a floating-point value. */
  static int compare(Object a, Object b) {
    if (a instanceof Number && b instanceof Number) {
      Number x = (Number) a;
      Number y = (Number) b;
      if (integral(x) && integral(y)) return Long.compare(x.longValue(), y.longValue());
      if (integral(x)) return compareMixed(x.longValue(), y.doubleValue());
      if (integral(y)) return -compareMixed(y.longValue(), x.doubleValue());
      double l = x.doubleValue();
      double r = y.doubleValue();
      return l == r ? 0 : Double.compare(l, r);
    }
    if (a instanceof Boolean && b instanceof Boolean) {
      return Boolean.compare((Boolean) a, (Boolean) b);
    }
    return BinaryValueUtils.compare(bytes(a), bytes(b));
  }

  /** Hash equality agrees with compare, including integral floats, signed zero and binary data. */
  static Object normalize(Object value) {
    if (value instanceof Number) {
      Number number = (Number) value;
      if (integral(number)) return number.longValue();
      double d = number.doubleValue();
      // Long.MAX_VALUE rounds to 2^63 as a double. Use a strict upper bound.
      if (d >= -0x1p63 && d < 0x1p63 && d == Math.rint(d)) return (long) d;
      return d;
    }
    if (value instanceof byte[] || value instanceof String) {
      return ByteBuffer.wrap(bytes(value).clone()).asReadOnlyBuffer();
    }
    return value;
  }

  private static boolean integral(Number n) {
    return n instanceof Long || n instanceof Integer;
  }

  private static int compareMixed(long integer, double floating) {
    if (!Double.isFinite(floating)) return Double.compare(0, floating);
    // The exact binary value, not its shortest rounded decimal spelling near 2^63.
    return BigDecimal.valueOf(integer).compareTo(new BigDecimal(floating));
  }

  static byte[] bytes(Object value) {
    if (value instanceof byte[]) return (byte[]) value;
    if (value instanceof String) return ((String) value).getBytes(StandardCharsets.UTF_8);
    throw error("Expected BINARY value.");
  }
}
