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
package cn.edu.tsinghua.iginx.sql.key;

import static cn.edu.tsinghua.iginx.sql.key.KeyPlan.error;
import static cn.edu.tsinghua.iginx.utils.DataTypeUtils.isNumber;
import static cn.edu.tsinghua.iginx.utils.DataTypeUtils.isWholeNumber;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.SqlControl;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.exception.UncheckedExecutionException;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.function.Function;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionParams;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionType;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionUtils;
import cn.edu.tsinghua.iginx.engine.shared.function.RowMappingFunction;
import cn.edu.tsinghua.iginx.engine.shared.function.SetMappingFunction;
import cn.edu.tsinghua.iginx.engine.shared.function.manager.FunctionManager;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Avg;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Count;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Extract;
import cn.edu.tsinghua.iginx.engine.shared.function.system.FirstValue;
import cn.edu.tsinghua.iginx.engine.shared.function.system.LastValue;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Max;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Min;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Ratio;
import cn.edu.tsinghua.iginx.engine.shared.function.system.SubString;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Sum;
import cn.edu.tsinghua.iginx.sql.SqlParser.ExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.FunctionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ParamContext;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Binder;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Expr;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Frame;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;

/** Scalar calls and set-to-row reductions over bound slots, including nullable source keys. */
final class KeyFunctions {
  private KeyFunctions() {}

  static boolean isAggregate(String name) {
    String lower = name.toLowerCase(Locale.ROOT);
    return FunctionUtils.isSysFunc(lower)
        ? FunctionUtils.isSetToRowFunction(lower)
        : udf(name) instanceof SetMappingFunction;
  }

  static Expr bind(Binder b, FunctionContext ctx) {
    return bind(b, ctx, arguments(b, ctx));
  }

  static List<Expr> arguments(Binder b, FunctionContext ctx) {
    List<Expr> args = new ArrayList<>();
    for (ExpressionContext argument : ctx.expression()) {
      ExpressionContext inner = argument;
      while (inner.inBracketExpr != null) {
        inner = inner.inBracketExpr;
      }
      if (b instanceof KeyExpressions.PathExpansion
          && inner.path() != null
          && inner.path().nodeName().stream().anyMatch(n -> n.STAR() != null)) {
        args.addAll(((KeyExpressions.PathExpansion) b).expand(inner.path()));
      } else {
        args.add(b.expr(argument));
      }
    }
    return args;
  }

  /** The caller expands wildcard arguments before binding each output expression. */
  static Expr bind(Binder b, FunctionContext ctx, List<Expr> args) {
    String name = ctx.functionName().getText();
    String lower = name.toLowerCase(Locale.ROOT);
    boolean system = FunctionUtils.isSysFunc(lower);
    boolean distinct = ctx.DISTINCT() != null;
    if ((distinct || ctx.ALL() != null) && !FunctionUtils.isCanUseSetQuantifierFunction(lower)) {
      throw error(name + " does not support ALL or DISTINCT");
    }
    if (args.isEmpty()) {
      throw error(name + " requires an input");
    }
    StringJoiner labels = new StringJoiner(", ");
    args.forEach(
        arg -> labels.add(b instanceof KeyScope ? ((KeyScope) b).argumentLabel(arg) : arg.name));
    ctx.param().forEach(param -> labels.add(param.getText()));
    String label = (system ? lower : name) + "(" + (distinct ? "distinct " : "") + labels + ")";
    boolean nested = args.stream().anyMatch(arg -> arg.aggregate);
    boolean usesKey = args.stream().anyMatch(arg -> arg.usesKey);
    if (system && isAggregate(lower)) {
      if (args.size() != 1 || !ctx.param().isEmpty() || nested) {
        throw error(name + " requires a single non-aggregate expression");
      }
      Expr input = args.get(0);
      DataType type = aggregateType(lower, input.type);
      return new Expr(
          label, type, true, usesKey, -1, frame -> reduce(lower, input, distinct, group(frame)));
    }

    Function function = system ? rowFunction(lower) : udf(name);
    boolean aggregate = function instanceof SetMappingFunction;
    if (aggregate && nested) {
      throw error("Nested aggregate in " + label);
    }
    if (!aggregate && !(function instanceof RowMappingFunction)) {
      throw error(name + " cannot be used as a scalar expression");
    }
    Call call = new Call(b, ctx, args, function);
    if (!system && !usesKey && !aggregate && !nested) {
      return new Expr(label, call.type, false, false, -1, call::evaluateOncePerJoinedRow);
    }
    return new Expr(label, call.type, aggregate || nested, usesKey, -1, call::evaluate);
  }

  private static List<Frame> group(Frame frame) {
    if (frame.group == null) {
      throw error("Aggregate outside a group or window.");
    }
    return frame.group;
  }

  private static DataType aggregateType(String name, DataType input) {
    switch (name) {
      case Count.COUNT:
        return DataType.LONG;
      case Sum.SUM:
      case Avg.AVG:
        if (input != null && !isNumber(input)) {
          throw error(name + " requires numeric input");
        }
        return name.equals(Sum.SUM) && isWholeNumber(input) ? DataType.LONG : DataType.DOUBLE;
      default:
        return input;
    }
  }

  // The legacy table reducers match paths and do not deduplicate computed arguments. Instead
  // evaluate each argument on the actual samples, never on the output row (e.g. window start).
  private static Object reduce(String name, Expr input, boolean distinct, List<Frame> samples) {
    Set<Object> seen = distinct ? new HashSet<>() : null;
    long count = 0;
    long integral = 0;
    java.math.BigInteger wide = null;
    double floating = 0;
    Object result = null;
    for (Frame sample : samples) {
      SqlControl.checkCancelled();
      Object value = input.get(sample);
      if (value == null || (seen != null && !seen.add(KeyExpressions.normalize(value)))) {
        continue;
      }
      count++;
      switch (name) {
        case Count.COUNT:
          break;
        case Sum.SUM:
          if (isWholeNumber(input.type)) {
            long term = ((Number) value).longValue();
            if (wide != null) {
              wide = wide.add(java.math.BigInteger.valueOf(term));
            } else {
              try {
                integral = Math.addExact(integral, term);
              } catch (ArithmeticException overflow) {
                wide =
                    java.math.BigInteger.valueOf(integral).add(java.math.BigInteger.valueOf(term));
              }
            }
          } else {
            floating += ((Number) value).doubleValue();
          }
          break;
        case Avg.AVG:
          floating += ((Number) value).doubleValue();
          break;
        case FirstValue.FIRST_VALUE:
          if (count == 1) {
            result = value;
          }
          break;
        case LastValue.LAST_VALUE:
          result = value;
          break;
        case Min.MIN:
          if (result == null || KeyExpressions.compare(value, result) < 0) {
            result = value;
          }
          break;
        case Max.MAX:
          if (result == null || KeyExpressions.compare(value, result) > 0) {
            result = value;
          }
          break;
        default:
          throw error("Unsupported aggregate: " + name);
      }
    }
    if (name.equals(Count.COUNT)) {
      return count;
    }
    if (count == 0) {
      return null;
    }
    if (name.equals(Sum.SUM)) {
      if (isWholeNumber(input.type)) {
        try {
          return wide == null ? integral : wide.longValueExact();
        } catch (ArithmeticException overflow) {
          throw error("SUM exceeds LONG range.");
        }
      }
      return floating;
    }
    return name.equals(Avg.AVG) ? floating / count : result;
  }

  static Function udf(String name) {
    try {
      Function function = FunctionManager.getInstance().getFunction(name);
      if (function.getFunctionType() != FunctionType.UDF) {
        throw error("Not a SQL function: " + name);
      }
      return function;
    } catch (IllegalArgumentException e) {
      throw error(e.getMessage());
    }
  }

  // Built-ins do not need initialization of the Python interpreter or metadata manager.
  private static RowMappingFunction rowFunction(String name) {
    switch (name) {
      case Ratio.RATIO:
        return Ratio.getInstance();
      case Extract.EXTRACT:
        return Extract.getInstance();
      case SubString.SUB_STRING:
        return SubString.getInstance();
      default:
        throw error(name + " cannot be used as a scalar expression");
    }
  }

  private static boolean constant(ExpressionContext ctx) {
    if (ctx.constant() != null) {
      return true;
    }
    if (ctx.function() != null) {
      return ctx.function().expression().stream().allMatch(KeyFunctions::constant);
    }
    if (ctx.inBracketExpr != null) {
      return constant(ctx.inBracketExpr);
    }
    if (ctx.expr != null) {
      return constant(ctx.expr);
    }
    return ctx.leftExpr != null && constant(ctx.leftExpr) && constant(ctx.rightExpr);
  }

  /** Adapt bound values to the existing row/UDF interface without looking up SQL labels again. */
  static final class Call {
    final Function function;
    final DataType type;
    final Expr key;
    final Header header;
    final List<Expr> columns;
    final List<Expression> paths = new ArrayList<>();
    final List<Expr> constants;
    final Map<String, Object> named = new LinkedHashMap<>();
    private final Map<String, String> escaped = new LinkedHashMap<>();

    Call(Binder b, FunctionContext ctx, List<Expr> args, Function function) {
      this.function = function;
      boolean system = function.getFunctionType() == FunctionType.System;
      String name = function.getIdentifier();
      int required = system ? FunctionUtils.getExpectedParamNum(name) : 1;
      // Match IginXSqlVisitor: only trailing constants beyond the required columns become args.
      int width = args.size();
      for (int i = ctx.expression().size() - 1; width > required && i >= 0; i--) {
        if (args.get(width - 1).aggregate || !constant(ctx.expression(i))) {
          break;
        }
        width--;
      }
      columns = new ArrayList<>(args.subList(0, width));
      constants = new ArrayList<>(args.subList(width, args.size()));
      for (ParamContext param : ctx.param()) {
        if (param.key == null) {
          List<Expr> target = columns.size() < required ? columns : constants;
          target.add(KeyExpressions.constant(b, param.value));
        } else {
          named.put(param.key.getText(), b.constant(param.value));
        }
      }
      if (system && (columns.size() != required || !named.isEmpty())) {
        throw error("Invalid arguments for " + name);
      }
      // Python registration carries no result schema. Do not execute a UDF at bind time;
      // require its single result to agree with the inferred type when it runs.
      DataType inferred = DataType.LONG;
      for (Expr column : columns) {
        if (column.type != null) {
          inferred = column.type;
          break;
        }
      }
      type = system ? checkSignature(name) : inferred;
      key = system ? null : optionalKey(b);
      List<Field> fields = new ArrayList<>();
      Set<String> used = new HashSet<>();
      used.add("key"); // DataUtils reserves this exact spelling for its leading metadata column.
      for (int index = 0; index < columns.size(); index++) {
        Expr column = columns.get(index);
        String slot = system ? "arg" + index : column.name;
        if (!system && column.direct >= 0 && column.usesKey) {
          slot = "KEY";
        }
        // DataUtils selects the first match by name and treats '*' as a pattern. Keep safe
        // names intact for UDSFs which derive output labels from their input (e.g. reverse_rows).
        if (slot.contains("*") || !used.add(slot)) {
          String alias = "__iginx_arg_" + index + "__";
          while (!used.add(alias)) {
            alias += "_";
          }
          escaped.put(alias, slot);
          slot = alias;
        }
        DataType input = column.type;
        // Extract accepts INTEGER timestamps but its implementation expects a boxed Long.
        if (name.equals(Extract.EXTRACT)) {
          input = DataType.LONG;
        }
        fields.add(new Field(slot, input == null ? inferred : input));
        paths.add(new BaseExpression(slot));
      }
      header = new Header(key == null ? null : Field.KEY, fields);
    }

    String outputName(String label) {
      if (escaped.containsKey(label)) {
        return escaped.get(label);
      }
      int start = label.indexOf('(');
      if (start >= 0 && label.endsWith(")")) {
        String arg = label.substring(start + 1, label.length() - 1);
        if (escaped.containsKey(arg)) {
          return label.substring(0, start + 1) + escaped.get(arg) + ")";
        }
      }
      return label;
    }

    private static Expr optionalKey(Binder b) {
      try {
        return b instanceof KeyScope ? ((KeyScope) b).currentKey() : b.key();
      } catch (SQLParserException absent) {
        // Keyless sources still have ordinary UDF inputs.
        return null;
      }
    }

    private DataType checkSignature(String name) {
      DataType input = columns.get(0).type;
      int size = constants.size();
      switch (name) {
        case Ratio.RATIO:
          if (size == 0 && columns.stream().allMatch(c -> c.type == null || isNumber(c.type))) {
            return DataType.DOUBLE;
          }
          break;
        case Extract.EXTRACT:
          if (size == 1
              && (input == null || isWholeNumber(input))
              && constants.stream().allMatch(c -> c.type == null || c.type == DataType.BINARY)) {
            return DataType.INTEGER;
          }
          break;
        case SubString.SUB_STRING:
          if (size == 2
              && (input == null || input == DataType.BINARY)
              && constants.stream().allMatch(c -> c.type == null || c.type == DataType.LONG)) {
            return DataType.BINARY;
          }
          break;
        default:
          throw error("Unsupported row function: " + name);
      }
      throw error("Invalid arguments for " + name);
    }

    private static Object argument(Expr expression, Frame frame) {
      Object value = expression.get(frame);
      return value instanceof String ? ((String) value).getBytes(StandardCharsets.UTF_8) : value;
    }

    private Row row(Frame frame) {
      Object[] values = new Object[columns.size()];
      for (int i = 0; i < columns.size(); i++) {
        values[i] = argument(columns.get(i), frame);
        if (function.getFunctionType() == FunctionType.System && values[i] == null) {
          return Row.EMPTY_ROW;
        }
      }
      if (function.getIdentifier().equals(Extract.EXTRACT)) {
        values[0] = ((Number) values[0]).longValue();
      }
      Object rowKey = frame.windowStart;
      if (rowKey == null && key != null && (frame.group == null || !frame.group.isEmpty())) {
        rowKey = key.get(frame);
      }
      return new Row(header, rowKey == null ? Row.NON_EXISTED_KEY : (long) rowKey, values);
    }

    Table table(List<Frame> samples) {
      List<Row> rows = new ArrayList<>(samples.size());
      for (Frame sample : samples) {
        SqlControl.checkCancelled();
        rows.add(row(sample));
      }
      return new Table(header, rows);
    }

    FunctionParams params(Frame frame) {
      List<Object> args = new ArrayList<>();
      for (Expr constant : constants) {
        args.add(argument(constant, frame));
      }
      return new FunctionParams(paths, args, named);
    }

    private Object evaluateOncePerJoinedRow(Frame frame) {
      if (frame.predicateKey < 0) return evaluate(frame);
      if (frame.predicateValues == null) frame.predicateValues = new java.util.IdentityHashMap<>();
      if (!frame.predicateValues.containsKey(this))
        frame.predicateValues.put(this, evaluate(frame));
      return frame.predicateValues.get(this);
    }

    Object evaluate(Frame frame) {
      FunctionParams params = params(frame);
      if (function.getFunctionType() == FunctionType.System && params.getArgs().contains(null)) {
        return null;
      }
      Row result;
      try {
        if (function instanceof SetMappingFunction) {
          result = ((SetMappingFunction) function).transform(table(group(frame)), params);
        } else {
          Row input = row(frame);
          if (input == Row.EMPTY_ROW) {
            return null;
          }
          result = ((RowMappingFunction) function).transform(input, params);
        }
      } catch (SQLParserException | UncheckedExecutionException e) {
        throw e;
      } catch (Exception e) {
        throw new UncheckedExecutionException(
            function.getIdentifier() + " failed: " + e.getMessage(), e);
      }
      if (result == Row.EMPTY_ROW) {
        return null;
      }
      if (result.getValues().length != 1 || result.getType(0) != type) {
        throw error(function.getIdentifier() + " must return a single " + type + " value");
      }
      return result.getValue(0);
    }
  }
}
