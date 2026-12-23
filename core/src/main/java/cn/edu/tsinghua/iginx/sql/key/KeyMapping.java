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
 * You should have received a copy of the GNU Lesser General Public
 * License along with this program; if not, write to the Free Software
 * Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301, USA.
 */
package cn.edu.tsinghua.iginx.sql.key;

import static cn.edu.tsinghua.iginx.sql.key.KeyPlan.checkCancelled;
import static cn.edu.tsinghua.iginx.sql.key.KeyPlan.error;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.ROW_KEY;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.RowUtils;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionParams;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionUtils;
import cn.edu.tsinghua.iginx.engine.shared.function.MappingFunction;
import cn.edu.tsinghua.iginx.engine.shared.function.system.First;
import cn.edu.tsinghua.iginx.engine.shared.function.system.Last;
import cn.edu.tsinghua.iginx.sql.SqlParser.ExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.FunctionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.LimitClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.OrderByClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SelectContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SelectSublistContext;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Binder;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Data;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Expr;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Frame;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Plan;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Slot;
import cn.edu.tsinghua.iginx.thrift.ColumnRole;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Function;

/** Set-to-set functions own their output relation, including its key, order and width. */
final class KeyMapping {
  private static final Header FIRST_LAST =
      new Header(
          Field.KEY,
          Arrays.asList(new Field("path", DataType.BINARY), new Field("value", DataType.BINARY)));

  private KeyMapping() {}

  private interface Operation {
    Table apply(List<Frame> samples, Frame parent) throws Exception;
  }

  static Plan bind(
      Plan input,
      Binder binder,
      SelectContext ctx,
      Expr where,
      OrderByClauseContext order,
      LimitClauseContext limit,
      Function<List<Slot>, Binder> factory) {
    List<Operation> operations = new ArrayList<>();
    boolean firstLast = false;
    boolean dynamic = false;
    for (SelectSublistContext item : ctx.selectClause().selectSublist()) {
      ExpressionContext expression = item.expression();
      while (expression != null && expression.inBracketExpr != null) {
        expression = expression.inBracketExpr;
      }
      if (expression == null || expression.function() == null) {
        continue;
      }
      FunctionContext fn = expression.function();
      String name = fn.functionName().getText();
      String lower = name.toLowerCase(Locale.ROOT);
      boolean builtin = FunctionUtils.isSysFunc(lower);
      MappingFunction function;
      if (builtin) {
        if (!FunctionUtils.isSetToSetFunction(lower)) {
          continue;
        }
        function = lower.equals(First.FIRST) ? First.getInstance() : Last.getInstance();
        firstLast = true;
      } else {
        cn.edu.tsinghua.iginx.engine.shared.function.Function udf = KeyFunctions.udf(name);
        if (!(udf instanceof MappingFunction)) {
          continue;
        }
        function = (MappingFunction) udf;
        dynamic = true;
      }
      if (ctx.specialClause() != null || fn.ALL() != null || fn.DISTINCT() != null) {
        throw error(name + " does not support grouping, windows or set quantifiers");
      }
      if (item.asKeyClause() != null) {
        throw error("Project the mapping result in an outer query before replacing its key.");
      }
      List<Expr> args = KeyFunctions.arguments(binder, fn);
      if (args.stream().anyMatch(arg -> arg.aggregate)) {
        throw error("SetToSet functions can not be nested with SetToSet/SetToRow functions.");
      }
      if (builtin) {
        if (fn.expression().size() != 1 || !fn.param().isEmpty() || item.asClause() != null) {
          throw error(name + " requires one input and returns path and value");
        }
        operations.add(firstLast(input.slots(), binder, args, function));
      } else {
        String alias =
            item.asClause() == null ? null : KeyNames.identifier(item.asClause().identifier());
        KeyFunctions.Call call = new KeyFunctions.Call(binder, fn, args, function);
        operations.add((samples, parent) -> udsf(call, samples, parent, alias));
      }
    }
    if (operations.isEmpty()) {
      return null;
    }
    if (operations.size() != ctx.selectClause().selectSublist().size()) {
      throw error("SetToSet/SetToRow/RowToRow functions can not be mixed in selected expressions.");
    }

    boolean union = firstLast;
    boolean distinct = ctx.selectClause().DISTINCT() != null;
    Header known = dynamic ? null : FIRST_LAST;
    return new Plan() {
      private Header header = known;
      private Data materialized;

      @Override
      public List<Slot> slots() {
        // UDSFs such as transpose determine even the column count from the actual input.
        // A derived table needs that result to bind its parent. Reuse it rather than probing
        // with fictitious rows or executing the same UDSF again for the scan.
        if (header == null) {
          materialized = run(null);
        }
        return layout(header, distinct);
      }

      @Override
      public Data run(Frame parent) {
        checkCancelled();
        if (parent == null && materialized != null) {
          return materialized;
        }
        List<Frame> samples = new ArrayList<>();
        for (Object[] row : input.run(parent).rows) {
          checkCancelled();
          Frame sample = new Frame(row, parent);
          if (where == null || Boolean.TRUE.equals(where.get(sample))) {
            samples.add(sample);
          }
        }
        Table result = apply(operations, union, samples, parent);
        if (header != null && !header.equals(result.getHeader())) {
          throw error("Mapping function changed its output schema.");
        }
        header = result.getHeader();
        Data data = data(result, distinct);
        return KeyProjection.tail(data, factory.apply(data.slots), parent, order, limit);
      }
    };
  }

  private static Operation firstLast(
      List<Slot> slots, Binder binder, List<Expr> args, MappingFunction function) {
    // An ON join has no common key. When the argument is a qualified source key, its own
    // non-null samples still carry the original key; do not select an unrelated join side.
    Expr key =
        slots.stream().noneMatch(Slot::key)
                && args.size() == 1
                && args.get(0).direct >= 0
                && args.get(0).usesKey
            ? args.get(0)
            : binder.key();
    List<Field> fields = new ArrayList<>();
    for (Expr arg : args) {
      if (arg.direct >= 0) {
        fields.add(arg.usesKey ? new Field("KEY", DataType.LONG) : slots.get(arg.direct).field);
      } else {
        fields.add(new Field(arg.name, arg.type == null ? DataType.LONG : arg.type));
      }
    }
    Header header = new Header(Field.KEY, fields);
    // Only the already selected slots enter this table. Matching '*' here cannot rebind a
    // quoted key, swallow an identically named argument or inadvertently select a path prefix.
    FunctionParams params = new FunctionParams(new BaseExpression("*"));
    return (samples, parent) -> {
      List<Row> rows = new ArrayList<>(samples.size());
      for (Frame sample : samples) {
        checkCancelled();
        Object[] values = new Object[args.size()];
        for (int i = 0; i < values.length; i++) {
          values[i] = args.get(i).get(sample);
        }
        Object sampleKey = key.get(sample);
        if (sampleKey != null) {
          rows.add(new Row(header, (long) sampleKey, values));
        }
      }
      return (Table) function.transform(new Table(header, rows), params);
    };
  }

  static Table udsf(KeyFunctions.Call call, List<Frame> samples, Frame parent, String alias)
      throws Exception {
    MappingFunction function = (MappingFunction) call.function;
    FunctionParams params = call.params(new Frame(new Object[0], parent));
    try (RowStream output = function.transform(call.table(samples), params)) {
      Header original = output.getHeader();
      if (alias != null && original.getFieldSize() != 1) {
        throw error("A mapping alias requires exactly one output value.");
      }
      List<Field> fields = new ArrayList<>();
      for (Field field : original.getFields()) {
        String name = alias == null ? call.outputName(field.getName()) : alias;
        fields.add(name.equals(field.getName()) ? field : field.renamed(name));
      }
      Header header = new Header(original.getKey(), fields, original.getColumnRoles(), true);
      List<Row> rows = new ArrayList<>();
      while (output.hasNext()) {
        checkCancelled();
        Row row = output.next();
        if (header.hasKey() && row.getKey() == Row.NON_EXISTED_KEY) {
          throw error("The mapping function returned a row without a key.");
        }
        rows.add(new Row(header, row.getKey(), row.getValues()));
      }
      return new Table(header, rows);
    }
  }

  private static Table apply(
      List<Operation> operations, boolean union, List<Frame> samples, Frame parent) {
    try {
      List<Table> results = new ArrayList<>();
      for (Operation operation : operations) {
        checkCancelled();
        results.add(operation.apply(samples, parent));
      }
      if (results.size() == 1) {
        return results.get(0);
      }
      return union
          ? RowUtils.pathUnionMultipleTables(results)
          : RowUtils.joinMultipleTablesByOrdinal(results);
    } catch (SQLParserException e) {
      throw e;
    } catch (Exception e) {
      throw error("Mapping function failed: " + e.getMessage());
    }
  }

  private static List<Slot> layout(Header header, boolean distinct) {
    List<Slot> slots = new ArrayList<>();
    int index = 0;
    for (ColumnRole role : header.getColumnRoles()) {
      if (role == ROW_KEY && distinct) {
        continue;
      }
      Field field = role == ROW_KEY ? Field.KEY : header.getField(index++);
      slots.add(new Slot(null, field.getName(), field, role, false, role != ROW_KEY));
    }
    return slots;
  }

  private static Data data(Table result, boolean distinct) {
    List<Slot> slots = layout(result.getHeader(), distinct);
    List<Object[]> rows = new ArrayList<>();
    Set<List<Object>> seen = distinct ? new HashSet<>() : null;
    for (Row row : result.getRows()) {
      checkCancelled();
      Object[] values = new Object[slots.size()];
      int index = 0;
      for (int i = 0; i < values.length; i++) {
        values[i] = slots.get(i).key() ? row.getKey() : row.getValue(index++);
      }
      if (distinct) {
        List<Object> tuple = new ArrayList<>(values.length);
        for (Object value : values) {
          tuple.add(KeyExpressions.normalize(value));
        }
        if (!seen.add(tuple)) {
          continue;
        }
      }
      rows.add(values);
    }
    return new Data(slots, rows);
  }
}
