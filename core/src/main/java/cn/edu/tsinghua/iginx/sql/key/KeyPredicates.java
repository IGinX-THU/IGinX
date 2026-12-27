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

import static cn.edu.tsinghua.iginx.engine.shared.SqlControl.checkCancelled;
import static cn.edu.tsinghua.iginx.sql.key.KeyExpressions.commonType;
import static cn.edu.tsinghua.iginx.sql.key.KeyExpressions.compare;
import static cn.edu.tsinghua.iginx.sql.key.KeyExpressions.normalize;
import static cn.edu.tsinghua.iginx.sql.key.KeyPlan.error;
import static cn.edu.tsinghua.iginx.sql.utils.StringEscapeUtil.unescapeStringLiteral;
import static cn.edu.tsinghua.iginx.utils.DataTypeUtils.getDataTypeFromObject;

import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.SqlParser.*;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.*;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.IntPredicate;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.TerminalNode;

/** One instance per WHERE, HAVING, ON or searched WHEN, not per parenthesized subcondition. */
final class KeyPredicates {
  private final Binder binder;
  private final KeyExpressions.Dependencies deps = new KeyExpressions.Dependencies();

  private KeyPredicates(Binder binder) {
    this.binder = binder;
  }

  private interface Test {
    Boolean get(Frame frame, boolean threeValued);
  }

  static Expr bind(Binder b, OrExpressionContext ctx) {
    KeyPredicates block = new KeyPredicates(b);
    Test test = block.or(ctx);
    // Decide only after binding every branch, including nested subqueries. Never infer per row.
    boolean threeValued = block.deps.usesKey;
    return block.deps.expr(ctx.getText(), DataType.BOOLEAN, f -> test.get(f, threeValued));
  }

  private Test or(OrExpressionContext ctx) {
    List<Test> alternatives = new ArrayList<>();
    for (AndExpressionContext and : ctx.andExpression()) {
      List<Test> terms = new ArrayList<>();
      for (PredicateContext child : and.predicate()) terms.add(predicate(child));
      alternatives.add(combine(terms, true));
    }
    return combine(alternatives, false);
  }

  private static Test combine(List<Test> tests, boolean all) {
    if (tests.size() == 1) return tests.get(0);
    return (frame, sql) -> {
      boolean unknown = false;
      for (Test test : tests) {
        Boolean result = test.get(frame, sql);
        if (result == null) unknown = true;
        else if (result != all) return result;
      }
      return unknown ? null : all;
    };
  }

  private static Boolean not(Boolean value) {
    return value == null ? null : !value;
  }

  private Test predicate(PredicateContext ctx) {
    boolean negated = ctx.NOT() != null || ctx.EXCLAMATION() != null;
    PredicateContext nested = ctx.getRuleContext(PredicateContext.class, 0);
    if (nested != null || ctx.orExpression() != null) {
      Test child = nested == null ? or(ctx.orExpression()) : predicate(nested);
      return negated ? (f, sql) -> not(child.get(f, sql)) : child;
    }
    if (ctx.predicateWithSubquery() != null) return subquery(ctx.predicateWithSubquery());
    if (ctx.comparisonOperator() != null) {
      return compareOperands(ctx.getChild(0), ctx.comparisonOperator(), ctx.getChild(2));
    }
    if (ctx.array() != null) {
      List<Expr> inputs =
          ctx.functionName() == null
              ? operands(ctx.getChild(0))
              : Collections.singletonList(functionOperand(ctx));
      return inList(inputs, ctx.inOperator(), ctx.array());
    }
    if (ctx.regex != null) {
      List<Test> tests = new ArrayList<>();
      for (Expr input : operands(ctx.getChild(0))) {
        Predicate<Object> matcher = like(input.type, ctx.regex, negated);
        tests.add(
            (f, sql) -> {
              Object x = input.get(f);
              if (x == null) return sql ? null : Boolean.FALSE;
              return matcher.test(x);
            });
      }
      return combine(tests, ctx.stringLikeOperator().type.getType() == SqlParser.OPERATOR_LIKE_AND);
    }
    throw error("Invalid predicate: " + ctx.getText());
  }

  // The grammar has a short alternative for f(path) IN (...), without a FunctionContext.
  private Expr functionOperand(PredicateContext ctx) {
    FunctionContext fn = new FunctionContext(ctx, ctx.invokingState);
    ExpressionContext arg = new ExpressionContext(fn, -1);
    arg.start = ctx.path(0).start;
    arg.stop = ctx.path(0).stop;
    arg.addChild(ctx.path(0));
    fn.start = ctx.start;
    fn.stop = ctx.RR_BRACKET().getSymbol();
    fn.addChild(ctx.functionName());
    fn.addChild(arg);
    return deps.add(KeyFunctions.bind(binder, fn));
  }

  private List<Expr> operands(ParseTree tree) {
    ParseTree node = tree;
    while (node instanceof ExpressionContext) {
      ExpressionContext expr = (ExpressionContext) node;
      if (expr.inBracketExpr != null) node = expr.inBracketExpr;
      else {
        node = expr.path();
        break;
      }
    }
    if (node instanceof PathContext && binder instanceof KeyExpressions.PathExpansion) {
      PathContext path = (PathContext) node;
      for (NodeNameContext part : path.nodeName()) {
        if (part.STAR() != null) {
          List<Expr> values = ((KeyExpressions.PathExpansion) binder).expand(path);
          values.forEach(deps::add);
          return values;
        }
      }
    }
    return Collections.singletonList(operand(tree));
  }

  // Preserve written order across the path/constant, expression and subquery alternatives.
  private Expr operand(ParseTree node) {
    if (node instanceof ExpressionContext) return deps.add(binder.expr((ExpressionContext) node));
    if (node instanceof PathContext) return deps.add(binder.path((PathContext) node));
    if (node instanceof ConstantContext) {
      return deps.add(KeyExpressions.constant(binder, (ConstantContext) node));
    }
    if (node instanceof SubqueryContext) return deps.add(scalar(binder, (SubqueryContext) node));
    if (isKeyToken(node)) return deps.add(binder.key());
    throw error("Invalid predicate operand: " + node.getText());
  }

  private Test compareOperands(ParseTree left, ComparisonOperatorContext ctx, ParseTree right) {
    List<Expr> lhs = operands(left);
    List<Expr> rhs = operands(right);
    Op op = Op.str2Op(ctx.getText());
    IntPredicate matches = comparison(op);
    List<Test> tests = new ArrayList<>();
    for (Expr a : lhs) {
      for (Expr b : rhs) {
        commonType(a.type, b.type);
        tests.add(
            (f, sql) -> {
              Object x = a.get(f);
              Object y = b.get(f);
              if (x == null || y == null) return sql ? null : Boolean.FALSE;
              return matches.test(compare(x, y));
            });
      }
    }
    return combine(tests, Op.isAndOp(op));
  }

  static IntPredicate comparison(ComparisonOperatorContext ctx) {
    return comparison(ctx == null ? Op.E : Op.str2Op(ctx.getText()));
  }

  private static IntPredicate comparison(Op op) {
    switch (op) {
      case E:
      case E_AND:
        return n -> n == 0;
      case NE:
      case NE_AND:
        return n -> n != 0;
      case L:
      case L_AND:
        return n -> n < 0;
      case LE:
      case LE_AND:
        return n -> n <= 0;
      case G:
      case G_AND:
        return n -> n > 0;
      case GE:
      case GE_AND:
        return n -> n >= 0;
      default:
        throw error("Invalid comparison operator: " + op);
    }
  }

  static Predicate<Object> like(DataType type, StringLiteralContext regex, boolean negated) {
    if (type != null && type != DataType.BINARY) throw error("LIKE requires BINARY, got " + type);
    // IGinX LIKE is a full Java regex match, not a SQL '%' / '_' translation.
    try {
      Pattern pattern = Pattern.compile(unescapeStringLiteral(regex.getText()));
      return x -> {
        String value = new String(KeyExpressions.bytes(x), StandardCharsets.UTF_8);
        return pattern.matcher(value).matches() != negated;
      };
    } catch (PatternSyntaxException e) {
      throw error("Invalid LIKE pattern: " + e.getDescription());
    }
  }

  private static boolean negated(InOperatorContext ctx) {
    switch (ctx.type.getType()) {
      case SqlParser.OPERATOR_NOT_IN:
      case SqlParser.OPERATOR_NOT_IN_AND:
      case SqlParser.OPERATOR_NOT_IN_OR:
        return true;
      default:
        return false;
    }
  }

  private static boolean allColumns(InOperatorContext ctx) {
    int type = ctx.type.getType();
    return type == SqlParser.OPERATOR_IN_AND || type == SqlParser.OPERATOR_NOT_IN_AND;
  }

  private Test inList(List<Expr> inputs, InOperatorContext op, ArrayContext array) {
    if (array.constant().isEmpty()) throw error("IN requires a non-empty list.");
    Membership set = new Membership();
    DataType type = null;
    for (ConstantContext item : array.constant()) {
      Object value = binder.constant(item);
      type = commonType(type, getDataTypeFromObject(value));
      set.add(value);
    }
    boolean negate = negated(op);
    List<Test> tests = new ArrayList<>();
    for (Expr input : inputs) {
      commonType(input.type, type);
      tests.add(
          (f, sql) -> {
            Object x = input.get(f);
            // Legacy InFilter rejects null input even for the infix NOT IN operator.
            if (!sql && x == null) return false;
            return set.test(x, sql, negate);
          });
    }
    return combine(tests, allColumns(op));
  }

  private static final class Membership {
    final Set<Object> values = new HashSet<>();
    boolean hasNull;

    void add(Object x) {
      if (x == null) hasNull = true;
      else values.add(normalize(x));
    }

    Boolean test(Object x, boolean sql, boolean negate) {
      if (x != null && values.contains(normalize(x))) return !negate;
      if (sql && (hasNull || (x == null && !values.isEmpty()))) return null;
      return negate;
    }
  }

  private Test subquery(PredicateWithSubqueryContext ctx) {
    if (ctx.EXISTS() != null) {
      Plan plan = binder.subquery(ctx.subquery(0));
      deps.usesKey |= explicitKey(ctx.subquery(0));
      boolean negate = ctx.NOT() != null;
      return (f, sql) -> plan.run(f).rows.isEmpty() == negate;
    }
    if (ctx.inOperator() == null && ctx.quantifier() == null) {
      return compareOperands(ctx.getChild(0), ctx.comparisonOperator(), ctx.getChild(2));
    }
    List<Expr> inputs = operands(ctx.getChild(0));
    ValueQuery query = new ValueQuery(binder, ctx.subquery(0));
    deps.usesKey |= query.usesKey;
    boolean in = ctx.inOperator() != null;
    Op op = in ? Op.E : Op.str2Op(ctx.comparisonOperator().getText());
    boolean all = !in && ctx.quantifier().all() != null;
    boolean hash = (!all && Op.isEqualOp(op)) || (all && Op.isNotEqualOp(op));
    boolean negate = in ? negated(ctx.inOperator()) : all;
    IntPredicate matches = comparison(op);
    List<Test> tests = new ArrayList<>();
    for (Expr input : inputs) {
      commonType(input.type, query.slot.field.getType());
      if (hash) {
        tests.add((f, sql) -> query.members(f).test(input.get(f), sql, negate));
      } else {
        tests.add((f, sql) -> query.quantify(f, input.get(f), matches, all, sql));
      }
    }
    return combine(tests, in ? allColumns(ctx.inOperator()) : Op.isAndOp(op));
  }

  static Expr scalar(Binder binder, SubqueryContext ctx) {
    ValueQuery query = new ValueQuery(binder, ctx);
    String name = query.slot.key() ? "key_value" : query.slot.field.getName();
    return new Expr(name, query.slot.field.getType(), false, query.usesKey, -1, query::scalar);
  }

  private static final class ValueQuery {
    final Plan plan;
    final int index;
    final Slot slot;
    final boolean usesKey;
    private Data indexed;
    private Membership members;

    ValueQuery(Binder binder, SubqueryContext ctx) {
      plan = binder.subquery(ctx);
      List<Slot> slots = plan.slots();
      int found = -1;
      for (int i = 0; i < slots.size(); i++) {
        Slot candidate = slots.get(i);
        if (!candidate.explicit || candidate.hidden) continue;
        if (found >= 0) throw error("Value subquery must return exactly one explicit column.");
        found = i;
      }
      if (found < 0) throw error("Value subquery must return exactly one explicit column.");
      index = found;
      slot = slots.get(index);
      usesKey = slot.key() || explicitKey(ctx);
    }

    Object scalar(Frame frame) {
      List<Object[]> rows = plan.run(frame).rows;
      if (rows.size() > 1) throw error("Scalar subquery returned more than one row.");
      return rows.isEmpty() ? null : rows.get(0)[index];
    }

    Membership members(Frame frame) {
      // The plan owns correlation and result caching. Index only a specific result by identity;
      // a different parameter frame must never reuse a previous frame's set by accident.
      Data data = plan.run(frame);
      synchronized (this) {
        if (indexed == data) return members;
        Membership set = new Membership();
        for (Object[] row : data.rows) {
          checkCancelled();
          set.add(row[index]);
        }
        indexed = data;
        members = set;
        return set;
      }
    }

    Boolean quantify(Frame frame, Object x, IntPredicate matches, boolean all, boolean sql) {
      boolean unknown = false;
      for (Object[] row : plan.run(frame).rows) {
        checkCancelled();
        Object y = row[index];
        if (x == null || y == null) {
          // Legacy mark joins look for a match (ANY) or a counterexample (ALL).
          unknown |= sql;
        } else if (matches.test(compare(x, y)) != all) {
          return !all;
        }
      }
      return unknown ? null : all;
    }
  }

  private static boolean isKeyToken(ParseTree tree) {
    return tree instanceof TerminalNode
        && ((TerminalNode) tree).getSymbol().getType() == SqlParser.KEY;
  }

  // Plan slots alone cannot reveal KEY in a filter, CASE, correlated argument or discarded
  // projection. Inspect value positions in the query tree, never text or implicit output keys.
  private static boolean explicitKey(ParseTree tree) {
    return referencesKey(tree, true);
  }

  static boolean localKey(ParseTree tree) {
    return referencesKey(tree, false);
  }

  private static boolean referencesKey(ParseTree tree, boolean nested) {
    if (!nested && tree instanceof SubqueryContext) return false;
    if (tree instanceof PathContext) {
      if (tree.getParent() instanceof TableReferenceContext
          || tree.getParent() instanceof ShowColumnsOptionsContext) return false;
      return KeyNames.isKey((PathContext) tree);
    }
    if (tree instanceof NodeNameContext) return false;
    if (isKeyToken(tree)) return true;
    for (int i = 0; i < tree.getChildCount(); i++) {
      if (referencesKey(tree.getChild(i), nested)) return true;
    }
    return false;
  }
}
