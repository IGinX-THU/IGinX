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

import static cn.edu.tsinghua.iginx.engine.shared.Constants.WINDOW_END_COL;
import static cn.edu.tsinghua.iginx.engine.shared.Constants.WINDOW_START_COL;
import static cn.edu.tsinghua.iginx.engine.shared.SqlControl.checkCancelled;
import static cn.edu.tsinghua.iginx.sql.key.KeyPlan.error;

import cn.edu.tsinghua.iginx.engine.shared.function.FunctionUtils;
import cn.edu.tsinghua.iginx.sql.IginXSqlVisitor;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.SqlParser.DownsampleClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.FunctionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.FunctionNameContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.GroupByItemContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.OrderByClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.PathContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.PredicateContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.QueryClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SelectContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SelectSublistContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SpecialClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SubqueryContext;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Binder;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Expr;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Frame;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Slot;
import cn.edu.tsinghua.iginx.thrift.ColumnRole;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.TerminalNode;

/** Binds one SELECT's grouping stage. Aggregate arguments always see the original sample frames. */
final class KeyGroups {
  private final List<Slot> input;
  private final List<Expr> keys = new ArrayList<>();
  private final Window window;

  KeyGroups(Binder binder, List<Slot> input, SelectContext ctx) {
    this.input = input;
    SpecialClauseContext special = ctx.specialClause();
    window =
        special == null || special.downsampleClause() == null
            ? null
            : new Window(binder, special.downsampleClause());
    if (special != null || containsAggregate(ctx.selectClause())) {
      new Validation(binder).bind(ctx);
    }
  }

  boolean grouped() {
    return !keys.isEmpty();
  }

  boolean groupByKey() {
    return keys.stream().anyMatch(e -> e.direct >= 0 && input.get(e.direct).key());
  }

  boolean window() {
    return window != null;
  }

  // Capturing an outer column reads its slot, not the result of an arbitrary grouping
  // expression. GROUP BY KEY % 2 therefore cannot expose the original KEY to a subquery.
  private void validateCapture(int index) {
    if (keys.stream().anyMatch(key -> key.direct == index)) {
      return;
    }
    Slot slot = input.get(index);
    if (slot.key()) {
      if (window()) {
        return; // The output frame contains the window start.
      }
      throw error("KEY must be grouped or aggregated.");
    }
    throw error("GROUP BY does not include the expression " + slot.field.getName());
  }

  // A set operation has its own query node. Its ORDER BY does not belong to either SELECT.
  static OrderByClauseContext orderOf(SelectContext ctx) {
    ParserRuleContext query = ctx.getParent();
    return query instanceof QueryClauseContext && query.getParent() != null
        ? query.getParent().getRuleContext(OrderByClauseContext.class, 0)
        : null;
  }

  List<Frame> apply(List<Frame> filtered, Frame parent, boolean aggregate) {
    if (window != null) {
      return window.apply(filtered, parent);
    }
    if (!grouped()) {
      if (!aggregate) {
        return filtered;
      }
      // A global reduction has one group even when WHERE eliminated every sample.
      return Collections.singletonList(
          new Frame(new Object[input.size()], parent, filtered, null, null));
    }
    // Match RowUtils.seqBuild for ordinary GROUP BY columns. The order of these groups
    // is observable when sequence() assigns a new key before an outer query reads them.
    boolean ordinary =
        keys.stream().allMatch(k -> k.direct >= 0 && input.get(k.direct).role == ColumnRole.VALUE);
    Map<List<Object>, List<Frame>> groups = ordinary ? new HashMap<>() : new LinkedHashMap<>();
    for (Frame sample : filtered) {
      checkCancelled();
      List<Object> tuple = new ArrayList<>(keys.size());
      for (Expr key : keys) {
        Object value = key.get(sample);
        tuple.add(ordinary && value instanceof Number ? value : KeyExpressions.normalize(value));
      }
      groups.computeIfAbsent(tuple, ignored -> new ArrayList<>()).add(sample);
    }
    List<Frame> result = new ArrayList<>(groups.size());
    for (List<Frame> samples : groups.values()) {
      checkCancelled();
      result.add(new Frame(samples.get(0).row, parent, samples, null, null));
    }
    return result;
  }

  private static boolean aggregateCall(ParseTree tree) {
    // The grammar also has a short f(path) IN (...) predicate without a FunctionContext.
    FunctionNameContext name =
        tree instanceof FunctionContext
            ? ((FunctionContext) tree).functionName()
            : tree instanceof PredicateContext ? ((PredicateContext) tree).functionName() : null;
    return name != null && KeyFunctions.isAggregate(name.getText());
  }

  private static boolean containsAggregate(ParseTree tree) {
    if (tree instanceof SubqueryContext) {
      return false;
    }
    if (aggregateCall(tree)) {
      return true;
    }
    for (int i = 0; i < tree.getChildCount(); i++) {
      if (containsAggregate(tree.getChild(i))) {
        return true;
      }
    }
    return false;
  }

  private static ParseTree unwrap(ParseTree tree) {
    while (tree instanceof ExpressionContext) {
      ExpressionContext expr = (ExpressionContext) tree;
      if (expr.inBracketExpr == null) {
        return expr.path() == null ? expr : expr.path();
      }
      tree = expr.inBracketExpr;
    }
    return tree;
  }

  private static boolean keyToken(ParseTree tree) {
    return tree instanceof TerminalNode
        && ((TerminalNode) tree).getSymbol().getType() == SqlParser.KEY;
  }

  private enum Clause {
    SELECT,
    HAVING,
    ORDER
  }

  /** Validate subexpressions, not just the top-level aggregate flag (e.g. SUM(v) + KEY). */
  private final class Validation {
    private final Binder binder;
    private final List<ParseTree> terms = new ArrayList<>();
    private final Map<String, SelectSublistContext> aliases = new HashMap<>();

    Validation(Binder binder) {
      this.binder = binder;
    }

    void bind(SelectContext ctx) {
      List<SelectSublistContext> items = ctx.selectClause().selectSublist();
      for (SelectSublistContext item : items) {
        if (item.asClause() != null) {
          String name = KeyNames.identifier(item.asClause().identifier());
          aliases.put(name, aliases.containsKey(name) ? null : item);
        }
      }
      SpecialClauseContext special = ctx.specialClause();
      if (special != null && special.groupByClause() != null) {
        for (GroupByItemContext item : special.groupByClause().groupByItem()) {
          bindGroup(unwrap(item.getChild(0)));
        }
      }
      // WHERE, JOIN ON and the grouping terms above bind against individual samples.
      // Subsequent nested queries must respect the stage of the scope they actually capture.
      if (binder instanceof KeyScope) {
        ((KeyScope) binder).validateCapture = KeyGroups.this::validateCapture;
      }
      for (SelectSublistContext item : items) {
        if (item.sequence() == null) {
          validate(item.getChild(0), Clause.SELECT);
        }
      }
      if (special != null && special.havingClause() != null) {
        validate(special.havingClause(), Clause.HAVING);
      }
      OrderByClauseContext order = orderOf(ctx);
      if (order != null) {
        validate(order, Clause.ORDER);
      }
    }

    private String ordinaryName(ParseTree tree) {
      if (tree instanceof PathContext) {
        PathContext path = (PathContext) tree;
        if (path.nodeName().size() == 1 && !KeyNames.isKey(path)) {
          return KeyNames.path(path);
        }
      }
      return null;
    }

    private Expr reference(ParseTree tree) {
      return keyToken(tree) ? binder.key() : binder.path((PathContext) tree);
    }

    private ParseTree aliasTerm(String name) {
      SelectSublistContext alias = aliases.get(name);
      if (alias == null) {
        throw KeyPlan.ambiguousColumn(name.toString());
      }
      if (alias.sequence() != null) {
        throw error("sequence() is available only after pagination.");
      }
      ParseTree term = unwrap(alias.getChild(0));
      // GROUP BY and HAVING must not silently shadow an unrelated input. ORDER BY may.
      for (int i = 0; i < input.size(); i++) {
        Slot slot = input.get(i);
        if (!slot.hidden
            && slot.role == ColumnRole.VALUE
            && name.equals(slot.name)
            && (!(term instanceof PathContext) || reference(term).direct != i)) {
          throw KeyPlan.ambiguousColumn(name.toString());
        }
      }
      return term;
    }

    private void bindGroup(ParseTree term) {
      String name = ordinaryName(term);
      if (aliases.containsKey(name)) {
        term = aliasTerm(name);
      }
      Expr expr =
          term instanceof ExpressionContext
              ? binder.expr((ExpressionContext) term)
              : reference(term);
      if (expr.aggregate) {
        throw error("Aggregate is not allowed in GROUP BY: " + term.getText());
      }
      keys.add(expr);
      terms.add(term);
    }

    private void validate(ParseTree node, Clause clause) {
      ParseTree tree = unwrap(node);
      if (tree instanceof SubqueryContext || aggregateCall(tree)) {
        return;
      }
      if (clause != Clause.SELECT && outputReference(tree)) {
        if (clause == Clause.HAVING) {
          aliasTerm(ordinaryName(tree));
        }
        // SELECT terms were checked above. Projection binding resolves ORDER BY aliases.
        return;
      }
      for (ParseTree term : terms) {
        if (same(tree, term, clause != Clause.SELECT)) {
          return;
        }
      }
      if (tree instanceof PathContext || keyToken(tree)) {
        Expr expr = reference(tree);
        if (expr.direct >= 0) {
          validateCapture(expr.direct);
        }
        return;
      }
      for (int i = 0; i < tree.getChildCount(); i++) {
        validate(tree.getChild(i), clause);
      }
    }

    private boolean outputReference(ParseTree tree) {
      String name = ordinaryName(tree);
      return aliases.containsKey(name)
          || (window() && (WINDOW_START_COL.equals(name) || WINDOW_END_COL.equals(name)));
    }

    // Match the operator tree rather than concatenating token text: (a+b)*c differs from a+b*c.
    // Qualified paths and KEY spellings match by bound slot, never by case-folded display name.
    private boolean same(ParseTree left, ParseTree right, boolean outputs) {
      left = unwrap(left);
      right = unwrap(right);
      if (left instanceof SubqueryContext || right instanceof SubqueryContext) {
        return left == right; // Never resolve an inner path against the outer binder.
      }
      if (left instanceof PathContext || keyToken(left)) {
        if (!(right instanceof PathContext || keyToken(right))
            || (outputs && outputReference(left))) {
          return false;
        }
        int slot = reference(left).direct;
        return slot >= 0 && slot == reference(right).direct;
      }
      if (left.getClass() != right.getClass() || left.getChildCount() != right.getChildCount()) {
        return false;
      }
      if (left instanceof FunctionNameContext && FunctionUtils.isSysFunc(left.getText())) {
        return left.getText().equalsIgnoreCase(right.getText());
      }
      if (left instanceof TerminalNode) {
        int type = ((TerminalNode) left).getSymbol().getType();
        return type == ((TerminalNode) right).getSymbol().getType()
            && (type == SqlParser.ID
                    || type == SqlParser.SINGLE_QUOTE_STRING_LITERAL
                    || type == SqlParser.DOUBLE_QUOTE_STRING_LITERAL
                ? left.getText().equals(right.getText())
                : left.getText().equalsIgnoreCase(right.getText()));
      }
      for (int i = 0; i < left.getChildCount(); i++) {
        if (!same(left.getChild(i), right.getChild(i), outputs)) {
          return false;
        }
      }
      return true;
    }
  }

  private final class Window {
    private final Expr key;
    private final BigInteger width;
    private final BigInteger slide;
    private final Pair<Long, Long> range;

    Window(Binder binder, DownsampleClauseContext ctx) {
      Expr key = binder.key();
      if (key.direct < 0 || !input.get(key.direct).key() || input.get(key.direct).hidden) {
        throw error("OVER WINDOW requires a row key.");
      }
      this.key = key;
      IginXSqlVisitor visitor =
          binder instanceof KeyScope ? ((KeyScope) binder).visitor() : new IginXSqlVisitor();
      try {
        width = BigInteger.valueOf(visitor.parseAggLen(ctx.aggLen(0)));
        slide =
            ctx.SLIDE() == null ? width : BigInteger.valueOf(visitor.parseAggLen(ctx.aggLen(1)));
        range = ctx.timeInterval() == null ? null : visitor.parseTimeInterval(ctx.timeInterval());
      } catch (NumberFormatException | ArithmeticException ex) {
        throw error("Window argument exceeds LONG range: " + ctx.getText());
      }
      if (width.signum() <= 0 || slide.signum() <= 0) {
        throw error("Window SIZE and SLIDE must be positive.");
      }
    }

    private long keyOf(Frame sample) {
      return (Long) key.get(sample);
    }

    List<Frame> apply(List<Frame> filtered, Frame parent) {
      List<Frame> samples = new ArrayList<>();
      for (Frame sample : filtered) {
        checkCancelled();
        long k = keyOf(sample);
        if (range == null || (k >= range.k && k < range.v)) {
          samples.add(sample);
        }
      }
      if (samples.isEmpty()) {
        return Collections.emptyList();
      }
      samples.sort(Comparator.comparingLong(this::keyOf));
      BigInteger start = BigInteger.valueOf(range == null ? keyOf(samples.get(0)) : range.k);
      BigInteger stop =
          range == null
              ? BigInteger.valueOf(keyOf(samples.get(samples.size() - 1))).add(BigInteger.ONE)
              : BigInteger.valueOf(range.v);
      // Last index = max(0, ceil((R - L - width) / slide)). Never truncate a final window.
      BigInteger span = stop.subtract(start).subtract(width).max(BigInteger.ZERO);
      BigInteger lastIndex = span.add(slide).subtract(BigInteger.ONE).divide(slide);
      BigInteger last = start.add(lastIndex.multiply(slide));
      List<Frame> result = new ArrayList<>();
      int lo = 0;
      int hi = 0;
      while (lo < samples.size() && start.compareTo(last) <= 0) {
        checkCancelled();
        BigInteger first = BigInteger.valueOf(keyOf(samples.get(lo)));
        if (first.compareTo(start) < 0) {
          lo++;
          continue;
        }
        BigInteger end = start.add(width);
        if (first.compareTo(end) >= 0) {
          // Jump over an arbitrary number of empty windows, even across the full LONG domain.
          BigInteger skip = first.subtract(end).divide(slide).add(BigInteger.ONE);
          start = start.add(skip.multiply(slide));
          continue;
        }
        long begin = start.longValueExact(); // start <= first <= Long.MAX_VALUE
        long inclusive;
        try {
          inclusive = end.subtract(BigInteger.ONE).longValueExact();
        } catch (ArithmeticException ex) {
          throw error("Window end exceeds LONG range at " + begin);
        }
        hi = Math.max(lo, hi);
        while (hi < samples.size() && keyOf(samples.get(hi)) <= inclusive) {
          checkCancelled();
          hi++;
        }
        Object[] row = new Object[input.size()];
        row[key.direct] = begin;
        result.add(new Frame(row, parent, samples.subList(lo, hi), begin, inclusive));
        start = start.add(slide);
      }
      return result;
    }
  }
}
