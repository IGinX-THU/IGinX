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
package cn.edu.tsinghua.iginx.sql;

import static cn.edu.tsinghua.iginx.sql.DeleteQueryValues.checkCancelled;
import static cn.edu.tsinghua.iginx.sql.DeleteQueryValues.checked;

import cn.edu.tsinghua.iginx.engine.logical.utils.DeleteKeyRanges;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.sql.SqlParser.AndExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ConstantContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.DateExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.DeleteStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.InOperatorContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.NodeNameContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.OrExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.PathContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.PredicateContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.PredicateWithSubqueryContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SubqueryContext;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.statement.DeleteStatement;
import cn.edu.tsinghua.iginx.utils.TimeUtils;
import java.math.BigDecimal;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.TerminalNode;
import org.antlr.v4.runtime.tree.Trees;

/** Exact DELETE predicates. The SQL visitor never executes reads; only resolve may do so. */
public final class DeletePredicate {
  private static final Pattern DURATION_PART = Pattern.compile("([0-9]+)([a-zA-Z]+)");

  private final DeleteStatementContext statement;
  private final Function<NodeNameContext, String> decode;
  private final Function<SubqueryContext, List<Object>> read;
  private final Instant now = Instant.now();

  DeletePredicate(DeleteStatementContext statement, Function<NodeNameContext, String> decode) {
    this(statement, decode, null);
  }

  private DeletePredicate(
      DeleteStatementContext statement,
      Function<NodeNameContext, String> decode,
      Function<SubqueryContext, List<Object>> read) {
    this.statement = statement;
    this.decode = decode;
    this.read = read;
  }

  static boolean hasSubquery(DeleteStatementContext statement) {
    return !Trees.findAllRuleNodes(statement.whereClause(), SqlParser.RULE_subquery).isEmpty();
  }

  /**
   * Resolve after target authorization and before planning any writes. The reader must authorize
   * each independent query, reject unbound references and return its complete single explicit
   * column (including NULLs), or throw. A failed read must never be represented by an empty list.
   */
  public static void resolve(
      DeleteStatement statement, Function<SubqueryContext, List<Object>> read) {
    DeleteStatementContext condition = statement.getPendingDelete();
    if (condition == null) {
      statement.requireExecutable();
      return;
    }
    if (read == null || condition.whereClause() == null || !hasSubquery(condition)) {
      throw new SQLParserException("Missing DELETE subquery or reader.");
    }
    checkCancelled();
    List<String> targets = new ArrayList<>(statement.getPaths());
    new DeleteReadGuard(targets).check(condition.whereClause());
    List<KeyRange> ranges =
        new DeletePredicate(condition, DeleteReadGuard::decode, read).evaluate();
    checkCancelled();
    if (!targets.equals(statement.getPaths())) {
      throw new SQLParserException("DELETE targets changed during subquery evaluation.");
    }
    statement.resolvePendingDelete(condition, ranges);
  }

  private List<Object> rows(SubqueryContext query) {
    if (read == null) {
      throw new SQLParserException("Unresolved DELETE subquery.");
    }
    checkCancelled();
    List<Object> result = read.apply(query);
    checkCancelled();
    if (result == null) {
      throw new SQLParserException("Missing DELETE subquery result.");
    }
    return result;
  }

  List<KeyRange> evaluate() {
    return evaluate(statement.whereClause().orExpression()).matches();
  }

  private DeleteKeyRanges evaluate(OrExpressionContext ctx) {
    DeleteKeyRanges result = null;
    for (AndExpressionContext and : ctx.andExpression()) {
      DeleteKeyRanges conjunction = null;
      for (PredicateContext predicate : and.predicate()) {
        DeleteKeyRanges next = evaluate(predicate);
        conjunction = checked(conjunction == null ? next : conjunction.and(next));
      }
      if (conjunction == null) {
        throw new SQLParserException("Missing DELETE predicate.");
      }
      result = checked(result == null ? conjunction : result.or(conjunction));
    }
    if (result == null) {
      throw new SQLParserException("Missing DELETE predicate.");
    }
    return result;
  }

  private DeleteKeyRanges evaluate(PredicateContext ctx) {
    PredicateContext negated = ctx.getRuleContext(PredicateContext.class, 0);
    if (negated != null && (ctx.NOT() != null || ctx.EXCLAMATION() != null)) {
      return evaluate(negated).not();
    }
    if (ctx.orExpression() != null) {
      DeleteKeyRanges nested = evaluate(ctx.orExpression());
      return ctx.NOT() != null || ctx.EXCLAMATION() != null ? nested.not() : nested;
    }
    if (ctx.predicateWithSubquery() != null) {
      return subquery(ctx.predicateWithSubquery());
    }
    if (ctx.array() != null && ctx.functionName() == null) {
      requireKey(unwrap(ctx.getChild(0)));
      return membership(ctx);
    }
    if (ctx.comparisonOperator() == null || ctx.getChildCount() != 3) {
      throw new SQLParserException("Unsupported DELETE predicate: " + ctx.getText());
    }
    return comparison(ctx.getChild(0), ctx.comparisonOperator(), ctx.getChild(2));
  }

  private DeleteKeyRanges subquery(PredicateWithSubqueryContext ctx) {
    if (ctx.EXISTS() != null) {
      boolean exists = !rows(ctx.subquery(0)).isEmpty();
      return DeleteQueryValues.truth(ctx.NOT() == null ? exists : !exists);
    }
    if (ctx.inOperator() == null && ctx.quantifier() == null) {
      return comparison(ctx.getChild(0), ctx.comparisonOperator(), ctx.getChild(2));
    }
    requireKey(unwrap(ctx.getChild(0)));
    List<Object> values = rows(ctx.subquery(0));
    if (ctx.inOperator() != null) {
      return applyIn(ctx.inOperator(), DeleteQueryValues.quantify(Op.E, false, values));
    }
    Op op = Op.str2Op(ctx.comparisonOperator().getText());
    return DeleteQueryValues.quantify(op, ctx.quantifier().all() != null, values);
  }

  private DeleteKeyRanges comparison(
      ParseTree lhs, SqlParser.ComparisonOperatorContext operator, ParseTree rhs) {
    // Direct KEY/path/constant/subquery children and expression operands share the same binding.
    ParseTree left = unwrap(lhs);
    ParseTree right = unwrap(rhs);
    Op op = Op.str2Op(operator.getText());
    if (isScalar(left)
        && isScalar(right)
        && (left instanceof SubqueryContext || right instanceof SubqueryContext)) {
      return DeleteQueryValues.compareScalars(scalar(left), op, scalar(right));
    }
    if (isScalar(left)) {
      requireKey(right);
      return DeleteKeyRanges.compare(Op.getDirectionOpposite(op), scalar(left));
    }
    requireKey(left);
    if (!isScalar(right)) {
      throw new SQLParserException("delete clause can not use value or path filter.");
    }
    return DeleteKeyRanges.compare(op, scalar(right));
  }

  private static boolean isScalar(ParseTree operand) {
    return operand instanceof ConstantContext || operand instanceof SubqueryContext;
  }

  private BigDecimal scalar(ParseTree operand) {
    return operand instanceof SubqueryContext
        ? DeleteQueryValues.scalar(rows((SubqueryContext) operand))
        : value((ConstantContext) operand);
  }

  private static ParseTree unwrap(ParseTree tree) {
    while (tree instanceof ExpressionContext) {
      ExpressionContext expr = (ExpressionContext) tree;
      if (expr.inBracketExpr != null) {
        tree = expr.inBracketExpr;
      } else if (expr.constant() != null) {
        return expr.constant();
      } else if (expr.path() != null) {
        return expr.path();
      } else if (expr.subquery() != null) {
        return expr.subquery();
      } else {
        throw new SQLParserException("Cannot determine exact DELETE keys for " + expr.getText());
      }
    }
    return tree;
  }

  private void requireKey(ParseTree tree) {
    if (tree instanceof TerminalNode
        && ((TerminalNode) tree).getSymbol().getType() == SqlParser.KEY) {
      return;
    }
    if (!(tree instanceof PathContext)) {
      throw new SQLParserException("delete clause can not use value or path filter.");
    }
    List<NodeNameContext> nodes = ((PathContext) tree).nodeName();
    int last = nodes.size() - 1;
    if (last < 0 || nodes.get(last).getStart().getType() != SqlParser.KEY) {
      throw new SQLParserException("delete clause can not use value or path filter.");
    }
    if (last == 0) {
      return;
    }
    // A qualified key must refer to the same source for every deletion target.
    for (PathContext target : statement.path()) {
      if (target.nodeName().size() != last + 1) {
        throw new SQLParserException("Unknown DELETE key source: " + tree.getText());
      }
      for (int i = 0; i < last; i++) {
        if (nodes.get(i).STAR() != null
            || !decode.apply(nodes.get(i)).equals(decode.apply(target.nodeName(i)))) {
          throw new SQLParserException("Unknown DELETE key source: " + tree.getText());
        }
      }
    }
  }

  private DeleteKeyRanges membership(PredicateContext ctx) {
    if (ctx.array().constant().isEmpty()) {
      throw new SQLParserException("DELETE IN requires a non-empty list.");
    }
    DeleteQueryValues.Points points = new DeleteQueryValues.Points();
    for (ConstantContext constant : ctx.array().constant()) {
      points.add(value(constant));
    }
    return applyIn(ctx.inOperator(), points.build());
  }

  private static DeleteKeyRanges applyIn(InOperatorContext operator, DeleteKeyRanges in) {
    switch (operator.type.getType()) {
      case SqlParser.OPERATOR_NOT_IN:
      case SqlParser.OPERATOR_NOT_IN_AND:
      case SqlParser.OPERATOR_NOT_IN_OR:
        return in.not();
      case SqlParser.IN:
      case SqlParser.OPERATOR_IN_AND:
      case SqlParser.OPERATOR_IN_OR:
        return in;
      default:
        throw new SQLParserException("Unsupported DELETE IN operator.");
    }
  }

  private BigDecimal value(ConstantContext ctx) {
    if (ctx.NULL() != null) {
      return null;
    }
    try {
      if (ctx.INT() != null) {
        return BigDecimal.valueOf(Long.parseLong(ctx.getText()));
      }
      if (ctx.realLiteral() != null) {
        // Compare against the actual DOUBLE value without rounding the LONG key to DOUBLE.
        return new BigDecimal(Double.parseDouble(ctx.getText()));
      }
      if (ctx.dateExpression() != null) {
        return BigDecimal.valueOf(date(ctx.dateExpression()));
      }
    } catch (ArithmeticException | IllegalArgumentException | DateTimeException e) {
      throw new SQLParserException("Invalid or out-of-range DELETE key: " + ctx.getText());
    }
    throw new SQLParserException(
        "DELETE KEY requires a numeric or date constant: " + ctx.getText());
  }

  private long date(DateExpressionContext ctx) {
    SqlParser.DateFormatContext format = ctx.dateFormat();
    long time;
    if (format.TIME_WITH_UNIT() != null) {
      time = duration(format.getText());
    } else {
      Instant instant = format.NOW() != null ? now : timestamp(format.getText());
      time =
          BigDecimal.valueOf(instant.getEpochSecond(), -9)
              .add(BigDecimal.valueOf(instant.getNano()))
              .longValueExact();
    }
    for (int i = 1; i < ctx.getChildCount(); i += 2) {
      long delta = duration(ctx.getChild(i + 1).getText());
      time =
          "+".equals(ctx.getChild(i).getText())
              ? Math.addExact(time, delta)
              : Math.subtractExact(time, delta);
    }
    return time;
  }

  private static Instant timestamp(String text) {
    // Use the SQL date formats but check the nanosecond conversion before narrowing to LONG.
    for (DateTimeFormatter format :
        new DateTimeFormatter[] {TimeUtils.formatter, TimeUtils.formatterU, TimeUtils.formatterN}) {
      try {
        return LocalDateTime.parse(text, format).atZone(ZoneId.systemDefault()).toInstant();
      } catch (DateTimeException ignored) {
        // Try the next supported precision.
      }
    }
    throw new SQLParserException("Invalid DELETE timestamp: " + text);
  }

  private static long duration(String text) {
    Matcher parts = DURATION_PART.matcher(text);
    long total = 0;
    int offset = 0;
    while (parts.find()) {
      String unit = parts.group(2).toLowerCase(Locale.ROOT);
      if (parts.start() != offset || unit.equals("mo")) {
        throw new SQLParserException("Unsupported DELETE duration: " + text);
      }
      long scale =
          TimeUtils.convertTimeWithUnitStrToLong(0, 1, unit, TimeUtils.DEFAULT_TIMESTAMP_PRECISION);
      total = Math.addExact(total, Math.multiplyExact(Long.parseLong(parts.group(1)), scale));
      offset = parts.end();
    }
    if (offset != text.length()) {
      throw new SQLParserException("Invalid DELETE duration: " + text);
    }
    return total;
  }
}
