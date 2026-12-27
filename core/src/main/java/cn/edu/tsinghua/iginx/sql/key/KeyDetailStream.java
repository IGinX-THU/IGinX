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

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MAX_VAL;
import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MIN_VAL;
import static cn.edu.tsinghua.iginx.engine.shared.SqlControl.checkCancelled;
import static cn.edu.tsinghua.iginx.sql.key.KeyPlan.error;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.ROW_KEY;

import cn.edu.tsinghua.iginx.engine.logical.utils.DeleteKeyRanges;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.exception.UncheckedExecutionException;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.SqlParser.*;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Expr;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Frame;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Slot;
import cn.edu.tsinghua.iginx.thrift.ColumnRole;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.Trees;

/** Single-source detail SELECT. Only one accepted row may be buffered between cursor calls. */
final class KeyDetailStream implements RowStream {
  private final RowStream input;
  private final String path;
  private final Header sourceHeader;
  private final Expr where;
  private final KeyProjection projection;
  private final Header header;
  private long offset;
  private long remaining = Long.MAX_VALUE;
  private Row pending;
  private boolean closed;

  static RowStream open(
      KeyQuery.Execution execution,
      KeyQuery.Scan scan,
      SelectContext select,
      OrderByClauseContext order,
      LimitClauseContext limit)
      throws PhysicalException {
    FromClauseContext from = select.fromClause();
    if (order != null
        || from == null
        || from.tableReference().path() == null
        || !from.joinPart().isEmpty()
        || select.specialClause() != null
        || select.selectClause().DISTINCT() != null
        || select.selectClause().VALUE2META() != null
        || !streamable(select)) {
      return null;
    }
    String path = KeyNames.path(from.tableReference().path());
    TagFilter tags =
        select.withClause() == null ? null : execution.visitor.parseWithClause(select.withClause());
    Bounds bounds = new Bounds();
    if (select.whereClause() != null) bounds.restrict(select.whereClause().orExpression());
    // Even an impossible WHERE needs a real schema for name binding and wildcard expansion.
    boolean empty = bounds.start >= bounds.end;
    // Expand against the whole source when a key partition can hide columns or tag instances.
    // The original WHERE still filters rows.
    if (empty || (bounds.narrowed() && needsFullHeader(select))) bounds = new Bounds();
    while (true) {
      checkCancelled();
      RowStream rows = scan.open(path, tags, bounds.start, bounds.end);
      try {
        Header schema = rows.getHeader();
        checkCancelled();
        if (schema == null) {
          if (!bounds.narrowed()) throw new PhysicalException("Missing scan header for " + path);
        } else if (!bounds.narrowed() || coversFields(select, path, schema)) {
          return new KeyDetailStream(execution, rows, path, schema, select, limit, empty);
        }
      } catch (PhysicalException | RuntimeException | Error failure) {
        closeOnFailure(rows, failure);
        throw failure;
      }
      // The selected fragments did not supply all fields. Retry once without the routing hint;
      // never synthesize ordinary columns or consume a row to discover their types.
      rows.close();
      bounds = new Bounds();
    }
  }

  private static boolean streamable(ParseTree node) {
    // FunctionName also covers the short f(path) IN (...) predicate grammar.
    if (node instanceof FunctionNameContext
        || node instanceof SubqueryContext
        || node instanceof SequenceContext
        || node instanceof AsKeyClauseContext) return false;
    for (int i = 0; i < node.getChildCount(); i++) {
      if (!streamable(node.getChild(i))) return false;
    }
    return true;
  }

  private static boolean needsFullHeader(SelectContext select) {
    boolean withoutTags = select.withClause() != null && select.withClause().WITHOUT() != null;
    for (ParseTree node : Trees.findAllRuleNodes(select, SqlParser.RULE_path)) {
      if (node.getParent() instanceof TableReferenceContext) continue;
      List<NodeNameContext> nodes = ((PathContext) node).nodeName();
      if (nodes.stream().anyMatch(n -> n.STAR() != null)) return true;
      // Even an untagged a.a.key in this partition cannot rule out a.a.key[site=B] elsewhere.
      if (!withoutTags && nodes.size() > 1) return true;
    }
    return false;
  }

  private static boolean coversFields(SelectContext select, String path, Header schema) {
    for (ParseTree node : Trees.findAllRuleNodes(select, SqlParser.RULE_path)) {
      PathContext ref = (PathContext) node;
      if (node.getParent() instanceof TableReferenceContext || KeyNames.isKey(ref)) continue;
      String qualified = path + "." + KeyNames.path(ref);
      // One tagged instance does not prove that the range contains all instances of this path.
      boolean found = false;
      for (Field field : schema.getFields()) {
        if (!qualified.equals(field.getName())) continue;
        if (!field.getTags().isEmpty()) return false;
        found = true;
      }
      if (!found) return false;
    }
    return true;
  }

  private KeyDetailStream(
      KeyQuery.Execution execution,
      RowStream input,
      String path,
      Header sourceHeader,
      SelectContext select,
      LimitClauseContext limit,
      boolean empty) {
    this.input = input;
    this.path = path;
    this.sourceHeader = sourceHeader;
    AsClauseContext alias = select.fromClause().tableReference().asClause();
    String source = alias == null ? path : KeyNames.identifier(alias.identifier());
    List<Slot> slots = KeyQuery.scanSlots(path, source, sourceHeader);
    KeyScope scope = new KeyScope(execution, null, slots, select.fromClause());
    where =
        select.whereClause() == null ? null : scope.condition(select.whereClause().orExpression());
    projection = new KeyProjection(slots, scope, select.selectClause(), false, false, false, false);
    List<ColumnRole> roles = new ArrayList<>();
    List<Field> fields = new ArrayList<>();
    for (Slot slot : projection.slots()) {
      roles.add(slot.role);
      if (!slot.key()) fields.add(slot.field);
    }
    // Direct sparse projections are already pruned by evaluate. Computations can legitimately
    // produce all-null rows, which must survive downstream wrappers even on a later page.
    boolean retain = fields.isEmpty();
    for (SelectSublistContext item : select.selectClause().selectSublist()) {
      if (item.expression() != null && !(operand(item.expression()) instanceof PathContext)) {
        retain = true;
      }
    }
    header = new Header(roles.contains(ROW_KEY) ? Field.KEY : null, fields, roles, retain);
    if (limit != null) {
      try {
        if (limit.offsetClause() != null) {
          offset = Long.parseLong(limit.offsetClause().INT().getText());
        }
        remaining = Long.parseLong(limit.INT().getText());
      } catch (NumberFormatException e) {
        throw error("The LIMIT or OFFSET in '" + limit.getText() + "' is out of range.");
      }
    }
    if (empty || projection.noMatchingColumns()) remaining = 0;
  }

  @Override
  public Header getHeader() {
    return header;
  }

  @Override
  public boolean hasNext() throws PhysicalException {
    if (closed) return false;
    try {
      checkCancelled();
      if (pending != null) return true;
      while (remaining > 0) {
        boolean available = input.hasNext();
        checkCancelled();
        if (!available) break;
        Row row = input.next();
        checkCancelled();
        if (!sourceHeader.hasKey()
            || row.getKey() == Row.NON_EXISTED_KEY
            || row.getKey() == KEY_MAX_VAL) {
          throw KeyPlan.missingKey(path);
        }
        Object[] values = new Object[sourceHeader.getFieldSize() + 1];
        values[0] = row.getKey();
        System.arraycopy(row.getValues(), 0, values, 1, values.length - 1);
        Frame frame = new Frame(values, null);
        if (where != null && !Boolean.TRUE.equals(where.get(frame))) continue;
        Object[] projected = projection.evaluate(frame);
        if (projected == null) continue;
        if (offset > 0) {
          offset--;
          continue;
        }
        if (header.hasKey()) {
          Object[] fields = new Object[header.getFieldSize()];
          int index = 0;
          for (int i = 0; i < projected.length; i++) {
            if (header.getColumnRoles().get(i) != ROW_KEY) fields[index++] = projected[i];
          }
          pending = new Row(header, row.getKey(), fields);
        } else {
          pending = new Row(header, projected);
        }
        return true;
      }
      close();
      return false;
    } catch (SQLParserException | UncheckedExecutionException failure) {
      closeOnFailure(this, failure);
      throw new PhysicalException(failure.getMessage(), failure);
    } catch (PhysicalException | RuntimeException | Error failure) {
      closeOnFailure(this, failure);
      throw failure;
    }
  }

  @Override
  public Row next() throws PhysicalException {
    if (!hasNext()) throw new PhysicalException("The row stream is exhausted");
    Row result = pending;
    pending = null;
    if (--remaining == 0) close();
    return result;
  }

  @Override
  public void close() throws PhysicalException {
    if (closed) return;
    closed = true;
    pending = null;
    input.close();
  }

  private static void closeOnFailure(RowStream stream, Throwable failure) {
    try {
      stream.close();
    } catch (PhysicalException | RuntimeException | Error closeFailure) {
      if (failure != closeFailure) failure.addSuppressed(closeFailure);
    }
  }

  private static ParseTree operand(ParseTree node) {
    while (node instanceof ExpressionContext) {
      ExpressionContext expr = (ExpressionContext) node;
      if (expr.path() != null) return expr.path();
      if (expr.constant() != null) return expr.constant();
      if (expr.inBracketExpr == null) break;
      node = expr.inBracketExpr;
    }
    return node;
  }

  /** Only positive conjuncts of direct KEY/integer comparisons imply a scan bound. */
  static final class Bounds {
    long start = KEY_MIN_VAL;
    long end = KEY_MAX_VAL;

    boolean narrowed() {
      return start != KEY_MIN_VAL || end != KEY_MAX_VAL;
    }

    void restrict(OrExpressionContext or) {
      if (or.andExpression().size() != 1) return;
      for (PredicateContext term : or.andExpression(0).predicate()) {
        if (term.NOT() != null || term.EXCLAMATION() != null) continue;
        if (term.orExpression() != null) {
          restrict(term.orExpression());
          continue;
        }
        if (term.comparisonOperator() == null) continue;
        ParseTree left = operand(term.getChild(0));
        ParseTree right = operand(term.getChild(2));
        boolean reversed = left instanceof ConstantContext;
        ParseTree key = reversed ? right : left;
        ParseTree literal = reversed ? left : right;
        if (!(literal instanceof ConstantContext) || ((ConstantContext) literal).INT() == null) {
          continue;
        }
        if (key != term.KEY()
            && !(key instanceof PathContext && KeyNames.isKey((PathContext) key))) {
          continue;
        }
        Op op = Op.str2Op(term.comparisonOperator().getText());
        if (reversed) op = Op.getDirectionOpposite(op);
        // Reuse the exact, overflow-safe half-open key domain; leave disjoint sets to WHERE.
        List<KeyRange> ranges =
            DeleteKeyRanges.compare(op, new BigDecimal(literal.getText())).matches();
        if (ranges.isEmpty()) {
          end = start;
        } else if (ranges.size() == 1) {
          start = Math.max(start, ranges.get(0).getBeginKey());
          end = Math.min(end, ranges.get(0).getEndKey());
        }
      }
    }
  }
}
