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
import static cn.edu.tsinghua.iginx.sql.key.KeyPlan.*;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.*;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.engine.shared.exception.UncheckedExecutionException;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.sql.IginXSqlVisitor;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.SqlParser.*;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.statement.ShowColumnsStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.UnarySelectStatement;
import cn.edu.tsinghua.iginx.thrift.ColumnRole;
import cn.edu.tsinghua.iginx.utils.DataTypeUtils;
import java.util.*;
import java.util.function.Function;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.TerminalNode;
import org.antlr.v4.runtime.tree.Trees;

/** Slot-bound SELECT. Physical reads use the normal authorized scan and partition alignment. */
public final class KeyQuery extends UnarySelectStatement {
  private final CteClauseContext cte;
  private final QueryClauseContext body;
  private final OrderByClauseContext order;
  private final LimitClauseContext limit;

  @FunctionalInterface
  public interface Scan {
    RowStream open(String path, TagFilter tags) throws PhysicalException;

    default RowStream open(String path, TagFilter tags, long start, long end)
        throws PhysicalException {
      return open(path, tags);
    }

    default RowStream metadata(ShowColumnsStatement statement) throws PhysicalException {
      throw new PhysicalException("Metadata scans are unavailable");
    }

    default void authorize(Collection<String> paths) {}

    /** Live storage streams may each hold a connection for every fragment. */
    default boolean holdsStorageConnections() {
      return false;
    }
  }

  private KeyQuery(
      CteClauseContext cte,
      QueryClauseContext body,
      OrderByClauseContext order,
      LimitClauseContext limit) {
    this.cte = cte;
    this.body = body;
    this.order = order;
    this.limit = limit;
    Set<String> names = new HashSet<>();
    if (cte != null) {
      for (CommonTableExprContext item : cte.commonTableExpr()) {
        registerPaths(item.queryClause(), names);
        names.add(KeyNames.identifier(item.cteName().identifier()));
      }
    }
    registerPaths(body, names);
  }

  private void registerPaths(ParseTree tree, Set<String> names) {
    for (ParseTree node : Trees.findAllRuleNodes(tree, SqlParser.RULE_tableReference)) {
      PathContext path = ((TableReferenceContext) node).path();
      if (path != null && !names.contains(KeyNames.path(path)))
        addFromPath(KeyNames.path(path) + ".*");
    }
  }

  public static KeyQuery compile(SelectStatementContext ctx) {
    return new KeyQuery(ctx.cteClause(), ctx.queryClause(), ctx.orderByClause(), ctx.limitClause());
  }

  /** Logical EXPLAIN uses a schema-only scan. PHYSICAL reports actual materialization counts. */
  public List<String[]> explain(Scan scan) {
    try (Execution execution = new Execution(scan)) {
      execution.trace = new ArrayList<>();
      long start = System.nanoTime();
      Plan plan = bind(execution);
      if (isNeedPhysicalExplain()) {
        int count = run(plan).rows.size();
        execution.trace.add(
            new String[] {
              "Result", "rows=" + count, (System.nanoTime() - start) + "ns", String.valueOf(count)
            });
      }
      return execution.trace;
    }
  }

  public static KeyQuery compile(InsertValuesSpecContext ctx) {
    return new KeyQuery(ctx.cteClause(), ctx.queryClause(), ctx.orderByClause(), ctx.limitClause());
  }

  /** Preserve the existing pushed-down range scan for simple key bounds on ordinary queries. */
  public static boolean requiresBinding(ParseTree node) {
    if (node instanceof TableReferenceContext && ((TableReferenceContext) node).path() != null)
      return false;
    if (node instanceof PredicateContext) {
      PredicateContext p = (PredicateContext) node;
      if (p.KEY() != null
          && p.constant() != null
          && p.constant().INT() != null
          && p.comparisonOperator() != null
          && p.comparisonOperator().getText().matches("=|<=?|>=?")
          && p.constant().getText().length() < 19
          && simpleRange(p)) return false;
      if (p.predicate() != null
          || ((p.inOperator() != null || p.stringLikeOperator() != null)
              && !p.expression().isEmpty())) return true;
    }
    if (node instanceof OrderByClauseContext
        && node.getParent() instanceof SelectStatementContext) {
      SelectStatementContext top = (SelectStatementContext) node.getParent();
      SelectContext s = top.queryClause().select();
      OrderByClauseContext sort = (OrderByClauseContext) node;
      if (sort.KEY() != null
          && sort.orderItem().isEmpty()
          && top.cteClause() == null
          && s != null
          && s.fromClause() != null
          && s.fromClause().tableReference().path() != null
          && s.fromClause().joinPart().isEmpty()
          && s.specialClause() == null
          && s.selectClause().DISTINCT() == null
          && s.selectClause().selectSublist().stream()
              .allMatch(i -> i.expression() != null && i.expression().path() != null)) return false;
    }
    if (node instanceof JoinPartContext && ((JoinPartContext) node).LR_BRACKET() != null)
      return true;
    if (node instanceof TerminalNode) {
      int type = ((TerminalNode) node).getSymbol().getType();
      return type == SqlParser.KEY
          || (type == SqlParser.BACK_QUOTE_STRING_LITERAL_NOT_EMPTY
              && node.getText().equalsIgnoreCase("`key`"));
    }
    for (int i = 0; i < node.getChildCount(); i++)
      if (requiresBinding(node.getChild(i))) return true;
    return false;
  }

  private static boolean simpleRange(PredicateContext ctx) {
    ParseTree p = ctx.getParent();
    while (p instanceof AndExpressionContext || p instanceof OrExpressionContext) p = p.getParent();
    if (!(p instanceof WhereClauseContext) || !(p.getParent() instanceof SelectContext))
      return false;
    SelectContext select = (SelectContext) p.getParent();
    FromClauseContext from = select.fromClause();
    // A plain JOIN has no row key. Even a single bound must use AllKeys.
    if (from == null || !from.joinPart().isEmpty()) return false;
    if (!passesThroughRowKey(from.tableReference())) return false;
    ParseTree parent = select.getParent().getParent();
    return parent instanceof SelectStatementContext
        && ((SelectStatementContext) parent).cteClause() == null;
  }

  // The legacy range filter silently drops rows without a key. Only bypass binding for
  // a physical source or a chain of ordinary projections known to preserve its row key.
  private static boolean passesThroughRowKey(TableReferenceContext source) {
    while (source.subquery() != null) {
      SelectContext inner = source.subquery().queryClause().select();
      if (inner == null
          || inner.fromClause() == null
          || !inner.fromClause().joinPart().isEmpty()
          || inner.specialClause() != null
          || inner.selectClause().DISTINCT() != null
          || inner.selectClause().selectSublist().isEmpty()) return false;
      for (SelectSublistContext item : inner.selectClause().selectSublist()) {
        if (item.asKeyClause() != null
            || item.expression() == null
            || item.expression().path() == null
            || KeyNames.isKey(item.expression().path())) return false;
      }
      source = inner.fromClause().tableReference();
    }
    return source.path() != null;
  }

  public RowStream open(Scan scan) throws PhysicalException {
    if (cte == null && body.select() != null) {
      RowStream stream =
          KeyDetailStream.open(new Execution(scan), scan, body.select(), order, limit);
      if (stream != null) return stream;
    }
    return execute(scan);
  }

  public Table execute(Scan scan) {
    try (Execution execution = new Execution(scan)) {
      return table(run(bind(execution)));
    }
  }

  /** The query is bound, so what fails from here on depends on the data and not on the SQL text. */
  private static Data run(Plan plan) {
    try {
      return plan.run(null);
    } catch (SQLParserException e) {
      throw new UncheckedExecutionException(e.getMessage(), e);
    }
  }

  private Plan bind(Execution execution) {
    if (cte != null) {
      for (CommonTableExprContext item : cte.commonTableExpr()) execution.define(item);
    }
    return execution.query(body, order, limit, null);
  }

  public static List<Object> readDeleteValues(SubqueryContext ctx, Scan scan) {
    try (Execution execution = new Execution(scan)) {
      return deleteValues(ctx, execution.subquery(ctx, null));
    }
  }

  private static List<Object> deleteValues(SubqueryContext ctx, Plan plan) {
    if (ctx.getParent() instanceof PredicateWithSubqueryContext
        && ((PredicateWithSubqueryContext) ctx.getParent()).EXISTS() != null) {
      return run(plan).rows.isEmpty() ? Collections.emptyList() : Collections.singletonList(1L);
    }
    List<Integer> columns = new Data(plan.slots(), Collections.emptyList()).explicitIndices();
    if (columns.size() != 1) throw error("DELETE subquery requires exactly one explicit column.");
    if (!DataTypeUtils.isNumber(plan.slots().get(columns.get(0)).field.getType())) {
      throw error("DELETE key comparisons require a numeric column.");
    }
    List<Object> values = new ArrayList<>();
    for (Object[] row : run(plan).rows) values.add(row[columns.get(0)]);
    return values;
  }

  private static Table table(Data result) {
    List<Field> fields = new ArrayList<>();
    List<ColumnRole> roles = new ArrayList<>();
    for (Slot slot : result.slots) {
      if (slot.hidden) continue;
      roles.add(slot.role);
      if (!slot.key()) fields.add(slot.field);
    }
    int key = result.keyIndex();
    boolean retain = fields.isEmpty();
    for (Object[] row : result.rows) {
      boolean allNull = true;
      for (int i = 0; i < row.length; i++) {
        if (row[i] != null && !result.slots.get(i).key() && !result.slots.get(i).hidden) {
          allNull = false;
          break;
        }
      }
      if (allNull) {
        retain = true;
        break;
      }
    }
    Header header = new Header(key < 0 ? null : Field.KEY, fields, roles, retain);
    List<Row> rows = new ArrayList<>(result.rows.size());
    for (Object[] row : result.rows) {
      checkCancelled();
      Object[] values = new Object[fields.size()];
      int index = 0;
      for (int i = 0; i < row.length; i++) {
        Slot slot = result.slots.get(i);
        if (!slot.key() && !slot.hidden) values[index++] = row[i];
      }
      rows.add(key < 0 ? new Row(header, values) : new Row(header, (Long) row[key], values));
    }
    return new Table(header, rows);
  }

  private static Plan plan(List<Slot> slots, Function<Frame, Data> eval) {
    return new Plan() {
      public List<Slot> slots() {
        return slots;
      }

      public Data run(Frame parent) {
        checkCancelled();
        return eval.apply(parent);
      }
    };
  }

  private static Plan fixed(Data input) {
    return plan(input.slots, parent -> input);
  }

  static List<Slot> scanSlots(String path, String source, Header header) {
    List<Slot> slots = new ArrayList<>();
    slots.add(new Slot(source, "key", Field.KEY, ROW_KEY, false, false));
    for (Field field : header.getFields()) {
      String name = field.getName();
      if (name.startsWith(path + ".")) name = name.substring(path.length() + 1);
      Field display =
          source.equals(path)
              ? field
              : new Field(source + "." + name, field.getType(), field.getTags());
      slots.add(new Slot(source, name, display, VALUE, false, true));
    }
    return slots;
  }

  static final class Execution implements AutoCloseable {
    final IginXSqlVisitor visitor = new IginXSqlVisitor();
    private final Scan scan;
    private final Map<String, Plan> definitions = new LinkedHashMap<>();
    private final Set<RowStream> cursors = Collections.newSetFromMap(new IdentityHashMap<>());
    private Plan pendingScan;
    private List<String[]> trace;

    private void explainSlots(String stage, List<Slot> slots) {
      if (trace == null) return;
      StringJoiner labels = new StringJoiner(", ");
      for (int i = 0; i < slots.size(); i++) {
        Slot s = slots.get(i);
        String role =
            s.key()
                ? "CurrentKey"
                : s.role == SOURCE_KEY
                    ? "SourceKey(" + s.source + ")"
                    : "Column(" + KeyNames.argument(s) + ")";
        labels.add(role + "#" + i + (s.hidden ? " hidden" : ""));
      }
      trace.add(new String[] {stage, labels.toString()});
    }

    Execution(Scan scan) {
      this.scan = scan;
    }

    @Override
    public void close() {
      UncheckedExecutionException failure = null;
      for (RowStream stream : cursors) {
        try {
          stream.close();
        } catch (Exception e) {
          if (failure == null)
            failure =
                new UncheckedExecutionException("Cannot close SQL scan: " + e.getMessage(), e);
          else failure.addSuppressed(e);
        }
      }
      cursors.clear();
      if (failure != null) throw failure;
    }

    void define(CommonTableExprContext ctx) {
      String name = KeyNames.identifier(ctx.cteName().identifier());
      if (definitions.containsKey(name))
        throw error("The CTE '" + name + "' is defined more than once.");
      Plan p = query(ctx.queryClause(), ctx.orderByClause(), ctx.limitClause(), null);
      if (ctx.columnsList() != null) {
        List<CteColumnContext> columns = ctx.columnsList().cteColumn();
        List<Slot> slots = new ArrayList<>();
        int i = 0;
        for (Slot s : p.slots()) {
          if (!s.explicit || s.hidden) slots.add(s);
          else {
            if (i >= columns.size()) throw error("CTE column count mismatch.");
            String label = KeyNames.identifier(columns.get(i++).identifier());
            slots.add(
                new Slot(
                    null,
                    label,
                    new Field(label, s.field.getType(), s.field.getTags()),
                    VALUE,
                    false,
                    true));
          }
        }
        if (i != columns.size()) throw error("CTE column count mismatch.");
        p = relabel(p, slots);
      }
      definitions.put(name, p);
    }

    private Plan relabel(Plan input, List<Slot> slots) {
      return plan(slots, parent -> new Data(slots, input.run(parent).rows));
    }

    Plan subquery(SubqueryContext ctx, KeyScope outer) {
      int captures = outer == null ? 0 : outer.captures();
      Plan child = query(ctx.queryClause(), ctx.orderByClause(), ctx.limitClause(), outer);
      if (outer != null && outer.captures() != captures) {
        explainSlots("ParameterizedApply", child.slots());
        return child;
      }
      for (ParseTree fn : Trees.findAllRuleNodes(ctx, SqlParser.RULE_functionName)) {
        if (!KeyFunctions.isAggregate(fn.getText())) {
          explainSlots("Apply", child.slots());
          return child;
        }
      }
      explainSlots("BuildOnce", child.slots());
      return new Plan() {
        private Data cached;

        public List<Slot> slots() {
          return child.slots();
        }

        public Data run(Frame parent) {
          if (cached == null) cached = child.run(parent);
          return cached;
        }
      };
    }

    Plan query(
        QueryClauseContext ctx,
        OrderByClauseContext order,
        LimitClauseContext limit,
        KeyScope outer) {
      if (ctx.select() != null) return select(ctx.select(), order, limit, outer);
      Plan child =
          ctx.inBracketQuery != null
              ? query(ctx.inBracketQuery, ctx.orderByClause(), ctx.limitClause(), outer)
              : KeyRelations.combine(
                  query(ctx.leftQuery, null, null, outer),
                  query(ctx.rightQuery, null, null, outer),
                  ctx);
      if (order == null && limit == null) return child;
      KeyScope scope = new KeyScope(this, outer, child.slots());
      return plan(
          child.slots(),
          parent -> KeyProjection.tail(child.run(parent), scope, parent, order, limit));
    }

    private Plan select(
        SelectContext ctx, OrderByClauseContext order, LimitClauseContext limit, KeyScope outer) {
      TagFilter tags = ctx.withClause() == null ? null : visitor.parseWithClause(ctx.withClause());
      FromClauseContext from = ctx.fromClause();
      Plan input =
          from == null
              ? fixed(new Data(Collections.emptyList(), Collections.singletonList(new Object[0])))
              : from(from, tags, outer, ctx.whereClause());
      KeyScope scope = new KeyScope(this, outer, input.slots(), from);
      explainSlots("KeyDomain", input.slots());
      OrExpressionContext filter =
          ctx.whereClause() == null ? null : ctx.whereClause().orExpression();
      int[] origins = input.sourceKeys();
      Expr where = filter == null ? null : scope.where(filter, origins);
      if (trace != null && where != null) {
        if (origins.length > 1 && KeyPredicates.localKey(filter)) {
          StringJoiner sources = new StringJoiner(", ");
          for (int index : origins) {
            Slot slot = input.slots().get(index);
            sources.add((slot.source == null ? "input" : slot.source) + "#" + index);
          }
          trace.add(new String[] {"AllKeys", sources.toString()});
        }
        trace.add(new String[] {"Residual", KeyNames.expression(filter)});
      }
      if (where != null && where.aggregate) throw error("Aggregates are not allowed in WHERE.");
      Plan mapping =
          KeyMapping.bind(
              input, scope, ctx, where, order, limit, slots -> new KeyScope(this, outer, slots));
      if (mapping != null) return mapping;
      KeyGroups groups = new KeyGroups(scope, input.slots(), ctx);
      // Sources aligned by a comma read like one path: a projection skips keys without values.
      boolean relation =
          from != null
              && !CommaSources.alignedByKey(ctx)
              && (!from.joinPart().isEmpty()
                  || from.tableReference().path() == null
                  || definitions.containsKey(KeyNames.path(from.tableReference().path())));
      List<Integer> dynamic =
          ctx.selectClause().VALUE2META() == null ? null : metadataProjection(ctx, input.slots());
      KeyProjection projection =
          new KeyProjection(
              input.slots(),
              scope,
              ctx.selectClause(),
              relation,
              groups.grouped(),
              groups.window(),
              groups.groupByKey(),
              dynamic);
      scope.aliases(projection.aliases(), true);
      Expr having =
          ctx.specialClause() == null || ctx.specialClause().havingClause() == null
              ? null
              : scope.condition(ctx.specialClause().havingClause().orExpression());
      scope.aliases(projection.aliases(), false);
      if (trace != null) {
        if (groups.window() || groups.grouped() || projection.aggregated())
          trace.add(
              new String[] {groups.window() ? "Window" : "Group", ctx.selectClause().getText()});
        explainSlots("OrderedProjection", projection.slots());
        if (order != null) trace.add(new String[] {"Sort", KeyNames.expression(order)});
        if (limit != null) trace.add(new String[] {"Limit", limit.getText()});
        for (SelectSublistContext item : ctx.selectClause().selectSublist())
          if (item.asKeyClause() != null)
            trace.add(new String[] {"AsKey", KeyNames.expression(item)});
      }
      return plan(
          projection.slots(),
          parent -> {
            if (projection.noMatchingColumns()) {
              return projection.project(Collections.emptyList(), order, limit);
            }
            List<Frame> filtered = new ArrayList<>();
            for (Object[] row : input.run(parent).rows) {
              checkCancelled();
              Frame sample = new Frame(row, parent);
              if (where == null || Boolean.TRUE.equals(where.get(sample))) filtered.add(sample);
            }
            List<Frame> frames = groups.apply(filtered, parent, projection.aggregated());
            if (having != null) frames.removeIf(frame -> !Boolean.TRUE.equals(having.get(frame)));
            return projection.project(frames, order, limit);
          });
    }

    /** Values are metadata paths, never re-parsed as SQL expressions. */
    private List<Integer> metadataProjection(SelectContext select, List<Slot> input) {
      SelectClauseContext ctx = select.selectClause();
      Data names = query(ctx.queryClause(), ctx.orderByClause(), ctx.limitClause(), null).run(null);
      List<Integer> explicit = names.explicitIndices();
      Set<String> paths = new LinkedHashSet<>();
      FromClauseContext from = select.fromClause();
      String prefix =
          from != null && from.joinPart().isEmpty() && from.tableReference().path() != null
              ? KeyNames.path(from.tableReference().path()) + "."
              : "";
      for (Object[] row : names.rows) {
        checkCancelled();
        for (int i : explicit) {
          if (row[i] == null) continue;
          String path = new Value(row[i]).getAsString();
          if (!path.isEmpty()) paths.add(prefix + path);
        }
      }
      scan.authorize(paths);
      Set<Integer> selected = new LinkedHashSet<>();
      for (String path : paths) {
        for (int i = 0; i < input.size(); i++) {
          Slot slot = input.get(i);
          if (slot.role == VALUE
              && !slot.hidden
              && cn.edu.tsinghua.iginx.utils.StringUtils.match(slot.field.getName(), path))
            selected.add(i);
        }
      }
      return new ArrayList<>(selected);
    }

    private Plan from(
        FromClauseContext ctx, TagFilter tags, KeyScope outer, WhereClauseContext where) {
      // Only direct conjunctive bounds on a product or on sources aligned by a comma are
      // necessary on each input. Never split OR, filter a nullable side or push across USING.
      KeyDetailStream.Bounds bounds = new KeyDetailStream.Bounds();
      if (where != null
          && !ctx.joinPart().isEmpty()
          && ctx.joinPart().stream()
              .allMatch(
                  part ->
                      part.USING() == null
                          && (part.join() == null
                              || (part.join().LEFT() == null
                                  && part.join().RIGHT() == null
                                  && part.join().FULL() == null)))) {
        bounds.restrict(where.orExpression());
      }
      Plan result = restrict(source(ctx.tableReference(), tags), bounds);
      boolean commaByKey = CommaSources.alignedByKey((SelectContext) ctx.getParent());
      for (JoinPartContext join : ctx.joinPart()) {
        result =
            KeyRelations.join(
                result,
                restrict(source(join.tableReference(), tags), bounds),
                join,
                commaByKey,
                slots -> new KeyScope(this, outer, slots));
      }
      return result;
    }

    private Plan restrict(Plan input, KeyDetailStream.Bounds bounds) {
      if (!bounds.narrowed()) return input;
      int key = input.sourceKeys()[0];
      if (key < 0) return input;
      return plan(
          input.slots(),
          parent -> {
            List<Object[]> rows = new ArrayList<>();
            for (Object[] row : input.run(parent).rows) {
              checkCancelled();
              long value = (Long) row[key];
              if (value >= bounds.start && value < bounds.end) rows.add(row);
            }
            return new Data(input.slots(), rows);
          });
    }

    private Plan source(TableReferenceContext ctx, TagFilter tags) {
      String alias =
          ctx.asClause() == null ? null : KeyNames.identifier(ctx.asClause().identifier());
      Plan child;
      if (ctx.path() != null) {
        String path = KeyNames.path(ctx.path());
        if (alias == null) alias = path;
        child = definitions.get(path);
        if (child == null) return scan(path, alias, tags);
      } else if (ctx.subquery() != null) child = subquery(ctx.subquery(), null);
      else child = metadata(ctx.showColumnsOptions());
      // Anonymous projections retain the qualifiers of exported columns. Renamed columns
      // already have no source, and an explicit table alias still replaces the qualifier.
      if (alias == null) return child;
      List<Slot> slots = new ArrayList<>();
      for (Slot s : child.slots()) {
        String name = s.name;
        Field field =
            s.key() ? s.field : new Field(alias + "." + name, s.field.getType(), s.field.getTags());
        slots.add(new Slot(alias, name, field, s.role, s.hidden, s.explicit));
      }
      return relabel(child, slots);
    }

    private void finishPendingScan() {
      if (pendingScan != null) {
        pendingScan.run(null);
        pendingScan = null;
      }
    }

    private Plan metadata(ShowColumnsOptionsContext ctx) {
      finishPendingScan();
      List<Slot> slots = new ArrayList<>();
      List<Object[]> rows = new ArrayList<>();
      try (RowStream stream = scan.metadata(visitor.parseShowColumnsOptions(ctx))) {
        for (Field field : stream.getHeader().getFields()) {
          slots.add(new Slot(null, field.getName(), field, VALUE, false, true));
        }
        while (stream.hasNext()) {
          checkCancelled();
          rows.add(stream.next().getValues().clone());
        }
      } catch (PhysicalException e) {
        throw new UncheckedExecutionException("Cannot read column metadata: " + e.getMessage(), e);
      }
      return fixed(new Data(slots, rows));
    }

    private Plan scan(String path, String source, TagFilter tags) {
      try {
        // The materializing plan caches inputs anyway. Finish the preceding physical scan
        // before requesting another one: a multi-fragment JOIN can exhaust a small pool
        // during binding. Single-source detail queries still stream via KeyDetailStream.
        finishPendingScan();
        RowStream stream = scan.open(path, tags);
        cursors.add(stream);
        Header header = stream.getHeader();
        List<Slot> slots = scanSlots(path, source, header);
        Plan plan =
            new Plan() {
              private Data cached;

              public List<Slot> slots() {
                return slots;
              }

              public Data run(Frame parent) {
                if (cached != null) return cached;
                List<Object[]> rows = new ArrayList<>();
                cursors.remove(stream);
                try (RowStream input = stream) {
                  while (input.hasNext()) {
                    checkCancelled();
                    Row row = input.next();
                    if (!header.hasKey()
                        || row.getKey() == Row.NON_EXISTED_KEY
                        || row.getKey() == Long.MAX_VALUE) throw KeyPlan.missingKey(path);
                    Object[] values = new Object[slots.size()];
                    values[0] = row.getKey();
                    System.arraycopy(row.getValues(), 0, values, 1, values.length - 1);
                    rows.add(values);
                  }
                } catch (PhysicalException e) {
                  throw new UncheckedExecutionException(
                      "Cannot read " + path + ": " + e.getMessage(), e);
                }
                cached = new Data(slots, rows);
                return cached;
              }
            };
        if (scan.holdsStorageConnections()) pendingScan = plan;
        return plan;
      } catch (PhysicalException e) {
        throw new UncheckedExecutionException("Cannot read " + path + ": " + e.getMessage(), e);
      }
    }
  }
}
