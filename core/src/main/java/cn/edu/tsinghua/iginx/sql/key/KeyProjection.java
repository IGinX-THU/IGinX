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
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.ROW_KEY;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.SOURCE_KEY;
import static cn.edu.tsinghua.iginx.thrift.ColumnRole.VALUE;

import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.sql.IginXSqlVisitor;
import cn.edu.tsinghua.iginx.sql.SqlParser.ExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.FromClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.FunctionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.LimitClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.OrderByClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.OrderItemContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.PathContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SelectClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SelectContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SelectStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SelectSublistContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SequenceContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SubqueryContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.TableReferenceContext;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Binder;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Data;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Expr;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Frame;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Plan;
import cn.edu.tsinghua.iginx.sql.key.KeyPlan.Slot;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.antlr.v4.runtime.tree.ParseTree;

/** The SELECT list is positional. Names are only used to bind references, never to copy rows. */
final class KeyProjection {
  private static final int MAX_KEYS_PER_PARTITION = 1 << 18;

  private final List<Slot> input;
  private final KeyScope binder;
  private final boolean grouped;
  private final boolean window;
  private final boolean groupByKey;
  private final boolean distinct;
  private final boolean tagged;
  private final boolean multiSource;
  private final boolean anonymousProduct;
  private final boolean prune;
  private final boolean noMatchingColumns;
  private final List<Slot> slots = new ArrayList<>();
  private final List<Expr> expressions = new ArrayList<>();
  private final Map<Expr, Sequence> sequences = new IdentityHashMap<>();
  private final Map<Expr, Expansion> expansions = new IdentityHashMap<>();
  private final Aliases aliases = new Aliases();
  private final OrderByClauseContext boundOrder;
  private final List<Sort> boundSorts;
  private boolean aggregated;
  private boolean projectsKey;
  private int replacement = -1;

  KeyProjection(
      List<Slot> input,
      KeyScope binder,
      SelectClauseContext ctx,
      boolean joined,
      boolean grouped,
      boolean window,
      boolean groupByKey) {
    this(input, binder, ctx, joined, grouped, window, groupByKey, null);
  }

  KeyProjection(
      List<Slot> input,
      KeyScope binder,
      SelectClauseContext ctx,
      boolean joined,
      boolean grouped,
      boolean window,
      boolean groupByKey,
      List<Integer> metadataColumns) {
    this.input = input;
    this.binder = binder;
    this.grouped = grouped || groupByKey;
    this.window = window;
    this.groupByKey = groupByKey;
    distinct = ctx.DISTINCT() != null;
    tagged = input.stream().anyMatch(s -> !s.field.getTags().isEmpty());
    SelectContext select =
        ctx.getParent() instanceof SelectContext ? (SelectContext) ctx.getParent() : null;
    FromClauseContext from = select == null ? null : select.fromClause();
    multiSource = from != null && !from.joinPart().isEmpty();
    anonymousProduct =
        multiSource
            && !CommaSources.alignedByKey(select)
            && anonymous(from.tableReference())
            && from.joinPart().stream()
                .allMatch(j -> j.join() == null && anonymous(j.tableReference()));
    boolean replacing = IginXSqlVisitor.hasKeyReplacement(ctx);
    // Legacy physical projections return only matched fields. Never shrink a subquery's
    // explicit width (in particular, the input to a DELETE ... NOT IN).
    boolean allowMissing =
        !joined
            && !replacing
            && !distinct
            && !this.grouped
            && !window
            && metadataColumns == null
            && from != null
            && from.tableReference().path() != null
            && from.joinPart().isEmpty()
            && select.getParent().getParent() instanceof SelectStatementContext
            && ((SelectStatementContext) select.getParent().getParent()).cteClause() == null
            && ctx.selectSublist().stream().allMatch(KeyProjection::plainColumn);
    boolean omitted = false;
    for (SelectSublistContext item : ctx.selectSublist()) {
      if (allowMissing && missingColumn(item)) {
        omitted = true;
        continue;
      }
      bind(item, replacing);
    }
    if (metadataColumns != null) {
      for (int i : metadataColumns) {
        Slot slot = input.get(i);
        insert(
            slots.size(),
            slot,
            new Expr(
                slot.field.getName(),
                slot.field.getType(),
                false,
                false,
                i,
                frame -> frame.row[i]));
      }
    }

    // A display-only KEY never counts as a non-null value in a sparse projection.
    boolean simple = !joined && !this.grouped && !window && !aggregated;
    boolean hasValue = false;
    for (int i = 0; i < expressions.size(); i++) {
      Expr expr = expressions.get(i);
      checkStage(expr);
      simple &= expr.direct >= 0;
      hasValue |= slots.get(i).role == VALUE;
    }
    // SELECT missing FROM a has a key-only header but no rows, unlike SELECT KEY FROM a.
    noMatchingColumns = omitted && !hasValue;
    // A replacement candidate must survive until validation, even when it is NULL.
    prune =
        omitted
            || (metadataColumns != null && metadataColumns.isEmpty())
            || (simple && hasValue && (replacement < 0 || isKey(expressions.get(replacement))));

    boolean detailKey =
        !this.grouped && !aggregated && input.stream().anyMatch(s -> !s.hidden && s.key());
    if (!distinct && !projectsKey && replacement < 0 && (window || detailKey)) {
      Expr key = currentKey(binder.key());
      insert(0, keySlot(key, false), key);
    }
    if (window) {
      // Keep a leading (explicit or implicit) key ahead of the automatic ordinary fields.
      int index = !slots.isEmpty() && slots.get(0).key() ? 1 : 0;
      boundary(index, WINDOW_START_COL, true);
      boundary(index + 1, WINDOW_END_COL, false);
    }

    // A reference used only for sorting still captures the enclosing scope. Bind it before
    // leaving that scope's current stage, including when this SELECT is an aggregate argument.
    boundOrder = select != null ? KeyGroups.orderOf(select) : null;
    if (boundOrder != null) {
      binder.aliases(aliases(), false);
    }
    boundSorts = prepareOrder(boundOrder);
  }

  private static boolean plainColumn(SelectSublistContext item) {
    if (item.asClause() != null || item.asKeyClause() != null) return false;
    if (item.KEY() != null) return true;
    ExpressionContext expression = unwrap(item.expression());
    PathContext path = expression == null ? null : expression.path();
    return path != null && path.nodeName().stream().noneMatch(node -> node.STAR() != null);
  }

  private boolean missingColumn(SelectSublistContext item) {
    if (item.KEY() != null) return false;
    PathContext path = unwrap(item.expression()).path();
    if (KeyNames.isKey(path)) return false;
    String relative = KeyNames.path(path);
    return input.stream().noneMatch(s -> s.role == VALUE && !s.hidden && s.name.equals(relative));
  }

  boolean noMatchingColumns() {
    return noMatchingColumns;
  }

  private static boolean anonymous(TableReferenceContext table) {
    return table.subquery() != null && table.asClause() == null;
  }

  List<Slot> slots() {
    return Collections.unmodifiableList(slots);
  }

  boolean aggregated() {
    return aggregated;
  }

  Map<String, Expr> aliases() {
    return Collections.unmodifiableMap(aliases);
  }

  private void insert(int index, Slot slot, Expr expr) {
    slots.add(index, slot);
    expressions.add(index, expr);
    if (replacement >= index) {
      replacement++;
    }
    aggregated |= expr.aggregate;
    if (slot.role == VALUE) {
      aliases.register(slot.name, expr);
    }
  }

  private Slot keySlot(Expr expr, boolean explicit) {
    // A later ordinary join needs the origin of a pass-through key for its source-key label.
    String source = !window && isKey(expr) ? input.get(expr.direct).source : null;
    return new Slot(source, Field.KEY.getName(), Field.KEY, ROW_KEY, false, explicit);
  }

  private void boundary(int index, String name, boolean start) {
    Expr expr =
        new Expr(name, DataType.LONG, false, false, -1, f -> start ? f.windowStart : f.windowEnd);
    insert(index, new Slot(null, name, new Field(name, expr.type), VALUE, false, false), expr);
  }

  private boolean isKey(Expr expr) {
    return expr.direct >= 0 && input.get(expr.direct).key();
  }

  private Expr currentKey(Expr expr) {
    return window
        ? new Expr(expr.name, DataType.LONG, false, true, expr.direct, f -> f.windowStart)
        : expr;
  }

  private void checkStage(Expr expr) {
    if (expr.aggregate) {
      return;
    }
    if (window && expr.direct >= 0 && !isKey(expr)) {
      throw error("OVER WINDOW requires an aggregate for " + expr.name);
    }
    if (!window && !groupByKey && (grouped || aggregated) && isKey(expr)) {
      throw error("KEY must be grouped or aggregated.");
    }
    // usesKey also covers inner queries for predicate NULL semantics. KeyGroups checks the
    // actual local references and captures; a child reading its own KEY needs no outer group.
    if (aggregated && !grouped && !window && expr.direct >= 0) {
      throw error("GROUP BY does not include the expression " + expr.name);
    }
  }

  private void bind(SelectSublistContext item, boolean replacing) {
    String alias =
        item.asClause() == null ? null : KeyNames.identifier(item.asClause().identifier());
    boolean asKey = item.asKeyClause() != null;
    ExpressionContext ctx = unwrap(item.expression());
    if (ctx != null && ctx.subquery() != null && alias == null && !asKey) {
      expandSubquery(binder.subquery(ctx.subquery()));
      return;
    }
    List<Expr> bound;
    if (item.KEY() != null) {
      bound = Collections.singletonList(binder.key());
    } else if (item.sequence() != null) {
      Sequence sequence = new Sequence(binder, item.sequence());
      Expr expr =
          new Expr(
              item.sequence().getText(),
              DataType.LONG,
              false,
              false,
              -1,
              f -> {
                throw error("sequence() is available only after pagination.");
              });
      sequences.put(expr, sequence);
      bound = Collections.singletonList(expr);
    } else {
      bound = expand(ctx);
    }
    if ((asKey || alias != null) && bound.size() != 1) {
      throw error("Expected one column for '" + item.getText() + "'.");
    }
    for (Expr expr : bound) {
      Slot source = expr.direct < 0 ? null : input.get(expr.direct);
      boolean key = isKey(expr);
      if (key) {
        projectsKey = true;
        expr = currentKey(expr);
      }
      Slot slot;
      if (asKey || (key && alias == null && !replacing)) {
        slot = keySlot(expr, true);
      } else if (alias != null || source == null) {
        String name = alias == null ? KeyExpressions.label(item.expression(), expr) : alias;
        // A standalone NULL has no inferred type, but a materialized Field must have one.
        DataType type = expr.type == null ? DataType.LONG : expr.type;
        String label = alias == null ? name : aliasLabel(alias, source);
        Field field =
            source == null
                ? new Field(label, type)
                : new Field(label, type, source.field.getTags());
        slot = new Slot(null, name, field, VALUE, false, true);
      } else if (key) {
        slot = new Slot(source.source, Field.KEY.getName(), Field.KEY, SOURCE_KEY, false, true);
      } else {
        // A derived JOIN exports the full ordinary path, even if only one side was selected.
        slot =
            new Slot(
                multiSource ? null : source.source,
                multiSource ? source.field.getName() : source.name,
                source.field,
                source.role,
                false,
                true);
      }
      insert(slots.size(), slot, expr);
      if (asKey) {
        replacement = slots.size() - 1;
      }
    }
  }

  /**
   * An ordinary column aliased `key` is shown with its source, e.g. n.key: a bare key is a row key.
   */
  private String aliasLabel(String alias, Slot column) {
    if (!alias.equalsIgnoreCase(Field.KEY.getName())) return alias;
    Set<String> sources = new HashSet<>();
    if (column != null) {
      sources.add(column.source);
    } else {
      input.forEach(slot -> sources.add(slot.source));
    }
    String source = sources.size() == 1 ? sources.iterator().next() : null;
    return source == null ? alias : source + "." + alias;
  }

  private static ExpressionContext unwrap(ExpressionContext ctx) {
    while (ctx != null && ctx.inBracketExpr != null) {
      ctx = ctx.inBracketExpr;
    }
    return ctx;
  }

  private List<Expr> expand(ExpressionContext ctx) {
    FunctionContext fn = ctx.function();
    ExpressionContext arg =
        fn != null && fn.expression().size() == 1 ? unwrap(fn.expression(0)) : ctx;
    PathContext path = arg.path();
    if (path != null && !KeyNames.isKey(path)) {
      List<Expr> fields = expandPath(path, fn != null);
      if (fields != null) {
        if (fn != null) {
          fields.replaceAll(e -> KeyFunctions.bind(binder, fn, Collections.singletonList(e)));
        }
        return fields;
      }
    }
    return Collections.singletonList(binder.expr(ctx));
  }

  /** Expand wildcards and distinct tags; leave other scalar expressions to the normal binder. */
  private List<Expr> expandPath(PathContext path, boolean function) {
    boolean star = path.nodeName().stream().anyMatch(n -> n.STAR() != null);
    if (!star && !tagged) {
      return null;
    }
    boolean all = star && !function && path.nodeName().size() == 1;
    if (all
        && input.stream().anyMatch(s -> s.key() && !s.hidden)
        && input.stream().noneMatch(s -> s.role == VALUE && !s.hidden)) {
      return Collections.emptyList();
    }
    // Keep wildcard and tagged projection on the same path resolution as scalar expressions.
    List<Expr> fields = binder.expand(path);
    if (!star && fields.size() > 1) {
      // Only distinct tag instances of one path expand. Same-name slots stay ambiguous.
      Set<Map<String, String>> tags = new HashSet<>();
      String origin = null;
      for (Expr field : fields) {
        if (field.direct < 0) return null;
        Slot slot = input.get(field.direct);
        if ((!tags.isEmpty() && !Objects.equals(origin, slot.source))
            || !tags.add(slot.field.getTags())) {
          return null;
        }
        origin = slot.source;
      }
    }
    if (anonymousProduct && all) {
      // Legacy wildcard order is by full label, stable for duplicate exports.
      fields.sort(Comparator.comparing(e -> input.get(e.direct).field.getFullName()));
    }
    return fields;
  }

  /** One evaluation for every group of adjacent columns contributed by one SELECT subquery. */
  private static final class Expansion {
    final Plan plan;
    final List<Integer> indices = new ArrayList<>();

    Expansion(Plan plan) {
      this.plan = plan;
      for (int i = 0; i < plan.slots().size(); i++) {
        Slot slot = plan.slots().get(i);
        if (slot.explicit && !slot.hidden) {
          indices.add(i);
        }
      }
      if (indices.isEmpty()) {
        throw error("The subquery has no explicit columns.");
      }
    }

    Object[] single(Frame frame) {
      List<Object[]> rows = plan.run(frame).rows;
      if (rows.size() > 1) {
        throw error("The scalar subquery returned more than one row.");
      }
      return rows.isEmpty() ? null : rows.get(0);
    }
  }

  private void expandSubquery(Plan plan) {
    Expansion expansion = new Expansion(plan);
    for (int index : expansion.indices) {
      Slot inner = plan.slots().get(index);
      Field field = inner.key() ? new Field("key_value", DataType.LONG) : inner.field;
      String name = inner.key() ? field.getName() : inner.name;
      Expr expr =
          new Expr(
              field.getName(),
              field.getType(),
              false,
              false,
              -1,
              f -> {
                Object[] row = expansion.single(f);
                return row == null ? null : row[index];
              });
      if (index == expansion.indices.get(0)) {
        expansions.put(expr, expansion);
      }
      insert(slots.size(), new Slot(null, name, field, VALUE, false, true), expr);
    }
  }

  private static boolean sameSlot(Expr a, Expr b) {
    return a == b || (a.direct >= 0 && a.direct == b.direct);
  }

  /** Duplicate labels are legal until referenced. Repeating the same input is not ambiguous. */
  private final class Aliases extends HashMap<String, Expr> {
    void register(String name, Expr expr) {
      if (!containsKey(name)) {
        put(name, expr);
      } else if (super.get(name) == null || !sameSlot(super.get(name), expr)) {
        put(name, null);
      }
    }

    @Override
    public Expr get(Object name) {
      Expr expr = super.get(name);
      if (expr == null && containsKey(name)) {
        throw KeyPlan.ambiguousColumn(name.toString());
      }
      if (sequences.containsKey(expr)) {
        throw error("sequence() is available only after pagination.");
      }
      return expr;
    }

    @Override
    public Expr getOrDefault(Object name, Expr fallback) {
      return containsKey(name) ? get(name) : fallback;
    }
  }

  Object[] evaluate(Frame frame) {
    Object[] values = new Object[slots.size()];
    int i = 0;
    while (i < values.length) {
      Expr expr = expressions.get(i);
      Expansion expansion = expansions.get(expr);
      if (expansion != null) {
        Object[] row = expansion.single(frame);
        for (int index : expansion.indices) {
          values[i++] = row == null ? null : row[index];
        }
      } else {
        if (!sequences.containsKey(expr)) {
          values[i] = expr.get(frame);
        }
        i++;
      }
    }
    if (prune) {
      for (int j = 0; j < slots.size(); j++) {
        if (slots.get(j).role == VALUE && values[j] != null) {
          return values;
        }
      }
      return null;
    }
    return values;
  }

  private List<Object> tuple(Object[] values) {
    List<Object> tuple = new ArrayList<>();
    for (int i = 0; i < values.length; i++) {
      if (slots.get(i).explicit && !sequences.containsKey(expressions.get(i))) {
        tuple.add(values[i] == null ? null : KeyExpressions.normalize(values[i]));
      }
    }
    return tuple;
  }

  private int projectedIndex(Expr expr) {
    for (int i = 0; i < expressions.size(); i++) {
      if ((!distinct || slots.get(i).explicit) && sameSlot(expr, expressions.get(i))) {
        return i;
      }
    }
    return -1;
  }

  // After DISTINCT a sort may still compute a value from retained slots, e.g. KEY % 3.
  private boolean retained(ParseTree tree) {
    if (tree instanceof PathContext) {
      return projectedIndex(binder.path((PathContext) tree)) >= 0;
    }
    if (tree instanceof SubqueryContext) {
      return false;
    }
    for (int i = 0; i < tree.getChildCount(); i++) {
      if (!retained(tree.getChild(i))) {
        return false;
      }
    }
    return true;
  }

  private List<Sort> prepareOrder(OrderByClauseContext order) {
    List<Sort> sorts = bindOrder(binder, order);
    for (Sort sort : sorts) {
      checkStage(sort.expr);
      sort.projected = projectedIndex(sort.expr);
      if (distinct
          && sort.projected < 0
          && (sort.expression == null || sort.expr.aggregate || !retained(sort.expression))) {
        throw error(
            "The ORDER BY expression '" + sort.expr.name + "' must appear in SELECT DISTINCT.");
      }
      if (window && isKey(sort.expr)) {
        sort.expr = currentKey(sort.expr);
      }
    }
    return sorts;
  }

  Data project(List<Frame> frames, OrderByClauseContext order, LimitClauseContext limit) {
    List<Sort> sorts = order == boundOrder ? boundSorts : prepareOrder(order);
    Set<List<Object>> seen = distinct ? new HashSet<>() : null;
    List<Candidate> candidates = new ArrayList<>();
    for (Frame frame : frames) {
      checkCancelled();
      Object[] values = evaluate(frame);
      if (values != null && (!distinct || seen.add(tuple(values)))) {
        candidates.add(new Candidate(values, frame, sorts));
      }
    }
    List<Object[]> rows = page(candidates, sorts, limit);
    for (int i = 0; i < expressions.size(); i++) {
      Sequence sequence = sequences.get(expressions.get(i));
      if (sequence != null) {
        sequence.fill(rows, i);
      }
    }
    if (replacement >= 0) {
      for (Object[] row : rows) {
        checkCancelled();
        row[replacement] = toKey(row[replacement]);
      }
      verifyKeys(rows, new HashSet<>(), 0L, 0L);
    }
    return new Data(slots(), rows);
  }

  /**
   * Data already stores the entire SQL page in input order. Replay it for large key partitions
   * instead of retaining an unbounded second copy of the keys or reordering the result.
   */
  private void verifyKeys(List<Object[]> rows, Set<Long> keys, long mask, long prefix) {
    keys.clear();
    long first = 0;
    for (Object[] row : rows) {
      checkCancelled();
      Long key = (Long) row[replacement];
      if ((key & mask) != prefix) {
        continue;
      }
      if (keys.isEmpty()) {
        first = key;
      }
      if (!keys.add(key)) {
        throw error("duplicated key found: " + key);
      }
      if (keys.size() > MAX_KEYS_PER_PARTITION) {
        // Split on a differing bit: both partitions are nonempty, depth is at most 64.
        long bit = Long.lowestOneBit(first ^ key);
        verifyKeys(rows, keys, mask | bit, prefix);
        verifyKeys(rows, keys, mask | bit, prefix | bit);
        return;
      }
    }
  }

  static Data tail(
      Data input,
      Binder binder,
      Frame parent,
      OrderByClauseContext order,
      LimitClauseContext limit) {
    if (order == null && limit == null) {
      return input;
    }
    List<Sort> sorts = bindOrder(binder, order);
    List<Candidate> candidates = new ArrayList<>(input.rows.size());
    for (Object[] row : input.rows) {
      checkCancelled();
      candidates.add(new Candidate(row, new Frame(row, parent), sorts));
    }
    return new Data(input.slots, page(candidates, sorts, limit));
  }

  private static final class Sort {
    Expr expr;
    final ExpressionContext expression;
    final boolean descending;
    int projected = -1;

    Sort(Expr expr, ExpressionContext expression, boolean descending) {
      this.expr = expr;
      this.expression = expression;
      this.descending = descending;
    }
  }

  private static List<Sort> bindOrder(Binder binder, OrderByClauseContext order) {
    List<Sort> sorts = new ArrayList<>();
    if (order != null) {
      if (order.KEY() != null) {
        sorts.add(new Sort(binder.key(), null, order.DESC() != null));
      }
      for (OrderItemContext item : order.orderItem()) {
        Expr expr = item.path() != null ? binder.path(item.path()) : binder.expr(item.expression());
        sorts.add(new Sort(expr, item.expression(), item.DESC() != null));
      }
    }
    return sorts;
  }

  private static final class Candidate {
    private static final Object[] NO_SORT_KEYS = new Object[0];
    final Object[] values;
    final Object[] sortKeys;

    Candidate(Object[] values, Frame frame, List<Sort> sorts) {
      this.values = values;
      sortKeys = sorts.isEmpty() ? NO_SORT_KEYS : new Object[sorts.size()];
      for (int i = 0; i < sorts.size(); i++) {
        Sort sort = sorts.get(i);
        sortKeys[i] = sort.projected < 0 ? sort.expr.get(frame) : values[sort.projected];
      }
    }
  }

  private static int compare(Object a, Object b) {
    if (a == b) {
      return 0;
    }
    if (a == null || b == null) {
      return a == null ? 1 : -1;
    }
    return a instanceof Long && b instanceof Long
        ? Long.compare((Long) a, (Long) b)
        : KeyExpressions.compare(a, b);
  }

  private static List<Object[]> page(
      List<Candidate> candidates, List<Sort> sorts, LimitClauseContext limit) {
    if (!sorts.isEmpty()) {
      candidates.sort(
          (a, b) -> {
            checkCancelled();
            for (int i = 0; i < sorts.size(); i++) {
              Object x = a.sortKeys[i];
              Object y = b.sortKeys[i];
              int cmp = sorts.get(i).descending ? compare(y, x) : compare(x, y);
              if (cmp != 0) {
                return cmp;
              }
            }
            return 0;
          });
    }
    int start = 0;
    int end = candidates.size();
    if (limit != null) {
      try {
        if (limit.offsetClause() != null) {
          start = (int) Math.min(end, Long.parseLong(limit.offsetClause().INT().getText()));
        }
        end = start + (int) Math.min(end - start, Long.parseLong(limit.INT().getText()));
      } catch (NumberFormatException ex) {
        throw error("The LIMIT or OFFSET in '" + limit.getText() + "' is out of range.");
      }
    }
    List<Object[]> rows = new ArrayList<>(end - start);
    for (int i = start; i < end; i++) {
      rows.add(candidates.get(i).values);
    }
    return rows;
  }

  private static final class Sequence {
    final long start;
    final long increment;

    Sequence(Binder binder, SequenceContext ctx) {
      start = ctx.start == null ? 0L : number(binder.constant(ctx.start), "start");
      increment = ctx.increment == null ? 1L : number(binder.constant(ctx.increment), "increment");
    }

    private static long number(Object value, String name) {
      if (!(value instanceof Long || value instanceof Integer)) {
        throw error("The value of " + name + " in sequence should be a long.");
      }
      return ((Number) value).longValue();
    }

    void fill(List<Object[]> rows, int index) {
      long next = start;
      for (int i = 0; i < rows.size(); i++) {
        checkCancelled();
        try {
          if (i > 0) {
            next = Math.addExact(next, increment);
          }
        } catch (ArithmeticException ex) {
          throw error("sequence() exceeds LONG range.");
        }
        rows.get(i)[index] = next;
      }
    }
  }

  private static long toKey(Object value) {
    long key;
    if (value instanceof Long || value instanceof Integer) {
      key = ((Number) value).longValue();
    } else if (value instanceof Boolean) {
      key = (Boolean) value ? 1L : 0L;
    } else if (value instanceof Double || value instanceof Float) {
      double number = ((Number) value).doubleValue();
      // Long.MAX_VALUE rounds up to 2^63 as a double. Test the open upper bound explicitly.
      if (!Double.isFinite(number) || number < -0x1p63 || number >= 0x1p63) {
        throw error("The number " + number + " is outside the AS KEY range.");
      }
      key = Math.round(number);
    } else if (value instanceof byte[] || value instanceof String) {
      String text =
          value instanceof byte[]
              ? new String((byte[]) value, StandardCharsets.UTF_8)
              : (String) value;
      try {
        key = Long.parseLong(text);
      } catch (NumberFormatException ex) {
        throw error("The value '" + text + "' is not a valid integer for AS KEY.");
      }
    } else {
      throw error("The value " + value + " is not valid for AS KEY.");
    }
    if (key == Row.NON_EXISTED_KEY || key == Long.MAX_VALUE) {
      throw error("The value " + key + " is reserved and cannot be used as a row key.");
    }
    return key;
  }
}
