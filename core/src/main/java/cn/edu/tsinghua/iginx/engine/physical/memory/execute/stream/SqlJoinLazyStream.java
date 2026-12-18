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
package cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream;

import cn.edu.tsinghua.iginx.engine.physical.exception.InvalidOperatorParameterException;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.expr.KeyExpression;
import cn.edu.tsinghua.iginx.engine.shared.operator.AbstractJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.JoinLogicalSchema;
import cn.edu.tsinghua.iginx.engine.shared.operator.Sort;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.JoinAlgType;
import cn.edu.tsinghua.iginx.engine.shared.source.EmptySource;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** SQL joins share the same binding and match accounting in both memory executors. */
public class SqlJoinLazyStream extends BinaryLazyStream {
  private final AbstractJoin join;
  private final JoinAlgType algorithm;
  private ResolvedJoinCondition condition;
  private JoinProjectionPlan plan;
  private Row next;
  private boolean finished;
  private Cursor cursor;

  public SqlJoinLazyStream(AbstractJoin join, RowStream left, RowStream right) {
    this(join, left, right, join.getJoinAlgType());
  }

  SqlJoinLazyStream(AbstractJoin join, RowStream left, RowStream right, JoinAlgType algorithm) {
    super(left, right);
    this.join = join;
    this.algorithm = algorithm;
  }

  @Override
  public Header getHeader() throws PhysicalException {
    if (plan == null) {
      JoinLogicalSchema schema = join.getJoinLogicalSchema();
      JoinInputSchema left = new JoinInputSchema(streamA, join.getPrefixA(), schema, true);
      JoinInputSchema right = new JoinInputSchema(streamB, join.getPrefixB(), schema, false);
      condition = new ResolvedJoinCondition(join, left, right);
      JoinProjectionPlan projection = new JoinProjectionPlan(left, right, condition, schema);
      if (schema != null) {
        for (String name : schema.getDeferredColumns()) {
          if (projection.header.indexOf(name) < 0) {
            throw new InvalidOperatorParameterException("Unknown NATURAL JOIN column: " + name);
          }
        }
      }
      plan = projection;
    }
    return plan.header;
  }

  @Override
  public boolean hasNext() throws PhysicalException {
    if (next == null && !finished) {
      if (cursor == null) {
        getHeader();
        if (condition.byKey) {
          Sort sort =
              new Sort(
                  EmptySource.EMPTY_SOURCE,
                  Collections.singletonList(new KeyExpression(Constants.KEY)),
                  Collections.singletonList(Sort.SortType.ASC));
          cursor =
              new MergeCursor(
                  new SortLazyStream(sort, streamA), new SortLazyStream(sort, streamB), 1);
        } else if (algorithm == JoinAlgType.SortedMergeJoin && condition.hasIndex()) {
          int left = condition.direction(streamA, true);
          int right = condition.direction(streamB, false);
          if (left * right < 0) {
            throw new InvalidOperatorParameterException("Merge join inputs have opposite orders.");
          }
          cursor = new MergeCursor(streamA, streamB, left < 0 || right < 0 ? -1 : 1);
        } else {
          cursor = new ProbeCursor(algorithm == JoinAlgType.HashJoin && condition.hasIndex());
        }
      }
      next = cursor.advance();
      finished = next == null;
    }
    return next != null;
  }

  @Override
  public Row next() throws PhysicalException {
    if (!hasNext()) {
      throw new IllegalStateException("row stream doesn't have more data!");
    }
    Row result = next;
    next = null;
    return result;
  }

  /** A candidate group is the entire build side, one hash bucket, or an equal-key run. */
  private abstract class Cursor {
    final List<Row> right = new ArrayList<>();
    final BitSet matched = new BitSet();
    Row left;
    int position;
    boolean matchedLeft;
    List<Integer> bucket;

    abstract Row advance() throws PhysicalException;

    boolean hasCandidate() throws PhysicalException {
      return position < (bucket == null ? right.size() : bucket.size());
    }

    Row probe() throws PhysicalException {
      while (hasCandidate()) {
        int index = bucket == null ? position++ : bucket.get(position++);
        Row row = plan.project(left, right.get(index));
        if (row != null) {
          matchedLeft = true;
          if (condition.keepRight) {
            matched.set(index);
          }
          return row;
        }
      }
      Row row = !matchedLeft && condition.keepLeft ? plan.project(left, null) : null;
      left = null;
      matchedLeft = false;
      position = 0;
      return row;
    }

    Row unmatchedRight() throws PhysicalException {
      if (condition.keepRight) {
        position = matched.nextClearBit(position);
        if (position < right.size()) {
          return plan.project(null, right.get(position++));
        }
      }
      return null;
    }
  }

  private final class ProbeCursor extends Cursor {
    private final Map<Integer, List<Integer>> buckets;

    ProbeCursor(boolean hash) throws PhysicalException {
      buckets = hash ? new HashMap<>() : null;
      if (!hash || (!condition.keepRight && !streamA.hasNext())) {
        return;
      }
      while (streamB.hasNext()) {
        Row row = streamB.next();
        Integer key = condition.hash(row, false);
        if (key != null) {
          buckets.computeIfAbsent(key, ignored -> new ArrayList<>()).add(right.size());
        } else if (!condition.keepRight) {
          continue;
        }
        right.add(row);
      }
    }

    // Nested loops populate the replay buffer on demand, so LIMIT can stop the first scan early.
    @Override
    boolean hasCandidate() throws PhysicalException {
      if (super.hasCandidate()) {
        return true;
      }
      if (buckets == null && streamB.hasNext()) {
        right.add(streamB.next());
        return true;
      }
      return false;
    }

    @Override
    Row advance() throws PhysicalException {
      if (right.isEmpty() && !condition.keepLeft && (buckets != null || !streamB.hasNext())) {
        return null;
      }
      while (left != null || streamA.hasNext()) {
        if (left == null) {
          left = streamA.next();
          if (buckets != null) {
            bucket = buckets.getOrDefault(condition.hash(left, true), Collections.emptyList());
          }
        }
        Row row = probe();
        if (row != null) {
          return row;
        }
      }
      if (condition.keepRight && buckets == null && streamB.hasNext()) {
        // Left input was empty: pass the right side through without buffering it.
        return plan.project(null, streamB.next());
      }
      return unmatchedRight();
    }
  }

  /**
   * Retain only one right run. Do not emit its unmatched rows until every left duplicate has
   * probed.
   */
  private final class MergeCursor extends Cursor {
    private final RowStream a;
    private final RowStream b;
    private final int direction;
    private Row nextA;
    private Row nextB;

    MergeCursor(RowStream a, RowStream b, int direction) throws PhysicalException {
      this.a = a;
      this.b = b;
      this.direction = direction;
      nextA = a.hasNext() ? a.next() : null;
      nextB = b.hasNext() ? b.next() : null;
    }

    @Override
    Row advance() throws PhysicalException {
      while (true) {
        if (left != null) {
          Row row = probe();
          if (row != null) {
            return row;
          }
        }
        if (!right.isEmpty()) {
          if (nextA != null && condition.compare(nextA, right.get(0)) == 0) {
            left = nextA;
            nextA = a.hasNext() ? a.next() : null;
            continue;
          }
          Row row = unmatchedRight();
          if (row != null) {
            return row;
          }
          right.clear();
          matched.clear();
          position = 0;
        }
        if (nextA == null && nextB == null) {
          return null;
        }
        int order =
            nextA == null ? 1 : nextB == null ? -1 : direction * condition.compare(nextA, nextB);
        if (order < 0) {
          Row row = nextA;
          nextA = a.hasNext() ? a.next() : null;
          if (condition.keepLeft) {
            return plan.project(row, null);
          }
        } else if (order > 0) {
          Row row = nextB;
          nextB = b.hasNext() ? b.next() : null;
          if (condition.keepRight) {
            return plan.project(null, row);
          }
        } else {
          do {
            right.add(nextB);
            nextB = b.hasNext() ? b.next() : null;
          } while (nextB != null && condition.compare(nextA, nextB) == 0);
        }
      }
    }
  }
}
