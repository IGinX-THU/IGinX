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
package cn.edu.tsinghua.iginx.sql.statement;

import cn.edu.tsinghua.iginx.engine.logical.utils.DeleteKeyRanges;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.operator.Delete.State;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class DeleteStatement extends DataStatement {

  public static final String EMPTY_DELETE = "This clause delete nothing, check your filter again.";
  // The routed plan has a separate budget that includes duplication across fragments.
  public static final int MAX_KEY_RANGES = 65_536;

  private State state = State.EMPTY;
  private transient SqlParser.DeleteStatementContext pendingDelete;
  private final List<String> paths = new ArrayList<>();
  private List<KeyRange> keyRanges = Collections.emptyList();
  private TagFilter tagFilter;

  private boolean involveDummyData;
  private boolean noWritableFragment; // no writable engine, deletion will not be executed.

  public DeleteStatement() {
    this.statementType = StatementType.DELETE;
  }

  public DeleteStatement(List<String> paths, long startKey, long endKey) {
    this();
    this.paths.addAll(paths);
    setNormalizedKeyRanges(
        DeleteKeyRanges.normalize(Collections.singletonList(new KeyRange(startKey, endKey))));
  }

  public DeleteStatement(List<String> paths) {
    this(paths, null);
  }

  public DeleteStatement(List<String> paths, TagFilter tagFilter) {
    this();
    this.paths.addAll(paths);
    this.state = State.DROP_COLUMNS;
    this.tagFilter = tagFilter;
  }

  public List<String> getPaths() {
    return paths;
  }

  public void addPath(String path) {
    paths.add(path);
  }

  public List<KeyRange> getKeyRanges() {
    return keyRanges;
  }

  public void setKeyRanges(List<KeyRange> keyRanges) {
    reset();
    setNormalizedKeyRanges(DeleteKeyRanges.normalizePredicate(keyRanges));
  }

  /**
   * A valid static range entirely below zero (e.g. KEY < 0) is a successful no-op. Contradictions
   * and UNKNOWN predicates still fail, as do unresolved or empty reads.
   */
  public void setStaticPredicate(List<KeyRange> matches) {
    setKeyRanges(matches);
    if (state == State.EMPTY
        && !matches.isEmpty()
        && !paths.isEmpty()
        && matches.stream().allMatch(r -> r.getBeginKey() < r.getEndKey() && r.getEndKey() <= 0)) {
      state = State.OUTSIDE_DOMAIN;
      return;
    }
    requireExecutable();
  }

  public boolean isOutsideDomain() {
    return state == State.OUTSIDE_DOMAIN;
  }

  private void setNormalizedKeyRanges(List<KeyRange> normalized) {
    if (normalized.size() > MAX_KEY_RANGES) {
      throw new SQLParserException("DELETE exceeds the exact key range limit.");
    }
    this.keyRanges = normalized;
    if (!this.keyRanges.isEmpty()) {
      state = State.EXACT;
    }
  }

  public State getState() {
    return state;
  }

  public SqlParser.DeleteStatementContext getPendingDelete() {
    return pendingDelete;
  }

  /** Publish a complete read result only for the pending condition that produced it. */
  public void resolvePendingDelete(
      SqlParser.DeleteStatementContext condition, List<KeyRange> ranges) {
    if (state != State.PENDING || condition == null || condition != pendingDelete) {
      throw new SQLParserException("DELETE condition changed during subquery evaluation.");
    }
    setKeyRanges(ranges);
    requireExecutable();
  }

  /** Resolving via setKeyRanges also clears the pending parse tree. */
  public void setPendingDelete(SqlParser.DeleteStatementContext pendingDelete) {
    if (pendingDelete == null && state != State.PENDING) {
      return;
    }
    reset();
    if (pendingDelete != null) {
      this.pendingDelete = pendingDelete;
      state = State.PENDING;
    }
  }

  private void reset() {
    pendingDelete = null;
    keyRanges = Collections.emptyList();
    state = State.EMPTY;
  }

  /**
   * DELETE FROM without WHERE retains its historical nonnegative domain and never drops columns.
   */
  public void setDeleteAllData() {
    if (state != State.EMPTY) {
      throw new IllegalStateException(
          "Cannot replace a DELETE predicate with an unrestricted delete.");
    }
    keyRanges = Collections.singletonList(new KeyRange(0, Long.MAX_VALUE));
    state = State.DELETE_ALL_DATA;
  }

  public void requireExecutable() {
    if (state == State.PENDING) {
      throw new SQLParserException("Unresolved DELETE subquery.");
    }
    if (state == State.EMPTY || (state != State.DROP_COLUMNS && keyRanges.isEmpty())) {
      throw new SQLParserException(EMPTY_DELETE);
    }
    if (paths.isEmpty()) {
      throw new SQLParserException("Missing DELETE target.");
    }
  }

  public TagFilter getTagFilter() {
    return tagFilter;
  }

  public void setTagFilter(TagFilter tagFilter) {
    this.tagFilter = tagFilter;
  }

  public boolean isInvolveDummyData() {
    return involveDummyData;
  }

  public void setInvolveDummyData(boolean involveDummyData) {
    this.involveDummyData = involveDummyData;
  }

  public boolean hasNoWritableFragment() {
    return noWritableFragment;
  }

  public void setNoWritableFragment(boolean noWritableFragment) {
    this.noWritableFragment = noWritableFragment;
  }

  public void setKeyRangesByFilter(Filter filter) {
    reset();
    setKeyRanges(DeleteKeyRanges.fromFilter(filter).matches());
    if (state == State.EMPTY) {
      throw new SQLParserException(EMPTY_DELETE);
    }
  }

  /** Legacy flag: delete data and paths (DELETE COLUMNS / CLEAR DATA). */
  public boolean isDeleteAll() {
    return state == State.DROP_COLUMNS;
  }

  public void setDeleteAll(boolean deleteAll) {
    if (deleteAll && state != State.EMPTY && state != State.DROP_COLUMNS) {
      throw new IllegalStateException("Cannot promote a data DELETE to DROP_COLUMNS.");
    }
    if (deleteAll) {
      state = State.DROP_COLUMNS;
    } else if (isDeleteAll()) {
      reset();
    }
  }
}
