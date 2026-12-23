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
package cn.edu.tsinghua.iginx.engine.shared.operator;

import cn.edu.tsinghua.iginx.engine.logical.utils.DeleteKeyRanges;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.AndTagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.BasePreciseTagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.BaseTagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.OrTagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.PreciseTagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

public class Delete extends AbstractUnaryOperator {

  /** PENDING, EMPTY and OUTSIDE_DOMAIN are statement-only states. */
  public enum State {
    PENDING,
    EMPTY,
    OUTSIDE_DOMAIN,
    EXACT,
    DELETE_ALL_DATA,
    DROP_COLUMNS
  }

  private final State state;
  private final List<KeyRange> keyRanges;
  private final List<String> patterns;

  private final TagFilter tagFilter;

  /** Legacy callers request column cleanup with an originally empty, non-null range list. */
  public Delete(
      FragmentSource source, List<KeyRange> keyRanges, List<String> patterns, TagFilter tagFilter) {
    this(
        source,
        keyRanges,
        patterns,
        tagFilter,
        keyRanges != null && keyRanges.isEmpty() ? State.DROP_COLUMNS : State.EXACT);
  }

  public Delete(
      FragmentSource source,
      List<KeyRange> keyRanges,
      List<String> patterns,
      TagFilter tagFilter,
      State state) {
    super(OperatorType.Delete, source);
    if (keyRanges == null
        || (state != State.EXACT
            && state != State.DELETE_ALL_DATA
            && state != State.DROP_COLUMNS)) {
      throw new IllegalArgumentException("Unresolved DELETE or missing key ranges.");
    }
    this.state = state;
    this.keyRanges = DeleteKeyRanges.normalize(keyRanges);
    if (isDropColumns() ? !keyRanges.isEmpty() : this.keyRanges.isEmpty()) {
      throw new IllegalArgumentException("Only DROP_COLUMNS may have empty DELETE ranges.");
    }
    if (state == State.DELETE_ALL_DATA && this.keyRanges.get(0).getBeginKey() < 0) {
      throw new IllegalArgumentException("Unconditional DELETE cannot include negative keys.");
    }
    this.patterns = Collections.unmodifiableList(new ArrayList<>(patterns));
    this.tagFilter = tagFilter;
  }

  public static Delete dropColumns(
      FragmentSource source, List<String> patterns, TagFilter tagFilter) {
    return new Delete(source, Collections.emptyList(), patterns, tagFilter, State.DROP_COLUMNS);
  }

  public State getState() {
    return state;
  }

  public boolean isDropColumns() {
    return state == State.DROP_COLUMNS;
  }

  public List<KeyRange> getKeyRanges() {
    return keyRanges;
  }

  public List<String> getPatterns() {
    return patterns;
  }

  public TagFilter getTagFilter() {
    return tagFilter;
  }

  @Override
  public Operator copy() {
    return copyWithSource(getSource().copy());
  }

  @Override
  public UnaryOperator copyWithSource(Source source) {
    return new Delete(
        (FragmentSource) source,
        keyRanges,
        patterns,
        tagFilter == null ? null : tagFilter.copy(),
        state);
  }

  public Delete withPatterns(List<String> authorizedPatterns) {
    return new Delete(
        (FragmentSource) getSource(), keyRanges, authorizedPatterns, tagFilter, state);
  }

  @Override
  public String getInfo() {
    StringBuilder builder = new StringBuilder("State: ").append(state);
    builder.append(", KeyRanges: ").append(keyRanges);
    builder.append(", Patterns: ").append(String.join(",", patterns));
    if (tagFilter != null) {
      builder.append(", TagFilter: ").append(tagFilter.toString());
    }
    return builder.toString();
  }

  @Override
  public boolean equals(Object object) {
    if (this == object) {
      return true;
    }
    if (object == null || getClass() != object.getClass()) {
      return false;
    }
    Delete that = (Delete) object;
    return state == that.state
        && ((FragmentSource) getSource())
            .getFragment()
            .equals(((FragmentSource) that.getSource()).getFragment())
        && keyRanges.equals(that.keyRanges)
        && patterns.equals(that.patterns)
        && Objects.equals(tagIdentity(tagFilter), tagIdentity(that.tagFilter));
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        state,
        ((FragmentSource) getSource()).getFragment(),
        keyRanges,
        patterns,
        tagIdentity(tagFilter));
  }

  // TagFilter implementations do not define value equality; retain type and child boundaries.
  private static Object tagIdentity(TagFilter filter) {
    if (filter == null) {
      return null;
    }
    List<? extends TagFilter> children;
    switch (filter.getType()) {
      case Base:
        BaseTagFilter base = (BaseTagFilter) filter;
        return Arrays.asList(filter.getType(), base.getTagKey(), base.getTagValue());
      case BasePrecise:
        return Arrays.asList(filter.getType(), ((BasePreciseTagFilter) filter).getTags());
      case And:
        children = ((AndTagFilter) filter).getChildren();
        break;
      case Or:
        children = ((OrTagFilter) filter).getChildren();
        break;
      case Precise:
        children = ((PreciseTagFilter) filter).getChildren();
        break;
      case WithoutTag:
        return filter.getType();
      default:
        throw new IllegalStateException("Unknown DELETE tag filter: " + filter.getType());
    }
    List<Object> identity = new ArrayList<>();
    identity.add(filter.getType());
    children.forEach(child -> identity.add(tagIdentity(child)));
    return identity;
  }
}
