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
package cn.edu.tsinghua.iginx.vectordb;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.storage.domain.DataArea;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.AndFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.InFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.KeyFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.BaseTagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.WithoutTagFilter;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.vectordb.entity.Column;
import cn.edu.tsinghua.iginx.vectordb.entity.VectorDBQueryRowStream;
import cn.edu.tsinghua.iginx.vectordb.support.impl.MilvusPathSystem;
import cn.edu.tsinghua.iginx.vectordb.tools.FilterUtils;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import org.junit.Test;

public class MilvusDeleteTest {

  @Test
  public void valueToMetaPushesOnlyTheFragmentBoundsForBinaryMembership() throws PhysicalException {
    Filter membership =
        new InFilter(
            "prefix_test.type",
            InFilter.InOp.IN_OR,
            Arrays.asList(new Value("string"), new Value("long")));
    Filter bounded =
        MilvusStorage.fragmentFilter(new DataArea("unit1", new KeyInterval(-5, 21601)), membership);
    assertEquals("(id >= -5 and id <= 21600)", FilterUtils.numericKeyFilter("id", bounded));
    assertEquals(membership, ((AndFilter) bounded).getChildren().get(2));
    Column suffix = new Column("prefix_test.suffix", Arrays.asList("a.a", "a.b", "b.a"));
    Column type = new Column("prefix_test.type", Arrays.asList("string", "long", "double"));
    VectorDBQueryRowStream rows = new VectorDBQueryRowStream(Arrays.asList(suffix, type), bounded);
    assertEquals(0L, rows.next().getKey());
    assertEquals(1L, rows.next().getKey());
    assertFalse(rows.hasNext());
  }

  @Test
  public void selectPreservesValueFilterAndIntersectsSignedFragments() {
    ValueFilter value = new ValueFilter("a.v", Op.E, new Value(1L));
    AndFilter predicate = new AndFilter(Arrays.asList(value, new KeyFilter(Op.GE, -1)));
    Filter bounded =
        MilvusStorage.fragmentFilter(new DataArea("unit1", new KeyInterval(-5, 0)), predicate);
    assertEquals(
        Collections.singletonList(new Pair<>(-1L, -1L)), FilterUtils.keyRangesFrom(bounded));
    assertEquals(value, ((AndFilter) bounded).getChildren().get(2));
    assertEquals(2, predicate.getChildren().size());
    Filter disjoint =
        MilvusStorage.fragmentFilter(
            new DataArea("unit1", new KeyInterval(0, Long.MAX_VALUE)), new KeyFilter(Op.L, 0));
    assertEquals(Collections.emptyList(), FilterUtils.keyRangesFrom(disjoint));
  }

  @Test
  public void matchBeforeDeletingPhysicalCollections() {
    MilvusPathSystem paths = new MilvusPathSystem("unit1");
    for (String path :
        Arrays.asList("a.key", "a.KEY", "a.keY", "a.key2", "a.key.child", "a.key-site=west")) {
      paths.addPath(path + "[[LONG]]", false, DataType.LONG);
    }
    assertEquals(
        new HashSet<>(Arrays.asList("a.key[[LONG]]", "a.key-site=west[[LONG]]")),
        MilvusStorage.selectDeleteCollections(paths, Collections.singletonList("a.key"), null));
    assertEquals(
        Collections.singleton("a.key-site=west[[LONG]]"),
        MilvusStorage.selectDeleteCollections(
            paths, Collections.singletonList("*.key"), new BaseTagFilter("site", "west")));
    assertEquals(
        new HashSet<>(Arrays.asList("a.key[[LONG]]", "a.key2[[LONG]]", "a.key.child[[LONG]]")),
        MilvusStorage.selectDeleteCollections(
            paths, Arrays.asList("a.key*", "a.key"), new WithoutTagFilter()));
    assertEquals(
        Collections.singleton("a.key.child[[LONG]]"),
        MilvusStorage.selectDeleteCollections(paths, Collections.singletonList("a.key.*"), null));
  }

  @Test
  public void unsuccessfulAndExceptionalTasksFailTheDelete() throws Exception {
    CompletableFuture<Boolean> ok = CompletableFuture.completedFuture(true);
    MilvusStorage.checkDeleteResults(Collections.singletonList(ok));
    assertThrows(
        PhysicalException.class,
        () ->
            MilvusStorage.checkDeleteResults(
                Arrays.asList(ok, CompletableFuture.completedFuture(false))));
    RuntimeException failure = new RuntimeException("range delete failed");
    CompletableFuture<Boolean> failed = new CompletableFuture<>();
    failed.completeExceptionally(failure);
    ExecutionException error =
        assertThrows(
            ExecutionException.class,
            () -> MilvusStorage.checkDeleteResults(Arrays.asList(ok, failed)));
    assertSame(failure, error.getCause());
  }
}
