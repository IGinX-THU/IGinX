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

import static org.junit.jupiter.api.Assertions.*;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;

public class MilvusStorageTest {
  @Test
  public void failedCollectionCannotReturnPartialColumns() throws Exception {
    CompletionService<List<String>> tasks = new ExecutorCompletionService<>(Runnable::run);
    tasks.submit(() -> Collections.singletonList("student.s_id"));
    IllegalStateException failure = new IllegalStateException("Cannot load math.s_id");
    tasks.submit(
        () -> {
          throw failure;
        });
    try {
      MilvusStorage.collectColumns(tasks, 2);
      fail("expected the collection failure instead of a partial join schema");
    } catch (ExecutionException e) {
      assertSame(failure, e.getCause());
    }
  }
}
