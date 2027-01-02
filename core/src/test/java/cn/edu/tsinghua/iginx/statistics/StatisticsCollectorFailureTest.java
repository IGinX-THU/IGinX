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
package cn.edu.tsinghua.iginx.statistics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.sql.statement.CountPointsStatement;
import cn.edu.tsinghua.iginx.sql.statement.Statement;
import cn.edu.tsinghua.iginx.sql.statement.StatementType;
import cn.edu.tsinghua.iginx.utils.SnowFlakeUtils;
import java.lang.reflect.Field;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * A statistics record that fails to process (for example a failed SELECT, which has no result) used
 * to leave the collector's write lock held and end its worker thread: every later
 * broadcastStatistics blocked forever and the queue grew without bound.
 */
public class StatisticsCollectorFailureTest {

  @BeforeAll
  public static void initIds() {
    SnowFlakeUtils.init(0);
  }

  private static RequestContext context(Statement statement) {
    return new RequestContext(0, statement);
  }

  private static Statement select() {
    Statement statement = new Statement() {};
    statement.statementType = StatementType.SELECT;
    return statement;
  }

  /** broadcastStatistics takes the read lock; run it on another thread and wait at most 5 s. */
  private static void assertBroadcastReturns(IStatisticsCollectorStage collector)
      throws InterruptedException {
    Thread broadcast = new Thread(collector::broadcastStatistics);
    broadcast.setDaemon(true);
    broadcast.start();
    broadcast.join(TimeUnit.SECONDS.toMillis(5));
    assertTrue(
        !broadcast.isAlive(), "broadcastStatistics is blocked by a write lock never released");
  }

  private interface IStatisticsCollectorStage {
    void broadcastStatistics();
  }

  @Test
  public void failedSelectWithoutResultIsCounted() throws InterruptedException {
    ExecuteStatisticsCollector collector = new ExecuteStatisticsCollector();
    // Before the fix: NullPointerException on result.getBitmapList(), with the lock held.
    collector.processStatistics(new Statistics(1, 0, 5, context(select())));
    assertBroadcastReturns(collector::broadcastStatistics);
  }

  @Test
  public void writeLockIsReleasedWhenProcessingFails() throws InterruptedException {
    PhysicalStatisticsCollector collector = new PhysicalStatisticsCollector();
    try {
      // No statement: processing fails.
      collector.processStatistics(new Statistics(1, 0, 5, new RequestContext(0)));
      fail("a record without a statement cannot be processed");
    } catch (NullPointerException expected) {
      // expected
    }
    assertBroadcastReturns(collector::broadcastStatistics);
  }

  @Test
  public void workerKeepsProcessingAfterABadRecord() throws Exception {
    PhysicalStatisticsCollector collector = new PhysicalStatisticsCollector();
    RequestContext bad = new RequestContext(0);
    collector.before.apply(bad);
    collector.after.apply(bad);
    RequestContext good = context(new CountPointsStatement());
    collector.before.apply(good);
    collector.after.apply(good);

    Field count = PhysicalStatisticsCollector.class.getDeclaredField("count");
    count.setAccessible(true);
    long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(5);
    while ((long) count.get(collector) < 2 && System.currentTimeMillis() < deadline) {
      Thread.sleep(20);
    }
    // Both records reach processStatistics; before the fix the worker died on the first.
    assertEquals(2L, (long) count.get(collector));
    assertBroadcastReturns(collector::broadcastStatistics);
  }
}
