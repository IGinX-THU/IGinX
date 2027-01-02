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
package cn.edu.tsinghua.iginx.engine.shared;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import cn.edu.tsinghua.iginx.utils.SnowFlakeUtils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Warnings of one request accumulate; the one about missing rows is never pushed out. */
public class RequestContextWarningTest {

  private static final String OVERLAP = "The query results contain overlapped keys.";

  private static final String STALE =
      RequestContext.STALE_REPLICA
          + ": storage unit unit0000000002 may miss writes, master storage 1 is unreachable.";

  @BeforeAll
  public static void requestIds() {
    SnowFlakeUtils.init(0); // every request context takes an id
  }

  private static RequestContext context() {
    return new RequestContext(0L);
  }

  @Test
  public void noWarningByDefault() {
    assertNull(context().getWarningMsg());
  }

  @Test
  public void laterWarningDoesNotReplaceTheStaleReplicaOne() {
    RequestContext context = context();
    context.setWarningMsg(STALE);
    context.setWarningMsg(OVERLAP);
    assertEquals(STALE + " " + OVERLAP, context.getWarningMsg());
  }

  @Test
  public void staleReplicaWarningComesFirstWhateverTheOrder() {
    RequestContext context = context();
    context.setWarningMsg(OVERLAP);
    context.setWarningMsg(STALE);
    assertTrue(context.getWarningMsg().startsWith(RequestContext.STALE_REPLICA));
    assertTrue(context.getWarningMsg().contains("overlapped keys"));
  }

  @Test
  public void sameWarningIsKeptOnce() {
    RequestContext context = context();
    for (int i = 0; i < 3; i++) {
      context.setWarningMsg(OVERLAP);
      context.setWarningMsg(STALE);
    }
    assertEquals(STALE + " " + OVERLAP, context.getWarningMsg());
  }

  @Test
  public void emptyWarningChangesNothing() {
    RequestContext context = context();
    context.setWarningMsg(OVERLAP);
    context.setWarningMsg(null);
    context.setWarningMsg("");
    assertEquals(OVERLAP, context.getWarningMsg());
  }
}
