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
package cn.edu.tsinghua.iginx.engine.physical.storage.execute;

import static org.junit.jupiter.api.Assertions.assertEquals;

import cn.edu.tsinghua.iginx.metadata.entity.IginxMeta;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Which nodes the repair of a replica waits for, given a member list that may hold dead nodes. */
public class ReplicaRepairRequiredTest {

  private static IginxMeta node(long id, int port) {
    return new IginxMeta(id, "127.0.0.1", port, new HashMap<>());
  }

  private static Set<Long> ids(Long... ids) {
    return new HashSet<>(Arrays.asList(ids));
  }

  @Test
  public void everyNodeThatIsThereIsWaitedFor() {
    List<IginxMeta> members = Arrays.asList(node(0, 6888), node(1, 6889), node(2, 6890));
    assertEquals(ids(0L, 1L, 2L), ReplicaRepairer.required(members, 0, ids(1L, 2L)));
  }

  /** With etcd a node that was restarted is in the list twice, under its old id as well. */
  @Test
  public void ofTheNodesAtOneAddressOnlyTheLastOneCounts() {
    List<IginxMeta> members =
        Arrays.asList(node(0, 6888), node(1, 6889), node(2, 6890), node(3, 6890), node(4, 6888));
    // the old ids answer the probe too: it reaches whatever listens at their address
    assertEquals(ids(1L, 3L, 4L), ReplicaRepairer.required(members, 1, ids(0L, 2L, 3L, 4L)));
    // also for the node itself
    assertEquals(ids(1L, 3L, 4L), ReplicaRepairer.required(members, 4, ids(0L, 1L, 2L, 3L)));
  }

  /** A node that died and did not come back stays in the list of etcd for ever. */
  @Test
  public void aNodeThatCannotBeReachedIsNotWaitedFor() {
    List<IginxMeta> members = Arrays.asList(node(0, 6888), node(1, 6889), node(2, 6890));
    assertEquals(ids(0L, 1L), ReplicaRepairer.required(members, 0, ids(1L)));
    assertEquals(ids(0L), ReplicaRepairer.required(members, 0, Collections.emptySet()));
  }

  @Test
  public void aNodeThatHasNotLookedYetWaitsForEveryAddress() {
    List<IginxMeta> members = Arrays.asList(node(0, 6888), node(1, 6889), node(2, 6889));
    assertEquals(ids(0L, 2L), ReplicaRepairer.required(members, 0, null));
  }
}
