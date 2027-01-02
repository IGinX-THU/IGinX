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
package cn.edu.tsinghua.iginx.engine.physical.task;

import cn.edu.tsinghua.iginx.engine.physical.task.visitor.TaskVisitor;
import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.operator.Join;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.Rename;
import cn.edu.tsinghua.iginx.engine.shared.operator.Select;
import cn.edu.tsinghua.iginx.engine.shared.operator.UnaryOperator;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.source.FragmentSource;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import java.util.List;

public class StoragePhysicalTask extends AbstractPhysicalTask {

  private final FragmentMeta targetFragment;
  private final boolean sync;
  private final boolean needBroadcasting;
  private String storageUnit;
  private long storage;
  private boolean dummyStorageUnit;
  // a write that its master storage unit already holds, on its way to a replica storage unit
  private boolean replica;
  private final long createdNanos = System.nanoTime();

  /** When the task came into being: for a replica write, after its master had taken the write. */
  public long getCreatedNanos() {
    return createdNanos;
  }

  public boolean isReplica() {
    return replica;
  }

  public void setReplica(boolean replica) {
    this.replica = replica;
  }

  private final java.util.Set<String> failedReadUnits = new java.util.HashSet<>();

  public void recordReadFailure(String unit) {
    failedReadUnits.add(unit);
  }

  public boolean hasReadFailure(String unit) {
    return failedReadUnits.contains(unit);
  }

  public StoragePhysicalTask(List<Operator> operators, RequestContext context) {
    this(
        operators,
        ((FragmentSource) ((UnaryOperator) operators.get(0)).getSource()).getFragment(),
        true,
        false,
        context);
  }

  public StoragePhysicalTask(
      List<Operator> operators, boolean sync, boolean needBroadcasting, RequestContext context) {
    this(
        operators,
        ((FragmentSource) ((UnaryOperator) operators.get(0)).getSource()).getFragment(),
        sync,
        needBroadcasting,
        context);
  }

  public StoragePhysicalTask(
      List<Operator> operators,
      FragmentMeta targetFragment,
      boolean sync,
      boolean needBroadcasting,
      RequestContext context) {
    super(TaskType.Storage, operators, context);
    this.targetFragment = targetFragment;
    this.sync = sync;
    this.needBroadcasting = needBroadcasting;
  }

  /** Only cross operators that preserve the key. A limit, aggregation or SQL join is a barrier. */
  public Filter getReadFilter() {
    for (PhysicalTask next = getFollowerTask(); next != null; next = next.getFollowerTask()) {
      for (Operator operator : next.getOperators()) {
        switch (operator.getType()) {
          case Select:
            return ((Select) operator).getFilter();
          case Join:
            if (!Constants.KEY.equals(((Join) operator).getJoinBy())) return null;
            break;
          case Rename:
          case Project:
          case PathUnion:
          case AddSchemaPrefix:
          case Reorder:
            break;
          default:
            return null;
        }
      }
    }
    return null;
  }

  public FragmentMeta getTargetFragment() {
    return targetFragment;
  }

  public String getStorageUnit() {
    return storageUnit;
  }

  public void setStorageUnit(String storageUnit) {
    this.storageUnit = storageUnit;
  }

  public boolean isDummyStorageUnit() {
    return dummyStorageUnit;
  }

  public void setDummyStorageUnit(boolean dummyStorageUnit) {
    this.dummyStorageUnit = dummyStorageUnit;
  }

  public long getStorage() {
    return storage;
  }

  public void setStorage(long storage) {
    this.storage = storage;
  }

  public boolean isSync() {
    return sync;
  }

  public boolean isNeedBroadcasting() {
    return needBroadcasting;
  }

  @Override
  public String toString() {
    return "StoragePhysicalTask{targetFragment="
        + targetFragment
        + ", storageUnit='"
        + storageUnit
        + "', storage="
        + storage
        + ", "
        + getInfo()
        + "}";
  }

  @Override
  public void accept(TaskVisitor visitor) {
    visitor.enter();
    visitor.visit(this);
    visitor.leave();
  }
}
