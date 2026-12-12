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
package cn.edu.tsinghua.iginx.transform.api;

import cn.edu.tsinghua.iginx.transform.exception.TransformException;
import org.quartz.SchedulerException;

public interface Runner {

  void start() throws TransformException, SchedulerException;

  void run() throws TransformException;

  void close() throws TransformException;

  /** Signal a currently blocked backend without waiting on the scheduler lock. */
  default void cancelActiveWork() {}

  /** A cancelled backend may still own resources after the scheduler worker returns. */
  default boolean isDraining() {
    return false;
  }

  boolean scheduled();

  /**
   * Returns the timeout in milliseconds for a single execution of this runner, or {@code 0} if no
   * timeout is configured.
   */
  default long getTimeoutMillis() {
    return 0L;
  }
}
