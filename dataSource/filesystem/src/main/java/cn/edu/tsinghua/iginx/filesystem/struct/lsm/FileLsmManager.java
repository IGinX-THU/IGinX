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
package cn.edu.tsinghua.iginx.filesystem.struct.lsm;

import cn.edu.tsinghua.iginx.engine.shared.SqlControl;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.struct.FileManager;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.OneTierDB;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest.ManifestStore;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataBoundary;
import cn.edu.tsinghua.iginx.thrift.AggregateType;
import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicReference;

public class FileLsmManager implements FileManager {
  final OneTierDB db;

  FileLsmManager(Path path, FileLsmConfig config) throws IOException {
    this(path, config, stage -> {});
  }

  FileLsmManager(Path path, FileLsmConfig config, ManifestStore.Faults faults) throws IOException {
    db = new OneTierDB(path, config, faults);
  }

  @Override
  public DataBoundary getBoundary(String prefix) throws IOException {
    return db.boundary(prefix);
  }

  @Override
  public RowStream query(DataTarget target, AggregateType aggregate) throws IOException {
    return db.query(target, aggregate);
  }

  @Override
  public void insert(DataView data) throws IOException {
    SqlControl request = SqlControl.current();
    if (request == null) {
      db.insert(data);
      return;
    }
    // A request with a deadline does not stay in line for a commit once the deadline passed:
    // the client gave up, and the work would only delay the inserts behind it. Only an insert
    // that still waits is taken back. One that a commit already took runs to its end, so no
    // thread is interrupted and the commit shared with other inserts is never cut short.
    AtomicReference<Runnable> withdraw = new AtomicReference<>();
    try (SqlControl.Registration ignored =
        request.register(
            () -> {
              Runnable action = withdraw.get();
              if (action != null) action.run();
            })) {
      db.insert(
          data,
          action -> {
            withdraw.set(action);
            // the deadline may have passed before there was anything to withdraw
            if (request.getCancellation() != null) action.run();
          });
    }
  }

  @Override
  public void delete(DataTarget target) throws IOException {
    db.delete(target);
  }

  @Override
  public void close() throws IOException {
    db.close();
  }
}
