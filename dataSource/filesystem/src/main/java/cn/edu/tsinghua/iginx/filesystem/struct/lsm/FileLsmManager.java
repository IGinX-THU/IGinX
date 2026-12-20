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

import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.struct.FileManager;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.OneTierDB;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataBoundary;
import cn.edu.tsinghua.iginx.thrift.AggregateType;
import java.io.IOException;
import java.nio.file.Path;

public class FileLsmManager implements FileManager {
  private final OneTierDB db;

  FileLsmManager(Path path, FileLsmConfig config) throws IOException {
    db = new OneTierDB(path, config, stage -> {});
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
    db.insert(data);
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
