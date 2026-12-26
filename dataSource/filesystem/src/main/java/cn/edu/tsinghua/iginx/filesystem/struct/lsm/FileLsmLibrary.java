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
import cn.edu.tsinghua.iginx.filesystem.common.DataUnits;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.struct.FileManager;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.ScanExecutor;
import cn.edu.tsinghua.iginx.filesystem.struct.units.UnitsMerger;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataBoundary;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataUnit;
import cn.edu.tsinghua.iginx.thrift.AggregateType;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;

/**
 * Open all units as one view of a closed library. The owner may install a new snapshot between
 * queries. Until existing scans finish, the owner must retain the old segment files.
 */
public final class FileLsmLibrary extends UnitsMerger {
  private final Snapshots snapshots;
  private boolean closed;

  public FileLsmLibrary(Path root) throws IOException {
    this(new Snapshots(root));
  }

  private FileLsmLibrary(Snapshots snapshots) throws IOException {
    super(snapshots);
    this.snapshots = snapshots;
    snapshots.getUnits();
  }

  @Override
  public synchronized RowStream query(DataTarget target, AggregateType aggregate)
      throws IOException {
    if (closed) throw new IOException("Closed FileLsm library");
    if (aggregate == AggregateType.COUNT) return ScanExecutor.count(super.query(target, null));
    return super.query(target, aggregate);
  }

  @Override
  public synchronized DataBoundary getBoundary(String prefix) throws IOException {
    if (closed) throw new IOException("Closed FileLsm library");
    return super.getBoundary(prefix);
  }

  @Override
  public synchronized void close() throws IOException {
    closed = true;
    Snapshots.closeAll(snapshots.current);
  }

  private static final class Snapshots implements UnitListSupplier {
    final Path root;
    Map<DataUnit, FileManager> current = new LinkedHashMap<>();

    Snapshots(Path root) {
      this.root = root;
    }

    private List<Path> units() throws IOException {
      List<Path> paths = new ArrayList<>();
      try (DirectoryStream<Path> entries = Files.newDirectoryStream(root, "iginx_*")) {
        for (Path unit : entries) paths.add(unit);
      }
      if (paths.isEmpty()) throw new IOException("No FileLsm units in " + root);
      Collections.sort(paths);
      return paths;
    }

    private static DataUnit key(Path path) {
      return DataUnits.of(true, path.getFileName().toString().substring("iginx_".length()));
    }

    private static boolean matches(List<Path> paths, Map<DataUnit, FileManager> managers)
        throws IOException {
      if (paths.size() != managers.size()) return false;
      for (Path path : paths) {
        FileLsmReadOnlyManager view = (FileLsmReadOnlyManager) managers.get(key(path));
        if (view == null || !view.db.isCurrent()) return false;
      }
      return true;
    }

    static void closeAll(Map<DataUnit, FileManager> units) throws IOException {
      IOException failure = null;
      for (FileManager manager : units.values()) {
        try {
          manager.close();
        } catch (IOException e) {
          if (failure == null) failure = e;
          else failure.addSuppressed(e);
        }
      }
      units.clear();
      if (failure != null) throw failure;
    }

    @Override
    public Map<DataUnit, FileManager> getUnits() throws IOException {
      List<Path> paths = units();
      if (matches(paths, current)) return current;
      Map<DataUnit, FileManager> next = new LinkedHashMap<>();
      try {
        for (Path path : paths) next.put(key(path), new FileLsmReadOnlyManager(path));
        if (!matches(units(), next))
          throw new IOException("Library changed while mounting " + root);
      } catch (IOException | RuntimeException e) {
        try {
          closeAll(next);
        } catch (IOException suppressed) {
          e.addSuppressed(suppressed);
        }
        throw e;
      }
      Map<DataUnit, FileManager> old = current;
      current = next;
      closeAll(old);
      return current;
    }
  }
}
