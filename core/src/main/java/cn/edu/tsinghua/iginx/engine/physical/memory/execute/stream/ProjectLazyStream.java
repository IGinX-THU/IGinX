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
package cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.RowUtils;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.List;

public class ProjectLazyStream extends UnaryLazyStream {

  private final Project project;

  private Pair<Header, List<Integer>> projection;

  private boolean retainEmptyRows;

  private Row nextRow = null;

  public ProjectLazyStream(Project project, RowStream stream) {
    super(stream);
    this.project = project;
  }

  @Override
  public Header getHeader() throws PhysicalException {
    if (projection == null) {
      Header input = stream.getHeader();
      projection = input.projectedHeader(project.getPatterns(), project.isRemainKey());
      // A full scan must not discard a row that the storage stream already chose to return.
      retainEmptyRows =
          projection.k.isRetainAllNullRows()
              || (input.hasKey() && input.getFields().equals(projection.k.getFields()));
    }
    return projection.k;
  }

  @Override
  public boolean hasNext() throws PhysicalException {
    if (nextRow == null) {
      nextRow = calculateNext();
    }
    return nextRow != null;
  }

  private Row calculateNext() throws PhysicalException {
    Header header = getHeader();
    while (stream.hasNext()) {
      Row row = RowUtils.project(stream.next(), header, projection.v);
      if (retainEmptyRows || !row.isEmpty()) {
        return row;
      }
    }
    return null;
  }

  @Override
  public Row next() throws PhysicalException {
    if (!hasNext()) {
      throw new IllegalStateException("row stream doesn't have more data!");
    }
    Row row = nextRow;
    nextRow = null;
    return row;
  }
}
