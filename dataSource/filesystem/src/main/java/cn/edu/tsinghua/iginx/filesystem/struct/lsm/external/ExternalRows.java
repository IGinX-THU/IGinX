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
package cn.edu.tsinghua.iginx.filesystem.struct.lsm.external;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.ScanExecutor;
import java.io.*;
import java.nio.file.Path;
import java.util.*;
import org.slf4j.LoggerFactory;

/**
 * For a very wide directory, page a cursor into a bounded window, then close it before opening the
 * next file. This also works for sequential CSV and IPC.
 */
final class ExternalRows implements RowStream {
  private final Path path;
  private final boolean skip, windowed;
  private final ScanExecutor.Opener opener;
  private final Queue<Row> buffer = new ArrayDeque<>();
  private RowStream input;
  private Header header = Header.EMPTY_HEADER_WITH_KEY;
  private boolean finished;
  private long consumed;

  ExternalRows(Path path, boolean skip, boolean windowed, ScanExecutor.Opener opener)
      throws IOException {
    this.path = path;
    this.skip = skip;
    this.windowed = windowed;
    this.opener = opener;
    try {
      fill();
    } catch (PhysicalException e) {
      throw new IOException(e);
    }
  }

  private void fill() throws PhysicalException {
    if (finished || !buffer.isEmpty()) return;
    try {
      if (input == null) {
        input = opener.open();
        header = input.getHeader();
        for (long i = 0; i < consumed; i++) {
          if (Thread.currentThread().isInterrupted())
            throw new InterruptedIOException("Interrupted read");
          input.next();
        }
      }
      int bytes = 0;
      while (buffer.size() < (windowed ? 512 : 1) && bytes < 262144) {
        if (!input.hasNext()) {
          finished = true;
          break;
        }
        Row row = input.next();
        for (Object value : row.getValues())
          bytes += value instanceof byte[] ? ((byte[]) value).length : 8;
        buffer.add(row);
        consumed++;
      }
      if (windowed || finished) release();
    } catch (Exception e) {
      try {
        close();
      } catch (PhysicalException other) {
        e.addSuppressed(other);
      }
      if (!skip || Thread.currentThread().isInterrupted())
        throw new PhysicalException("Cannot read " + path, e);
      LoggerFactory.getLogger(ExternalRows.class).warn("Skipping unreadable file {}", path, e);
    }
  }

  private void release() throws PhysicalException {
    if (input != null) {
      RowStream rows = input;
      input = null;
      rows.close();
    }
  }

  @Override
  public Header getHeader() {
    return header;
  }

  @Override
  public boolean hasNext() throws PhysicalException {
    fill();
    return !buffer.isEmpty();
  }

  @Override
  public Row next() throws PhysicalException {
    fill();
    return buffer.remove();
  }

  @Override
  public void close() throws PhysicalException {
    finished = true;
    buffer.clear();
    release();
  }
}
