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

import com.typesafe.config.Config;
import java.io.*;
import java.util.Locale;

public final class FileLsmConfig implements Closeable {
  public enum Format {
    PARQUET("parquet"),
    ARROW("arrow"),
    TSFILE("tsfile");

    /** Suffix of the segment files, without the dot. */
    public final String extension;

    Format(String extension) {
      this.extension = extension;
    }
  }

  public final Format format;
  public final long capacity, timeoutMillis;

  public FileLsmConfig(Config config) throws IOException {
    if (config.hasPath("write.buffer"))
      throw new IOException(
          "Replace data.config.write.buffer.size with data.config.db.memtable.capacity and data.config.write.buffer.timeout with data.config.db.memtable.timeout");
    try {
      format =
          config.hasPath("db.storage.fileFormat")
              ? Format.valueOf(config.getString("db.storage.fileFormat").toUpperCase(Locale.ROOT))
              : Format.PARQUET;
      capacity =
          config.hasPath("db.memtable.capacity")
              ? config.getBytes("db.memtable.capacity")
              : 100L << 20;
      timeoutMillis =
          config.hasPath("db.memtable.timeout")
              ? config.getDuration("db.memtable.timeout").toMillis()
              : 0;
      if (capacity <= 0 || timeoutMillis < 0)
        throw new IOException(
            "Expected positive db.memtable.capacity and non-negative db.memtable.timeout");
    } catch (RuntimeException e) {
      throw new IOException("Invalid FileLsm configuration: " + e.getMessage(), e);
    }
  }

  @Override
  public void close() {}
}
