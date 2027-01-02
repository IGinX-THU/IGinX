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
package cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Objects;
import java.util.function.ToLongFunction;

/**
 * Parsed footers and column tables of the segments of one unit.
 *
 * <p>All units of the process share one budget, counted in bytes of heap: a footer grows with the
 * number of columns, so neither a number of files nor a limit per unit says how much memory is
 * used. The budget is 1/32 of the heap and at least 64 MB, or the number of bytes in the system
 * property {@code iginx.filelsm.footerCacheSize}.
 *
 * <p>Names must stand for immutable content for as long as the unit is open.
 */
final class FooterCache {
  private static final Cache<Key, Entry> ENTRIES =
      Caffeine.newBuilder()
          .maximumWeight(
              Math.max(
                  0,
                  Long.getLong(
                      "iginx.filelsm.footerCacheSize",
                      Math.max(64L << 20, Runtime.getRuntime().maxMemory() / 32))))
          .weigher((Key key, Entry entry) -> entry.weight)
          .build();

  private volatile boolean closed;

  interface Loader<T> {
    T load() throws IOException;
  }

  private static final class Entry {
    final Object value;
    final int weight;

    Entry(Object value, long bytes) {
      this.value = value;
      weight = (int) Math.min(Integer.MAX_VALUE, bytes);
    }
  }

  /** A unit may be dropped and created again under the same path, so the path alone is no key. */
  private static final class Key {
    final FooterCache unit;
    final String name;

    Key(FooterCache unit, String name) {
      this.unit = unit;
      this.name = name;
    }

    @Override
    public boolean equals(Object o) {
      return o instanceof Key && ((Key) o).unit == unit && ((Key) o).name.equals(name);
    }

    @Override
    public int hashCode() {
      return Objects.hash(System.identityHashCode(unit), name);
    }
  }

  /** Concurrent readers of a missing entry wait for one of them to load it. */
  @SuppressWarnings("unchecked") // a name always stands for the same type
  <T> T get(String name, Loader<T> loader, ToLongFunction<T> bytes) throws IOException {
    if (closed) return loader.load(); // a stream may outlive its unit
    Key key = new Key(this, name);
    try {
      Entry entry =
          ENTRIES.get(
              key,
              ignored -> {
                try {
                  T value = loader.load();
                  return new Entry(value, bytes.applyAsLong(value));
                } catch (IOException e) {
                  throw new UncheckedIOException(e);
                }
              });
      if (closed) ENTRIES.invalidate(key);
      return (T) entry.value;
    } catch (UncheckedIOException e) {
      throw e.getCause();
    }
  }

  void clear() {
    ENTRIES.asMap().keySet().removeIf(key -> key.unit == this);
  }

  /** Nothing of this unit stays in memory afterwards. */
  void close() {
    closed = true;
    clear();
  }

  /** The number of entries of this unit. */
  long size() {
    return ENTRIES.asMap().keySet().stream().filter(key -> key.unit == this).count();
  }
}
