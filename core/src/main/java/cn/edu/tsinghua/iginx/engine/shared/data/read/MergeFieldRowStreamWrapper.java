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
package cn.edu.tsinghua.iginx.engine.shared.data.read;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import java.util.*;

public class MergeFieldRowStreamWrapper implements RowStream {

  private final PriorityQueue<Entry> queue = new PriorityQueue<>();
  private final Header header;

  public MergeFieldRowStreamWrapper(List<RowStream> rowStreams) throws PhysicalException {
    List<Header> inputs = new ArrayList<>(rowStreams.size());
    for (RowStream stream : rowStreams) {
      Header input = stream.getHeader();
      if (!input.hasKey()) {
        throw new IllegalArgumentException("The row stream must have a key");
      }
      inputs.add(input);
    }
    header = inputs.isEmpty() ? Header.EMPTY_HEADER_WITH_KEY : Header.mergeFragments(inputs);
    for (int i = 0; i < rowStreams.size(); i++) {
      Header input = inputs.get(i);
      int[] distIndexes = new int[input.getFieldSize()];
      for (int index = 0; index < distIndexes.length; index++) {
        distIndexes[index] = header.matchingIndex(input, index);
      }

      Entry entry = new Entry(i, rowStreams.get(i), distIndexes);
      if (entry.fetch()) {
        queue.add(entry);
      } else {
        entry.rowStream.close();
      }
    }
  }

  @Override
  public Header getHeader() throws PhysicalException {
    return header;
  }

  @Override
  public void close() throws PhysicalException {
    for (Entry entry : queue) {
      entry.rowStream.close();
    }
  }

  @Override
  public boolean hasNext() throws PhysicalException {
    return !queue.isEmpty();
  }

  @Override
  public Row next() throws PhysicalException {
    if (queue.isEmpty()) {
      throw new NoSuchElementException("The row stream has used up");
    }

    long key = queue.peek().getKey();
    Object[] values = new Object[header.getFieldSize()];

    while (!queue.isEmpty()) {
      long nextKey = queue.peek().getKey();
      if (nextKey < key) {
        throw new IllegalStateException("The key is not in order");
      }
      if (nextKey > key) {
        break;
      }
      Entry entry = queue.poll();
      assert entry != null;
      entry.fill(values);
      if (entry.fetch()) {
        queue.add(entry);
      }
    }

    return new Row(header, key, values);
  }

  private static class Entry implements Comparable<Entry> {
    private final int[] indexes;
    private final int order;
    private final RowStream rowStream;

    public Entry(int order, RowStream rowStream, int[] indexes) throws PhysicalException {
      this.order = order;
      this.rowStream = rowStream;
      this.indexes = indexes;
    }

    private Row nextRow;

    public boolean fetch() throws PhysicalException {
      if (rowStream.hasNext()) {
        nextRow = rowStream.next();
        return true;
      }
      nextRow = null;
      return false;
    }

    public void fill(Object[] dist) throws PhysicalException {
      Object[] src = nextRow.getValues();
      for (int i = 0; i < indexes.length; i++) {
        int index = indexes[i];
        if (index != -1 && src[i] != null) {
          dist[index] = src[i];
        }
      }
    }

    public long getKey() {
      return nextRow.getKey();
    }

    @Override
    public int compareTo(Entry o) {
      int keyCompare = Long.compare(getKey(), o.getKey());
      if (keyCompare != 0) {
        return keyCompare;
      }
      return Integer.compare(order, o.order);
    }
  }
}
