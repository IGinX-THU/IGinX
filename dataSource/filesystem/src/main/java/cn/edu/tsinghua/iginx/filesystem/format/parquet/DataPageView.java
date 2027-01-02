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
package cn.edu.tsinghua.iginx.filesystem.format.parquet;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import shaded.iginx.org.apache.parquet.bytes.ByteBufferInputStream;
import shaded.iginx.org.apache.parquet.bytes.BytesUtils;
import shaded.iginx.org.apache.parquet.column.ColumnDescriptor;
import shaded.iginx.org.apache.parquet.column.Dictionary;
import shaded.iginx.org.apache.parquet.column.Encoding;
import shaded.iginx.org.apache.parquet.column.ValuesType;
import shaded.iginx.org.apache.parquet.column.page.DataPage;
import shaded.iginx.org.apache.parquet.column.page.DataPageV1;
import shaded.iginx.org.apache.parquet.column.page.DataPageV2;
import shaded.iginx.org.apache.parquet.column.values.ValuesReader;
import shaded.iginx.org.apache.parquet.column.values.rle.RunLengthBitPackingHybridDecoder;

/**
 * One data page of a flat column, opened for reading which rows have a value and the values
 * themselves. Pages of both versions are accepted; the library decompresses and decodes them.
 */
final class DataPageView {
  /** Rows of the page. A flat column has one value or one null for every row. */
  final int rows;

  final Encoding encoding;

  /** Whether {@link #present()} has to be asked for every row, in order. */
  final boolean levels;

  /** The page itself says that none of its rows has a value. */
  final boolean empty;

  private final ColumnDescriptor column;
  private final Path file;
  private final int maxLevel;
  private final ValuesReader listed; // levels of a V1 page
  private final RunLengthBitPackingHybridDecoder packed; // levels of a V2 page that has nulls
  private final ByteBufferInputStream data;

  DataPageView(ColumnDescriptor column, DataPage page, Path file) throws IOException {
    this.column = column;
    this.file = file;
    rows = page.getValueCount();
    maxLevel = column.getMaxDefinitionLevel();
    if (page instanceof DataPageV1) {
      DataPageV1 v1 = (DataPageV1) page;
      ValuesReader repetition =
          v1.getRlEncoding().getValuesReader(column, ValuesType.REPETITION_LEVEL);
      ValuesReader definition =
          v1.getDlEncoding().getValuesReader(column, ValuesType.DEFINITION_LEVEL);
      // Levels and values share the bytes of a V1 page, in this order.
      data = v1.getBytes().toInputStream();
      repetition.initFromPage(rows, data);
      definition.initFromPage(rows, data);
      listed = maxLevel > 0 ? definition : null;
      packed = null;
      empty = false;
      encoding = v1.getValueEncoding();
    } else if (page instanceof DataPageV2) {
      DataPageV2 v2 = (DataPageV2) page;
      boolean nulls = maxLevel > 0 && v2.getNullCount() > 0;
      listed = null;
      packed =
          nulls
              ? new RunLengthBitPackingHybridDecoder(
                  BytesUtils.getWidthFromMaxInt(maxLevel), v2.getDefinitionLevels().toInputStream())
              : null;
      empty = nulls && v2.getNullCount() == rows;
      data = v2.getData().toInputStream();
      encoding = v2.getDataEncoding();
    } else {
      throw new IOException("Unknown page type of " + column + " in " + file);
    }
    levels = listed != null || packed != null;
  }

  /** Whether the next row has a value. Only for a page with {@link #levels}. */
  boolean present() throws IOException {
    return (listed != null ? listed.readInteger() : packed.readInt()) == maxLevel;
  }

  /** The values as they are stored, for an encoding that needs no decoding. */
  ByteBuffer plain() throws IOException {
    return data.slice(data.available()).order(ByteOrder.LITTLE_ENDIAN);
  }

  /** A reader of the values that exist, in row order. */
  ValuesReader values(Dictionary dictionary) throws IOException {
    ValuesReader reader;
    if (encoding.usesDictionary()) {
      if (dictionary == null)
        throw new IOException("Missing dictionary of " + column + " in " + file);
      reader = encoding.getDictionaryBasedValuesReader(column, ValuesType.VALUES, dictionary);
    } else {
      reader = encoding.getValuesReader(column, ValuesType.VALUES);
    }
    reader.initFromPage(rows, data);
    return reader;
  }
}
