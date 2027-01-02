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
import org.brotli.dec.BrotliInputStream;
import shaded.iginx.org.apache.parquet.bytes.BytesInput;
import shaded.iginx.org.apache.parquet.hadoop.CodecFactory;
import shaded.iginx.org.apache.parquet.hadoop.codec.BrotliBytesInputDecompressor;
import shaded.iginx.org.apache.parquet.hadoop.metadata.CompressionCodecName;

/** parquet-file 0.1.0 closes the Brotli stream before the lazy BytesInput is consumed. */
final class ParquetCodecs extends CodecFactory {
  @Override
  protected BytesInputDecompressor createDecompressor(CompressionCodecName name) {
    if (name != CompressionCodecName.BROTLI) return super.createDecompressor(name);
    return new BrotliBytesInputDecompressor() {
      @Override
      public BytesInput decompress(BytesInput input, int size) throws IOException {
        try (BrotliInputStream decoded = new BrotliInputStream(input.toInputStream())) {
          return BytesInput.copy(BytesInput.from(decoded, size));
        }
      }
    };
  }
}
