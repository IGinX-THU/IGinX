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
package cn.edu.tsinghua.iginx.filesystem.format.arrow;

import java.io.*;
import java.nio.*;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.apache.arrow.compression.CommonsCompressionFactory;
import org.apache.arrow.flatbuf.Footer;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.ipc.*;
import org.apache.arrow.vector.ipc.message.*;
import org.apache.arrow.vector.types.pojo.Schema;

/**
 * Use the public IPC primitives because Arrow 17's ArrowFileReader.readSchema links against the
 * Java 9 covariant ByteBuffer.flip method on Java 8.
 */
final class IndexedIpcReader extends ArrowReader {
  private final FileChannel channel;
  private final ReadChannel in;
  private ArrowFooter footer;
  private int index;

  IndexedIpcReader(FileChannel channel, BufferAllocator allocator) {
    super(allocator, CommonsCompressionFactory.INSTANCE);
    this.channel = channel;
    in = new ReadChannel(channel);
  }

  private ByteBuffer read(long offset, int size) throws IOException {
    if (offset < 8 || size <= 0 || size > 16 * 1024 * 1024)
      throw new IOException("Invalid IPC footer size");
    ByteBuffer buffer = ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
    channel.position(offset);
    if (in.readFully(buffer) != size) throw new EOFException("Truncated IPC footer");
    ((Buffer) buffer).flip();
    return buffer;
  }

  @Override
  protected Schema readSchema() throws IOException {
    long tail = channel.size() - 10;
    ByteBuffer trailer = read(tail, 10);
    int size = trailer.getInt();
    byte[] magic = new byte[6];
    trailer.get(magic);
    if (!"ARROW1".equals(new String(magic, StandardCharsets.US_ASCII)))
      throw new IOException("Invalid IPC trailer");
    footer = new ArrowFooter(Footer.getRootAsFooter(read(tail - size, size)));
    return footer.getSchema();
  }

  @Override
  protected void initialize() throws IOException {
    super.initialize();
    for (ArrowBlock block : footer.getDictionaries()) {
      channel.position(block.getOffset());
      loadDictionary(MessageSerializer.deserializeDictionaryBatch(in, block, allocator));
    }
  }

  List<ArrowBlock> getRecordBlocks() {
    return footer.getRecordBatches();
  }

  boolean loadRecordBatch(ArrowBlock block) throws IOException {
    prepareLoadNextBatch();
    channel.position(block.getOffset());
    loadRecordBatch(MessageSerializer.deserializeRecordBatch(in, block, allocator));
    return true;
  }

  @Override
  public boolean loadNextBatch() throws IOException {
    ensureInitialized();
    return index < getRecordBlocks().size() && loadRecordBatch(getRecordBlocks().get(index++));
  }

  @Override
  public long bytesRead() {
    return in.bytesRead();
  }

  @Override
  protected void closeReadSource() throws IOException {
    in.close();
  }
}
