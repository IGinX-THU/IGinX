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
package cn.edu.tsinghua.iginx.vectordb.tools;

import static cn.edu.tsinghua.iginx.vectordb.tools.Constants.*;
import static org.junit.Assert.*;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import org.junit.Test;

public class BinaryFieldUtilsTest {

  /** 模拟 SDK 的返回：写入整行向量后不 flip。 */
  private static Map<String, Object> toEntity(JsonObject row) {
    JsonArray vector = row.getAsJsonArray(MILVUS_DATA_BIN_FIELD_NAME);
    assertEquals(MILVUS_BINARY_MAX_BYTES, vector.size());
    ByteBuffer buffer = ByteBuffer.allocate(vector.size());
    for (int i = 0; i < vector.size(); i++) {
      buffer.put(vector.get(i).getAsByte());
    }
    Map<String, Object> entity = new HashMap<>();
    entity.put(MILVUS_DATA_FIELD_NAME, row.get(MILVUS_DATA_FIELD_NAME).getAsString());
    entity.put(MILVUS_DATA_BIN_FIELD_NAME, buffer);
    entity.put(MILVUS_DATA_LEN_FIELD_NAME, row.get(MILVUS_DATA_LEN_FIELD_NAME).getAsInt());
    return entity;
  }

  private static byte[] roundTrip(byte[] bytes) {
    JsonObject row = new JsonObject();
    BinaryFieldUtils.addBinaryValue(row, bytes);
    return BinaryFieldUtils.readBinaryValue(toEntity(row));
  }

  @Test
  public void textRoundTrip() {
    byte[] text = "中文 abc\r\n".getBytes(StandardCharsets.UTF_8);
    JsonObject row = new JsonObject();
    BinaryFieldUtils.addBinaryValue(row, text);
    assertEquals(0, row.get(MILVUS_DATA_LEN_FIELD_NAME).getAsInt());
    assertArrayEquals(text, roundTrip(text));
    assertArrayEquals(new byte[0], roundTrip(new byte[0]));
  }

  @Test
  public void binaryRoundTrip() {
    byte[] trailingZero = {(byte) 0x89, 'P', 'N', 'G', 0, 0};
    assertArrayEquals(trailingZero, roundTrip(trailingZero));

    byte[] full = new byte[MILVUS_BINARY_MAX_BYTES];
    for (int i = 0; i < full.length; i++) {
      full[i] = (byte) (i * 31 + 0x80);
    }
    assertArrayEquals(full, roundTrip(full));
  }

  @Test(expected = IllegalArgumentException.class)
  public void binaryTooLarge() {
    byte[] bytes = new byte[MILVUS_BINARY_MAX_BYTES + 1];
    bytes[0] = (byte) 0xFF;
    BinaryFieldUtils.addBinaryValue(new JsonObject(), bytes);
  }

  @Test
  public void readPrefixIgnoresBufferPosition() {
    ByteBuffer buffer = ByteBuffer.allocate(4);
    buffer.put(new byte[] {1, 2, 3, 4});
    assertEquals(buffer.limit(), buffer.position());
    assertArrayEquals(new byte[] {1, 2}, BinaryFieldUtils.readPrefix(buffer, 2));
    assertEquals(4, buffer.position());
  }
}
