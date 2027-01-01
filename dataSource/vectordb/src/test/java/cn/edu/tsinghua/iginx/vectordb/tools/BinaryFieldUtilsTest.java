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
import static org.junit.jupiter.api.Assertions.*;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

public class BinaryFieldUtilsTest {

  /** 模拟 SDK 的返回：Int8 数组返回为有符号 Integer 列表。 */
  private static Map<String, Object> toEntity(JsonObject row) {
    JsonArray array = row.getAsJsonArray(MILVUS_DATA_BIN_FIELD_NAME);
    List<Integer> elements = new ArrayList<>();
    for (int i = 0; i < array.size(); i++) {
      elements.add(array.get(i).getAsInt());
    }
    Map<String, Object> entity = new HashMap<>();
    entity.put(MILVUS_DATA_FIELD_NAME, row.get(MILVUS_DATA_FIELD_NAME).getAsString());
    entity.put(MILVUS_DATA_BIN_FIELD_NAME, elements);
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
    assertEquals(text.length, BinaryFieldUtils.addBinaryValue(row, text));
    assertEquals(0, row.getAsJsonArray(MILVUS_DATA_BIN_FIELD_NAME).size());
    assertArrayEquals(text, roundTrip(text));
    assertArrayEquals(new byte[0], roundTrip(new byte[0]));
  }

  @Test
  public void binaryRoundTrip() {
    byte[] trailingZero = {(byte) 0x89, 'P', 'N', 'G', 0, 0};
    JsonObject row = new JsonObject();
    BinaryFieldUtils.addBinaryValue(row, trailingZero);
    assertEquals("", row.get(MILVUS_DATA_FIELD_NAME).getAsString());
    assertEquals(trailingZero.length, row.getAsJsonArray(MILVUS_DATA_BIN_FIELD_NAME).size());
    assertArrayEquals(trailingZero, roundTrip(trailingZero));

    byte[] full = new byte[MILVUS_BINARY_MAX_BYTES];
    for (int i = 0; i < full.length; i++) {
      full[i] = (byte) (i * 31 + 0x80);
    }
    assertArrayEquals(full, roundTrip(full));
  }

  @Test
  public void binaryTooLarge() {
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          byte[] bytes = new byte[MILVUS_BINARY_MAX_BYTES + 1];
          bytes[0] = (byte) 0xFF;
          BinaryFieldUtils.addBinaryValue(new JsonObject(), bytes);
        });
  }
}
