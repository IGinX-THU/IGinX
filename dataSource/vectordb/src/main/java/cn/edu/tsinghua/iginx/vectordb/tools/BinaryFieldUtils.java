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

import cn.edu.tsinghua.iginx.utils.BinaryValueUtils;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import io.milvus.v2.client.MilvusClientV2;
import io.milvus.v2.service.collection.request.DescribeCollectionReq;
import io.milvus.v2.service.collection.response.DescribeCollectionResp;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * BINARY 列在 Milvus 中的存储：文本写入 {@link Constants#MILVUS_DATA_FIELD_NAME}，{@link
 * Constants#MILVUS_DATA_BIN_FIELD_NAME} 为空数组；二进制按字节写入 Array&lt;Int8&gt; 字段 {@link
 * Constants#MILVUS_DATA_BIN_FIELD_NAME}，文本字段为空串。
 */
public final class BinaryFieldUtils {

  /** 负数 Int8 在请求中按 int32 varint 编码，最多 10 字节。 */
  private static final int ENCODED_BYTES_PER_ELEMENT = 10;

  /**
   * 带有二进制字段的 collection，元素为 databaseName 与转义后的 collectionName。只缓存“带有”的结论：其他节点可能删除存量 collection 并按新
   * schema 重建，“不带有”的结论随时可能失效。
   */
  private static final Set<String> SCHEMA_CACHE = ConcurrentHashMap.newKeySet();

  private static final char KEY_SEPARATOR = '\0';

  private BinaryFieldUtils() {}

  private static String cacheKey(String databaseName, String collectionNameEscaped) {
    return databaseName + KEY_SEPARATOR + collectionNameEscaped;
  }

  /** 需要先 useDatabase。 */
  public static boolean hasBinaryField(
      MilvusClientV2 client, String databaseName, String collectionNameEscaped) {
    String key = cacheKey(databaseName, collectionNameEscaped);
    if (SCHEMA_CACHE.contains(key)) {
      return true;
    }
    DescribeCollectionResp resp =
        client.describeCollection(
            DescribeCollectionReq.builder().collectionName(collectionNameEscaped).build());
    if (resp.getCollectionSchema().getField(MILVUS_DATA_BIN_FIELD_NAME) == null) {
      return false;
    }
    SCHEMA_CACHE.add(key);
    return true;
  }

  public static void markBinaryField(String databaseName, String collectionNameEscaped) {
    SCHEMA_CACHE.add(cacheKey(databaseName, collectionNameEscaped));
  }

  public static void invalidate(String databaseName, String collectionNameEscaped) {
    SCHEMA_CACHE.remove(cacheKey(databaseName, collectionNameEscaped));
  }

  public static void invalidateDatabase(String databaseName) {
    String prefix = databaseName + KEY_SEPARATOR;
    SCHEMA_CACHE.removeIf(k -> k.startsWith(prefix));
  }

  public static boolean isInternalField(String fieldName) {
    return MILVUS_DATA_BIN_FIELD_NAME.equals(fieldName);
  }

  /**
   * 向带二进制字段的 collection 写入一个 BINARY 值。
   *
   * @return 该值在 upsert 请求中的估算字节数
   * @throws IllegalArgumentException 二进制超过 {@link Constants#MILVUS_BINARY_MAX_BYTES}
   */
  public static long addBinaryValue(JsonObject row, byte[] bytes) {
    if (BinaryValueUtils.isText(bytes)) {
      row.addProperty(MILVUS_DATA_FIELD_NAME, new String(bytes, StandardCharsets.UTF_8));
      row.add(MILVUS_DATA_BIN_FIELD_NAME, new JsonArray());
      return bytes.length;
    }
    if (bytes.length > MILVUS_BINARY_MAX_BYTES) {
      throw new IllegalArgumentException(
          String.format(
              "binary value of %d bytes exceeds the milvus limit of %d bytes",
              bytes.length, MILVUS_BINARY_MAX_BYTES));
    }
    JsonArray array = new JsonArray(bytes.length);
    for (byte b : bytes) {
      array.add(b);
    }
    row.addProperty(MILVUS_DATA_FIELD_NAME, "");
    row.add(MILVUS_DATA_BIN_FIELD_NAME, array);
    return (long) bytes.length * ENCODED_BYTES_PER_ELEMENT;
  }

  /** 按整行合并两个字段，得到 BINARY 列的值。SDK 将 Int8 数组返回为有符号整数列表。 */
  public static byte[] readBinaryValue(Map<String, Object> entity) {
    Object array = entity.get(MILVUS_DATA_BIN_FIELD_NAME);
    if (array instanceof List && !((List<?>) array).isEmpty()) {
      List<?> elements = (List<?>) array;
      byte[] bytes = new byte[elements.size()];
      for (int i = 0; i < bytes.length; i++) {
        bytes[i] = ((Number) elements.get(i)).byteValue();
      }
      return bytes;
    }
    Object text = entity.get(MILVUS_DATA_FIELD_NAME);
    return text == null ? null : text.toString().getBytes(StandardCharsets.UTF_8);
  }
}
