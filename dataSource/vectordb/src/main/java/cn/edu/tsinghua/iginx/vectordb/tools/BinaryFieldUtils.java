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
 * BINARY 列在 Milvus 中的读写。
 *
 * <p>Milvus 的 VarChar 只能存合法 UTF-8 字符串，所以 BINARY 列的 collection 有两个数据字段：
 *
 * <ul>
 *   <li>值是字符串时：写入 VarChar 字段 {@link Constants#MILVUS_DATA_FIELD_NAME}，Int8 数组字段 {@link
 *       Constants#MILVUS_DATA_BIN_FIELD_NAME} 写空数组；
 *   <li>值是二进制时：每个字节写成 Int8 数组的一个元素，VarChar 字段写空串。
 * </ul>
 *
 * <p>读取时数组非空就是二进制，否则取 VarChar 字段。升级前建的老 collection 没有数组字段，仍只能存字符串。
 */
public final class BinaryFieldUtils {

  /** 估算 upsert 请求大小时每个字节按 10 字节算：Int8 数组在请求中按 int32 变长编码，负数要占 10 字节。 */
  private static final int ENCODED_BYTES_PER_ELEMENT = 10;

  /**
   * 已确认带有 Int8 数组字段的 collection（键由库名和转义后的 collection 名组成，见 {@link #cacheKey}），避免每次写入都去查 schema。
   *
   * <p>只缓存“有”，不缓存“没有”：别的 IGinX 节点可能删掉老 collection 再按新 schema 重建，“没有”随时会变成“有”。
   */
  private static final Set<String> SCHEMA_CACHE = ConcurrentHashMap.newKeySet();

  private static final char KEY_SEPARATOR = '\0';

  private BinaryFieldUtils() {}

  /** 缓存的键：库名 + '\0' + 转义后的 collection 名。 */
  private static String cacheKey(String databaseName, String collectionNameEscaped) {
    return databaseName + KEY_SEPARATOR + collectionNameEscaped;
  }

  /**
   * 判断 collection 有没有 Int8 数组字段，即能不能存二进制。返回 false 表示是老 collection，只能存字符串。
   *
   * <p>调用前 client 需要已经 useDatabase 到 databaseName。
   */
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

  /** 新建了带 Int8 数组字段的 collection 后调用，直接记入缓存。 */
  public static void markBinaryField(String databaseName, String collectionNameEscaped) {
    SCHEMA_CACHE.add(cacheKey(databaseName, collectionNameEscaped));
  }

  /** collection 被删除或写入出错时调用，从缓存中移除，下次重新查 schema。 */
  public static void invalidate(String databaseName, String collectionNameEscaped) {
    SCHEMA_CACHE.remove(cacheKey(databaseName, collectionNameEscaped));
  }

  /** 库被删除时调用，移除该库下所有 collection 的缓存。 */
  public static void invalidateDatabase(String databaseName) {
    String prefix = databaseName + KEY_SEPARATOR;
    SCHEMA_CACHE.removeIf(k -> k.startsWith(prefix));
  }

  /** 是不是 IGinX 内部用的 Int8 数组字段。返回 true 时该字段不应作为列暴露给用户。 */
  public static boolean isInternalField(String fieldName) {
    return MILVUS_DATA_BIN_FIELD_NAME.equals(fieldName);
  }

  /**
   * 把一个 BINARY 值填进要写入的一行：字符串写 VarChar 字段，二进制写 Int8 数组字段，另一个字段写空值。只用于带 Int8 数组字段的 collection。
   *
   * @return 这个值在 upsert 请求中大约占多少字节，用于控制每批写入的大小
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

  /**
   * 从查询到的一行中取出 BINARY 列的值：Int8 数组非空时返回其中的字节，否则返回 VarChar 字段的 UTF-8 字节。两个字段都没有时返回 null。
   *
   * <p>SDK 把 Int8 数组返回成有符号整数的列表，需要逐个转回 byte。
   */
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
