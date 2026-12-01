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
package cn.edu.tsinghua.iginx.relational.tools;

import static cn.edu.tsinghua.iginx.relational.tools.Constants.BINARY_SHADOW_SUFFIX;

import cn.edu.tsinghua.iginx.engine.logical.utils.LogicalFilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.InFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.sql.Blob;
import java.sql.SQLException;
import java.util.Set;
import java.util.regex.Pattern;

/** 关系库 BINARY 列的影子列：非文本字节写入 {@code fullName + "$bin"}，文本仍写入原列。 */
public class BinaryShadowUtils {

  private static final char[] HEX = "0123456789abcdef".toCharArray();

  private BinaryShadowUtils() {}

  public static boolean isShadow(String columnName) {
    return columnName != null && columnName.endsWith(BINARY_SHADOW_SUFFIX);
  }

  public static String toShadow(String fullColumnName) {
    return fullColumnName + BINARY_SHADOW_SUFFIX;
  }

  public static String toBase(String shadowColumnName) {
    return shadowColumnName.substring(0, shadowColumnName.length() - BINARY_SHADOW_SUFFIX.length());
  }

  public static String toHex(byte[] bytes) {
    char[] chars = new char[bytes.length * 2];
    for (int i = 0; i < bytes.length; i++) {
      chars[2 * i] = HEX[(bytes[i] >> 4) & 0xF];
      chars[2 * i + 1] = HEX[bytes[i] & 0xF];
    }
    return new String(chars);
  }

  public static byte[] fromHex(String hex) {
    byte[] bytes = new byte[hex.length() / 2];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] =
          (byte)
              ((Character.digit(hex.charAt(2 * i), 16) << 4)
                  | Character.digit(hex.charAt(2 * i + 1), 16));
    }
    return bytes;
  }

  public static byte[] readBlob(Blob blob) throws SQLException {
    try (InputStream in = blob.getBinaryStream();
        ByteArrayOutputStream out = new ByteArrayOutputStream()) {
      byte[] buffer = new byte[4096];
      int len;
      while ((len = in.read(buffer)) != -1) {
        out.write(buffer, 0, len);
      }
      return out.toByteArray();
    } catch (IOException e) {
      throw new SQLException("Failed to read BLOB content", e);
    } finally {
      blob.free();
    }
  }

  /**
   * 文本列只存文本值，影子列不参与 SQL 过滤，因此涉及有影子列的逻辑列时只下推文本常量的 = 与 IN，其余谓词替换为 true 得到超集，由内存过滤保证精确。
   *
   * @param shadowedPaths 存在影子列的逻辑路径（不含 tag）
   */
  public static Filter pushDownFilter(Filter filter, Set<String> shadowedPaths) {
    if (shadowedPaths.isEmpty()) {
      return filter;
    }
    return LogicalFilterUtils.superSetPushDownIfMatch(filter, f -> isUnsupported(f, shadowedPaths));
  }

  private static boolean isUnsupported(Filter filter, Set<String> shadowedPaths) {
    switch (filter.getType()) {
      case Value:
        ValueFilter valueFilter = (ValueFilter) filter;
        if (!matches(valueFilter.getPath(), shadowedPaths)) {
          return false;
        }
        Op op = valueFilter.getOp();
        return valueFilter.getValue().getDataType() != DataType.BINARY
            || LogicalFilterUtils.hasNonTextBinaryConstant(filter)
            || (op != Op.E && op != Op.E_AND);
      case In:
        InFilter inFilter = (InFilter) filter;
        if (!matches(inFilter.getPath(), shadowedPaths)) {
          return false;
        }
        return inFilter.getInOp().isNotOp() || LogicalFilterUtils.hasNonTextBinaryConstant(filter);
      case Path:
        PathFilter pathFilter = (PathFilter) filter;
        return matches(pathFilter.getPathA(), shadowedPaths)
            || matches(pathFilter.getPathB(), shadowedPaths);
      case Expr:
        return true;
      default:
        return false;
    }
  }

  private static boolean matches(String path, Set<String> shadowedPaths) {
    if (!path.contains("*")) {
      return shadowedPaths.contains(path);
    }
    Pattern pattern = Pattern.compile("^" + StringUtils.reformatPath(path) + "$");
    return shadowedPaths.stream().anyMatch(p -> pattern.matcher(p).matches());
  }
}
