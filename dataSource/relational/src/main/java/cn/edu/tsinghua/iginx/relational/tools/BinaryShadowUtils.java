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

/**
 * 关系库 BINARY 列的“影子列”工具。
 *
 * <p>关系库里 IGinX 的 BINARY 列对应一个文本列，文本列存不了任意字节，所以需要存二进制的 BINARY 列会额外建一个字节类型的列，列名是原列名加 {@code $bin}
 * 后缀，称为影子列：能当作字符串的值（见 {@code BinaryValueUtils.isText}）写入原列，其余的写入影子列。同一行只有其中一列有值，读取时把两列合并成一个 BINARY
 * 列返回。
 */
public class BinaryShadowUtils {

  private static final char[] HEX = "0123456789abcdef".toCharArray();

  private BinaryShadowUtils() {}

  /** 判断一个物理列名是不是影子列（以 {@code $bin} 结尾）。 */
  public static boolean isShadow(String columnName) {
    return columnName != null && columnName.endsWith(BINARY_SHADOW_SUFFIX);
  }

  /** 由原列名得到对应影子列的列名。 */
  public static String toShadow(String fullColumnName) {
    return fullColumnName + BINARY_SHADOW_SUFFIX;
  }

  /** 由影子列名得到它对应的原列名，调用前需确认 {@link #isShadow} 为 true。 */
  public static String toBase(String shadowColumnName) {
    return shadowColumnName.substring(0, shadowColumnName.length() - BINARY_SHADOW_SUFFIX.length());
  }

  /** 把字节转成小写十六进制字符串，用来拼写入影子列的 SQL 字节字面量。 */
  public static String toHex(byte[] bytes) {
    char[] chars = new char[bytes.length * 2];
    for (int i = 0; i < bytes.length; i++) {
      chars[2 * i] = HEX[(bytes[i] >> 4) & 0xF];
      chars[2 * i + 1] = HEX[bytes[i] & 0xF];
    }
    return new String(chars);
  }

  /**
   * {@link #toHex} 的逆过程，参数为不含引号的纯十六进制串。Oracle / Dameng 用 PreparedStatement 写入时，把字面量去掉引号后交给这里还原原始字节。
   */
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

  /** 读出 BLOB 的全部字节并释放它。部分 JDBC 驱动把影子列返回成 Blob 而不是 byte[]。 */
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
   * 生成下推给关系库的过滤条件。
   *
   * <p>有影子列的 BINARY 列，同一个逻辑列的值分散在原列和影子列两个物理列里，而下推的 SQL 只按原列过滤，所以只有“等于某个字符串”和“IN
   * 一组字符串”能直接下推：二进制值本来就不会等于这些字符串。其余条件（不等于、NOT IN、范围比较、LIKE、二进制常量、两列比较、表达式）在 SQL 里会漏掉影子列中的值，于是换成
   * true，让数据库多返回一些行，再由 IGinX 在内存里按原条件精确过滤。
   *
   * @param shadowedPaths 有影子列的逻辑列路径（不含 tag）；为空时原样下推
   * @return 不需要改写时返回传入的 filter 本身，否则返回改写后的副本
   */
  public static Filter pushDownFilter(Filter filter, Set<String> shadowedPaths) {
    if (shadowedPaths.isEmpty()) {
      return filter;
    }
    return LogicalFilterUtils.superSetPushDownIfMatch(filter, f -> isUnsupported(f, shadowedPaths));
  }

  /** 判断一个原子条件能否直接下推给关系库，返回 true 表示不能，规则见 {@link #pushDownFilter}。 */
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

  /** 判断过滤条件里的路径（可能含通配符 *）是否涉及有影子列的列。 */
  private static boolean matches(String path, Set<String> shadowedPaths) {
    if (!path.contains("*")) {
      return shadowedPaths.contains(path);
    }
    Pattern pattern = Pattern.compile("^" + StringUtils.reformatPath(path) + "$");
    return shadowedPaths.stream().anyMatch(p -> pattern.matcher(p).matches());
  }
}
