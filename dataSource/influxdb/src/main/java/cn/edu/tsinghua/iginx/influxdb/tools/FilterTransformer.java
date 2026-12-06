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
package cn.edu.tsinghua.iginx.influxdb.tools;

import cn.edu.tsinghua.iginx.engine.logical.utils.LogicalFilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.influxdb.query.entity.InfluxDBSchema;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.BinaryValueUtils;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

public class FilterTransformer {

  private static final String ENCODED_REGEX = "/^" + BinaryValueUtils.ENCODED_PREFIX + "/";

  /**
   * 下推给 InfluxDB 之前，先处理过滤条件里和 BINARY 有关、InfluxDB 算不对的部分。
   *
   * <p>InfluxDB 只能存字符串，二进制值是编码成“前缀 + base64”后存进去的（见 {@code
   * BinaryValueUtils.encodeWithPrefix}）。编码值按字符串比较和原始字节的大小关系不一致，所以下面这些条件换成 true（数据库多返回一些行，由 IGinX
   * 在内存中按原条件精确过滤）：
   *
   * <ul>
   *   <li>LIKE 的常量是二进制：没法写成 Flux 的正则字符串；
   *   <li>范围比较（{@code <}、{@code >} 等）的常量需要编码：编码后按字符串比较，结果不对；
   *   <li>两列之间的非等值比较（如 {@code a < b}）：两边可能一边是明文一边是编码值，同样比不对。
   * </ul>
   *
   * <p>其余 BINARY 的范围比较和 LIKE 在生成 Flux 时会额外放宽为“满足条件或者是编码值”（见 {@link
   * #toString(ValueFilter)}），同样多返回、由内存过滤兜底。外层的 NOT 会把“放宽”反转成“收紧”而漏掉行，所以只要出现这些条件，就先展开 NOT。
   *
   * @return 没有这些条件时返回传入的 filter 本身，否则返回改写后的副本
   */
  public static Filter prepareBinaryFilter(Filter filter) {
    if (filter == null
        || !LogicalFilterUtils.containsMatch(
            filter, f -> isSuperSet(f) || isNonEqualityPathFilter(f))) {
      return filter;
    }
    return LogicalFilterUtils.superSetPushDown(filter.copy(), FilterTransformer::isUnsupported);
  }

  /** 判断一个原子条件要不要换成 true，规则见 {@link #prepareBinaryFilter}。返回 true 表示要换。 */
  private static boolean isUnsupported(Filter filter) {
    if (isNonEqualityPathFilter(filter)) {
      return true;
    }
    if (!isSuperSet(filter)) {
      return false;
    }
    ValueFilter valueFilter = (ValueFilter) filter;
    switch (valueFilter.getOp()) {
      case LIKE:
      case LIKE_AND:
      case NOT_LIKE:
      case NOT_LIKE_AND:
        return LogicalFilterUtils.hasNonTextBinaryConstant(filter);
      default:
        return !BinaryValueUtils.isText(valueFilter.getValue().getBinaryV(), true);
    }
  }

  /** 是不是两列之间的非等值比较（如 {@code a < b}、{@code a LIKE b}）。 */
  private static boolean isNonEqualityPathFilter(Filter filter) {
    return filter.getType() == FilterType.Path && !isEqualityOp(((PathFilter) filter).getOp());
  }

  /** 是不是常量为 BINARY 的范围比较或 LIKE。这类条件按字符串比较对编码值不成立，生成 Flux 时要放宽为“满足条件或者是编码值”，即只能做超集下推。 */
  private static boolean isSuperSet(Filter filter) {
    if (filter.getType() != FilterType.Value) {
      return false;
    }
    ValueFilter valueFilter = (ValueFilter) filter;
    return valueFilter.getValue().getDataType() == DataType.BINARY
        && !isEqualityOp(valueFilter.getOp());
  }

  /** 是不是等于或不等于。编码是一一对应的，所以按编码后的字符串判断相等仍然正确，不需要特殊处理。 */
  private static boolean isEqualityOp(Op op) {
    switch (op) {
      case E:
      case E_AND:
      case NE:
      case NE_AND:
        return true;
      default:
        return false;
    }
  }

  public static String toString(Filter filter) {
    if (filter == null) {
      return "";
    }
    switch (filter.getType()) {
      case And:
        return toString((AndFilter) filter);
      case Or:
        return toString((OrFilter) filter);
      case Not:
        return toString((NotFilter) filter);
      case Value:
        return toString((ValueFilter) filter);
      case Key:
        return toString((KeyFilter) filter);
      case Path:
        return toString((PathFilter) filter);
      case In:
        return toString((InFilter) filter);
      default:
        return "";
    }
  }

  private static String toString(AndFilter filter) {
    StringBuilder sb = new StringBuilder();
    for (Filter child : filter.getChildren()) {
      String filterStr = toString(child);
      if (!filterStr.isEmpty()) {
        sb.append(toString(child)).append(" and ");
      }
    }

    if (sb.length() == 0) {
      return "";
    }

    return "(" + sb.substring(0, sb.length() - 4) + ")";
  }

  private static String toString(NotFilter filter) {
    return "not " + toString(filter.getChild());
  }

  private static String toString(KeyFilter filter) {
    return "r[\"_time\"] "
        + Op.op2StrWithoutAndOr(filter.getOp())
        + " time(v: "
        + filter.getValue()
        + ")";
  }

  private static String toString(ValueFilter filter) {
    // path 获取的是 table.field，需要删掉.前面的table名。
    InfluxDBSchema schema = new InfluxDBSchema(filter.getPath());
    String path = FluxUtils.escapeStringLiteral(schema.getField());

    String rawValue;
    if (filter.getValue().getDataType() == DataType.BINARY) {
      // 只有 BINARY 类型才调用 getBinaryVAsString
      rawValue = filter.getValue().getBinaryVAsString();
    } else {
      // 其他类型（数值、布尔等）直接转 String
      rawValue = filter.getValue().getValue().toString();
    }

    String predicate;
    switch (filter.getOp()) {
      case LIKE:
      case LIKE_AND:
        // SQL的正则匹配需要全部匹配，但InfluxDB可以部分匹配，所以需要在最后加上$以保证匹配全部字符串。
        predicate = "r[\"" + path + "\"]  =~ /" + FluxUtils.escapeRegexRaw(rawValue) + "$/";
        break;
      case NOT_LIKE:
      case NOT_LIKE_AND:
        predicate = "r[\"" + path + "\"]  !~ /" + FluxUtils.escapeRegexRaw(rawValue) + "$/";
        break;
      default:
        predicate =
            "r[\""
                + path
                + "\"] "
                + Op.op2StrWithoutAndOr(filter.getOp())
                + " "
                + valueToString(filter.getValue());
    }
    if (isSuperSet(filter)) {
      // 编码值按字符串比较的结果不对，所以编码值一律返回，由内存过滤判断
      return "("
          + predicate
          + " or (exists r[\""
          + path
          + "\"] and r[\""
          + path
          + "\"] =~ "
          + ENCODED_REGEX
          + "))";
    }
    return predicate;
  }

  private static String toString(OrFilter filter) {
    StringBuilder sb = new StringBuilder();
    for (Filter child : filter.getChildren()) {
      String filterStr = toString(child);
      if (!filterStr.isEmpty()) {
        sb.append(toString(child)).append(" or ");
      }
    }

    if (sb.length() == 0) {
      return "";
    }

    return "(" + sb.substring(0, sb.length() - 4) + ")";
  }

  private static String toString(PathFilter filter) {
    // path 获取的是 table.field，需要删掉.前面的table名。
    InfluxDBSchema schemaA = new InfluxDBSchema(filter.getPathA());
    InfluxDBSchema schemaB = new InfluxDBSchema(filter.getPathB());
    String pathA = FluxUtils.escapeStringLiteral(schemaA.getField());
    String pathB = FluxUtils.escapeStringLiteral(schemaB.getField());

    return "r[\""
        + pathA
        + "\"] "
        + Op.op2StrWithoutAndOr(filter.getOp())
        + " r[\""
        + pathB
        + "\"]";
  }

  private static String toString(InFilter filter) {
    Set<Value> valueSet = filter.getValues();
    List<Filter> filters = new ArrayList<>();

    for (Value value : valueSet) {
      filters.add(new ValueFilter(filter.getPath(), Op.E, value));
    }
    if (filter.getInOp().isNotOp()) {
      return toString(new NotFilter(new OrFilter(filters)));
    }

    return toString(new OrFilter(filters));
  }

  private static String valueToString(Value value) {
    if (value.getDataType() == DataType.BINARY) {
      String encoded = BinaryValueUtils.encodeWithPrefix(value.getBinaryV(), true);
      return "\"" + FluxUtils.escapeStringLiteral(encoded) + "\"";
    }
    return value.toString();
  }
}
