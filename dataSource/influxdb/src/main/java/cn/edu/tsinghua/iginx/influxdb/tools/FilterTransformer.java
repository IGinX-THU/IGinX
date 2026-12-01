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
   * BINARY 常量的范围比较与正则匹配会下推为超集（见 {@link #toString(ValueFilter)}），外层的 NOT 会把超集反转成子集，因此先消除 NOT。以下谓词替换为
   * true：
   *
   * <ul>
   *   <li>正则匹配的常量不是文本：无法写成 Flux 字符串；
   *   <li>范围比较的常量会被编码：编码值与明文按字符串比较的结果与字节序不一致；
   *   <li>非等值的 PathFilter：两侧可能一侧明文一侧编码，同样无法按字符串比较。
   * </ul>
   */
  public static Filter prepareBinaryFilter(Filter filter) {
    if (filter == null
        || !LogicalFilterUtils.containsMatch(
            filter, f -> isSuperSet(f) || isNonEqualityPathFilter(f))) {
      return filter;
    }
    return LogicalFilterUtils.superSetPushDown(filter.copy(), FilterTransformer::isUnsupported);
  }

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

  private static boolean isNonEqualityPathFilter(Filter filter) {
    return filter.getType() == FilterType.Path && !isEqualityOp(((PathFilter) filter).getOp());
  }

  private static boolean isSuperSet(Filter filter) {
    if (filter.getType() != FilterType.Value) {
      return false;
    }
    ValueFilter valueFilter = (ValueFilter) filter;
    return valueFilter.getValue().getDataType() == DataType.BINARY
        && !isEqualityOp(valueFilter.getOp());
  }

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
      // 编码值按字符串参与比较时语义不对，全部交给内存过滤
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
