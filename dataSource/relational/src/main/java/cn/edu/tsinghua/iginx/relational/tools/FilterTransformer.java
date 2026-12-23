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

import static cn.edu.tsinghua.iginx.relational.tools.Constants.*;

import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.relational.meta.AbstractRelationalMeta;
import cn.edu.tsinghua.iginx.relational.meta.JDBCMeta;
import cn.edu.tsinghua.iginx.thrift.DataType;
import java.util.stream.Collectors;

public class FilterTransformer {

  AbstractRelationalMeta relationalMeta;
  String engine;
  private final String keyColumn;

  public FilterTransformer(AbstractRelationalMeta relationalMeta) {
    this(relationalMeta, null);
  }

  public FilterTransformer(AbstractRelationalMeta relationalMeta, String keyTable) {
    this.relationalMeta = relationalMeta;
    this.engine = ((JDBCMeta) relationalMeta).getStorageEngineMeta().getExtraParams().get("engine");
    this.keyColumn =
        keyTable == null
            ? getQuotName(KEY_NAME)
            : RelationSchema.getQuoteFullName(keyTable, KEY_NAME, relationalMeta.getQuote());
  }

  public String toString(Filter filter) {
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
      case Bool:
        return toString((BoolFilter) filter);
      case In:
        return toString((InFilter) filter);
      default:
        return "";
    }
  }

  private String toString(AndFilter filter) {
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

  private String toString(BoolFilter filter) {
    // Oracle（23ai 之前）与 Dameng 不支持布尔字面量作为条件
    return filter.isTrue() ? "1=1" : "1=0";
  }

  private String toString(NotFilter filter) {
    return "not " + toString(filter.getChild());
  }

  private String toString(KeyFilter filter) {
    String op =
        Op.op2StrWithoutAndOr(filter.getOp())
            .replace("==", "="); // postgresql does not support "==" but uses "=" instead
    return keyColumn + " " + op + " " + filter.getValue();
  }

  private String toString(ValueFilter filter) {
    RelationSchema schema = new RelationSchema(filter.getPath(), relationalMeta.getQuote());
    String path = schema.getQuoteFullName();
    Object value;
    switch (filter.getOp()) {
      case LIKE:
      case LIKE_AND:
        value =
            "'^"
                + SqlStringUtils.escapeSqlSingleQuotedLiteral(
                    filter.getValue().getBinaryVAsString(),
                    relationalMeta.isStringLiteralBackslashEscape())
                + "$"
                + "'";
        return String.format(relationalMeta.getRegexp(), path, value);
      case NOT_LIKE:
      case NOT_LIKE_AND:
        value =
            "'^"
                + SqlStringUtils.escapeSqlSingleQuotedLiteral(
                    filter.getValue().getBinaryVAsString(),
                    relationalMeta.isStringLiteralBackslashEscape())
                + "$"
                + "'";
        return String.format(relationalMeta.getNotRegexp(), path, value);
      default:
        // postgresql does not support "==" but uses "=" instead
        String op = Op.op2StrWithoutAndOr(filter.getOp()).replace("==", "=");
        if (filter.getValue().getDataType() == DataType.BINARY) {
          value =
              "'"
                  + SqlStringUtils.escapeSqlSingleQuotedLiteral(
                      filter.getValue().getBinaryVAsString(),
                      relationalMeta.isStringLiteralBackslashEscape())
                  + "'";
        } else if (!relationalMeta.isSupportBooleanType()
            && filter.getValue().getDataType() == DataType.BOOLEAN) {
          value = filter.getValue().getBoolV() ? "1" : "0";
        } else {
          value = filter.getValue().getValue();
        }
        return path + " " + op + " " + value;
    }
  }

  private String toString(OrFilter filter) {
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

  private String toString(PathFilter filter) {
    RelationSchema schemaA = new RelationSchema(filter.getPathA(), relationalMeta.getQuote());
    RelationSchema schemaB = new RelationSchema(filter.getPathB(), relationalMeta.getQuote());
    String pathA = schemaA.getQuoteFullName();
    String pathB = schemaB.getQuoteFullName();

    String op =
        Op.op2StrWithoutAndOr(filter.getOp())
            .replace("==", "="); // postgresql does not support "==" but uses "=" instead

    return pathA + " " + op + " " + pathB;
  }

  private String toString(InFilter filter) {
    RelationSchema schema = new RelationSchema(filter.getPath(), relationalMeta.getQuote());
    String path = schema.getQuoteFullName();
    String op = filter.getInOp().isNotOp() ? "not in" : "in";
    String values =
        "("
            + filter.getValues().stream()
                .map(
                    value -> {
                      if (value.getDataType() == DataType.BINARY) {
                        return "'"
                            + SqlStringUtils.escapeSqlSingleQuotedLiteral(
                                value.getBinaryVAsString(),
                                relationalMeta.isStringLiteralBackslashEscape())
                            + "'";
                      } else if (!relationalMeta.isSupportBooleanType()
                          && value.getDataType() == DataType.BOOLEAN) {
                        return value.getBoolV() ? "1" : "0";
                      } else {
                        return value.getValue().toString();
                      }
                    })
                .collect(Collectors.joining(","))
            + ")";
    return path + " " + op + " " + values;
  }

  private String getQuotName(String name) {
    return SqlStringUtils.wrapWithQuotedContent(name, relationalMeta.getQuote());
  }
}
