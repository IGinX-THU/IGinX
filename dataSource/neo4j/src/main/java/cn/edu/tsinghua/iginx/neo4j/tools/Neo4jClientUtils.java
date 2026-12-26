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
package cn.edu.tsinghua.iginx.neo4j.tools;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.DOT;
import static cn.edu.tsinghua.iginx.neo4j.tools.Constants.DATABASE_PREFIX;
import static cn.edu.tsinghua.iginx.neo4j.tools.Constants.IDENTITY_PROPERTY_NAME;
import static cn.edu.tsinghua.iginx.neo4j.tools.DataTransformer.fromStringDataType;
import static cn.edu.tsinghua.iginx.neo4j.tools.FilterUtils.expandFilter;
import static cn.edu.tsinghua.iginx.neo4j.tools.Neo4jSchema.getQuoteName;
import static cn.edu.tsinghua.iginx.neo4j.tools.RegexEscaper.escapeRegex;
import static cn.edu.tsinghua.iginx.neo4j.tools.TagKVUtils.splitFullName;
import static org.neo4j.driver.Values.parameters;

import cn.edu.tsinghua.iginx.engine.logical.utils.LogicalFilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Filter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.InFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.Op;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.PathFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.ValueFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.neo4j.Neo4jStorage;
import cn.edu.tsinghua.iginx.neo4j.entity.Column;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.*;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.neo4j.driver.Record;
import org.neo4j.driver.Result;
import org.neo4j.driver.Session;
import org.neo4j.driver.internal.value.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** @description : Neo4j 数据库操作工具类 */
public class Neo4jClientUtils {
  private static final Logger LOGGER = LoggerFactory.getLogger(Neo4jStorage.class);

  public static boolean checkConstraintExists(Session session, String label, String property) {
    Result result =
        session.run(
            "SHOW CONSTRAINTS WHERE type = 'UNIQUENESS' AND labelsOrTypes = [$label] AND properties = [$property]",
            parameters("label", label, "property", property));
    return result.hasNext();
  }

  public static boolean checkAndCreateUniqueConstraint(
      Session session, String label, String property) {
    boolean exists = checkConstraintExists(session, label, property); // 如果有结果返回，说明约束已存在
    if (!exists) {
      String query =
          String.format(
              "CREATE CONSTRAINT FOR (n:%s) REQUIRE n.%s IS UNIQUE",
              getQuoteName(label), getQuoteName(property));
      try {
        Result result = session.run(query);
        result.consume(); // 确保操作完成
        return true;
      } catch (Exception e) {
        return false;
      }
    }
    return true;
  }

  public static boolean bulkInsert(
      Session session, String label, String idProperty, Collection<Map<String, Object>> nodes) {
    try {
      // 批量插入数据（使用 UNWIND + MERGE 防止重复）
      String insertQuery =
          String.format(
              "UNWIND $nodes AS node "
                  + "MERGE (n:%s {%s: node.%s}) "
                  + "ON CREATE SET n += node.properties "
                  + "ON MATCH SET n += node.properties",
              getQuoteName(label), idProperty, idProperty);
      Map<String, Object> params = new HashMap();
      params.put(
          "nodes",
          nodes.stream()
              .map(
                  node -> {
                    Map<String, Object> map = new HashMap<>();
                    map.put(idProperty, node.get(idProperty));
                    map.put("properties", node);
                    return map;
                  })
              .collect(Collectors.toList()));

      session.run(insertQuery, params).consume();
      LOGGER.info("bulk insert " + label + "success : " + nodes.size());
      return true;
    } catch (Exception e) {
      LOGGER.error("bulk insert error: ", e);
      return false;
    }
  }

  public static Map<String, Map<String, String>> determinePaths(
      Session session,
      Collection<String> patterns,
      TagFilter tagFilter,
      String databaseName,
      boolean dummyOnly) {
    return filterByTags(
        splitAndMergeQueryPatterns(session, patterns, databaseName, dummyOnly), tagFilter);
  }

  public static Map<String, Map<String, String>> determineDeletePaths(
      Session session, Collection<String> patterns, TagFilter tagFilter, String databaseName) {
    if (patterns == null || patterns.isEmpty()) {
      return Collections.emptyMap();
    }
    return filterByTags(
        splitAndMergeQueryPatterns(session, patterns, databaseName, false, true), tagFilter);
  }

  private static Map<String, Map<String, String>> filterByTags(
      Map<String, Map<String, String>> labelToProperties, TagFilter tagFilter) {
    Map<String, Map<String, String>> result = new HashMap<>();

    // iterate labels
    for (Map.Entry<String, Map<String, String>> entry : labelToProperties.entrySet()) {
      // iterate properties
      for (Map.Entry<String, String> entry1 : entry.getValue().entrySet()) {
        Pair<String, Map<String, String>> propertyToTags =
            splitFullName(entry.getKey() + DOT + entry1.getKey());
        if (tagFilter != null
            && !cn.edu.tsinghua.iginx.engine.physical.storage.utils.TagKVUtils.match(
                propertyToTags.getV(), tagFilter)) {
          continue;
        }
        result
            .computeIfAbsent(entry.getKey(), k -> new HashMap<>())
            .computeIfAbsent(entry1.getKey(), k -> entry1.getValue());
      }
    }
    return result;
  }

  public static Map<String, Map<String, String>> splitAndMergeQueryPatterns(
      Session session, Collection<String> patterns, String databaseName, boolean dummyOnly) {
    return splitAndMergeQueryPatterns(session, patterns, databaseName, dummyOnly, false);
  }

  // Schema lookup deliberately uses a prefix regex for tag suffixes. DELETE needs a full match.
  static Predicate<LabelProperty> deletePathMatcher(String databaseName, String pattern) {
    String prefix = databaseName + DOT;
    Predicate<String> matches = cn.edu.tsinghua.iginx.utils.StringUtils.toColumnMatcher(pattern);
    return column -> {
      String label = column.getLabelName();
      String property = splitFullName(column.getPropertyName()).getK();
      return label.startsWith(prefix)
          && matches.test(label.substring(prefix.length()) + DOT + property);
    };
  }

  private static Map<String, Map<String, String>> splitAndMergeQueryPatterns(
      Session session,
      Collection<String> patterns,
      String databaseName,
      boolean dummyOnly,
      boolean forDelete) {
    // label name -> (property names -> property type)
    // 1 -> n
    Map<String, Map<String, String>> labelToProperties = new HashMap<>();
    String label;
    String property;

    if (patterns == null || patterns.isEmpty()) {
      patterns = new ArrayList<>();
      patterns.add("*");
    }

    String prefix =
        org.apache.commons.lang3.StringUtils.isEmpty(databaseName)
            ? "(unit.*\\.)?"
            : databaseName + "\\" + DOT;
    for (String pattern : patterns) {
      if (pattern.equals("*") || pattern.equals("*.*")) {
        label = prefix + ".*";
        property = ".*";
      } else if (pattern.split("\\" + DOT).length == 1) { // REST 查询的路径中可能不含 .
        label = prefix + escapeRegex(pattern).replace("\\*", ".*");
        property = ".*";
      } else {
        Neo4jSchema schema = new Neo4jSchema(pattern, false);
        label = schema.getLabelName();
        property = schema.getPropertyName();
        boolean propertyEqualsStar = property.startsWith("*");
        boolean labelContainsStar = label.contains("*");
        label = escapeRegex(label).replace("\\*", ".*");
        if (propertyEqualsStar && !label.endsWith("*")) {
          label = label + "(\\..+)?";
        }
        label = prefix + label;
        property = escapeRegex(property).replace("\\*", ".*");
      }

      if (!property.endsWith("*")) {
        property += ".*"; // 匹配 tagKV
      }

      Map<String, String> keyPropertyMap = new HashMap<>();
      Predicate<LabelProperty> matches =
          forDelete ? deletePathMatcher(databaseName, pattern) : column -> true;
      List<LabelProperty> columnFieldList = getProperties(session, label, property);
      for (LabelProperty labelProperty : columnFieldList) {
        if (!matches.test(labelProperty)) {
          continue;
        }
        String curlabelName = validateLabelName(labelProperty.getLabelName());

        if (dummyOnly && !isDummy(curlabelName)) {
          continue;
        }
        if (!keyPropertyMap.containsKey(curlabelName)) {
          String keyProperty = getUniqueConstraintName(session, curlabelName);
          keyPropertyMap.put(curlabelName, keyProperty);
        }

        String curPropertyNames = validatePropertyName(labelProperty.getPropertyName());
        if (curPropertyNames.equals(IDENTITY_PROPERTY_NAME)) {
          continue;
        }
        if (keyPropertyMap.get(curlabelName) != null
            && keyPropertyMap.get(curlabelName).equals(curPropertyNames)) {
          continue;
        }
        labelToProperties
            .computeIfAbsent(curlabelName, k -> new HashMap<>())
            .put(curPropertyNames, labelProperty.getPropertyType());
      }
    }
    return labelToProperties;
  }

  public static String trimPrefix(String labelName) {
    return labelName.replaceFirst("^" + DATABASE_PREFIX + "[^\\.]*\\.", "");
  }

  public static boolean isDummy(String labelName) {
    return !labelName.startsWith(DATABASE_PREFIX);
  }

  public static String validateLabelName(String labelName) {
    return labelName
        .replaceFirst("^\"", "")
        .replaceFirst("\"$", "")
        .replaceFirst("^:`", "")
        .replaceFirst("`$", "");
  }

  public static String validatePropertyName(String propertyName) {
    return propertyName.replaceFirst("^\"", "").replaceFirst("\"$", "");
  }

  public static List<LabelProperty> getProperties(
      Session session, final String labelPattern, final String propertyPattern) {
    try {
      String query =
          "CALL db.schema.nodeTypeProperties() "
              + "YIELD nodeType, propertyName, propertyTypes "
              + "WHERE nodeType =~ $labelPattern and propertyName=~ $propertyPattern "
              + "RETURN DISTINCT nodeType as labelName, propertyName AS propertyName, propertyTypes AS propertyType";
      List<Record> records =
          session.readTransaction(
              tx -> {
                Result result =
                    tx.run(
                        query,
                        parameters(
                            "labelPattern",
                            ":" + getQuoteName(labelPattern),
                            "propertyPattern",
                            (propertyPattern)));
                return result.list();
              });

      List<LabelProperty> list = new ArrayList<>();
      for (Record record : records) {
        list.add(
            new LabelProperty(
                validateLabelName(record.get("labelName").asString()),
                validatePropertyName(record.get("propertyName").asString()),
                record.get("propertyType").asList().get(0).toString()));
      }

      return list;
    } catch (Exception e) {
      throw new IllegalStateException("Failed to resolve Neo4j properties", e);
    }
  }

  public static String getUniqueConstraintName(Session session, String label) {
    try {
      String query = "SHOW CONSTRAINTS WHERE type = 'UNIQUENESS' AND labelsOrTypes = [$label] ";
      List<Record> records =
          session.readTransaction(
              tx -> {
                Result result = tx.run(query, parameters("label", label));
                return result.list();
              });
      if (records.isEmpty()) {
        return null;
      }
      // SHOW CONSTRAINTS takes a literal label, whereas getProperties takes a regex.
      List<LabelProperty> propertiesList = getProperties(session, escapeRegex(label), ".*");
      Map<String, String> properties = new HashMap<>();
      for (LabelProperty labelProperty : propertiesList) {
        properties.put(labelProperty.getPropertyName(), labelProperty.getPropertyType());
      }
      for (Record record : records) {
        String property = record.get("properties").asList().get(0).toString();
        if ("Long".equalsIgnoreCase(properties.get(property))) {
          return property;
        }
      }
      return null;
    } catch (Exception e) {
      throw new IllegalStateException("Failed to identify Neo4j key for " + label, e);
    }
  }

  public static List<Column> query(
      Session session,
      String label,
      Map<String, String> properties,
      Filter filter,
      boolean isDummy,
      String storageUnit) {
    try {
      String expr = "";
      String quotedLabel = getQuoteName(label);
      Map<String, Map<String, String>> labelToProperties = new HashMap<>();
      labelToProperties.put(label, properties);

      String keyProperty = null;
      if (isDummy) {
        keyProperty = getUniqueConstraintName(session, label);
      }

      if (isDummy) {
        if (keyProperty == null) {
          expr =
              new FilterTransformer("id(" + quotedLabel + ")", storageUnit, label)
                  .toString(pushDownFilter(filter, labelToProperties));
        } else {
          expr =
              new FilterTransformer(
                      quotedLabel + "." + getQuoteName(keyProperty), storageUnit, label)
                  .toString(pushDownFilter(filter, labelToProperties));
        }
      } else {
        expr =
            new FilterTransformer(
                    quotedLabel + "." + getQuoteName(IDENTITY_PROPERTY_NAME), storageUnit, label)
                .toString(pushDownFilter(filter, labelToProperties));
      }
      if (StringUtils.isNotEmpty(expr)) {
        expr = "WHERE " + expr + " ";
      }

      StringBuilder r = new StringBuilder();
      if (isDummy) {
        if (keyProperty == null) {
          r.append("id(" + quotedLabel + ") as ").append(IDENTITY_PROPERTY_NAME);
        } else {
          r.append(quotedLabel)
              .append(".")
              .append(getQuoteName(keyProperty))
              .append(" as ")
              .append(IDENTITY_PROPERTY_NAME);
          properties.remove(keyProperty);
        }
      } else {
        r.append(quotedLabel)
            .append(".")
            .append(getQuoteName(IDENTITY_PROPERTY_NAME))
            .append(" as ")
            .append(IDENTITY_PROPERTY_NAME);
        properties.remove(IDENTITY_PROPERTY_NAME);
      }
      for (String property : properties.keySet()) {
        r.append(",")
            .append(quotedLabel)
            .append(".")
            .append(getQuoteName(property))
            .append(" as ")
            .append(getQuoteName(property));
      }

      String query = "Match (" + quotedLabel + ":" + quotedLabel + ") " + expr + "RETURN " + r;
      LOGGER.info("query: {}", query);
      List<Record> records =
          session.readTransaction(
              tx -> {
                Result result = tx.run(query);
                return result.list();
              });

      List<Column> columns = new ArrayList<>();
      for (String property : properties.keySet()) {
        String pathName = label + DOT + property;
        DataType type = fromStringDataType(properties.get(property).toUpperCase());
        Map<Long, Object> data = new HashMap<>();
        for (Record record : records) {
          if (record.get(property) != null
              && !record.get(property).isNull()
              && !(record.get(property) instanceof NullValue)) {
            data.put(record.get(IDENTITY_PROPERTY_NAME).asLong(), transform(record.get(property)));
          }
        }
        Column c = new Column(trimPrefix(pathName), type, data);
        columns.add(c);
      }

      return columns;
    } catch (Exception e) {
      throw new IllegalStateException("Failed to read Neo4j columns", e);
    }
  }

  public static List<Column> query(
      Session session,
      Map<String, Map<String, String>> labelToProperties,
      Filter filter,
      boolean isDummy,
      String storageUnit) {
    try {
      if (labelToProperties.isEmpty()) {
        return new ArrayList<>();
      }

      StringBuilder call = new StringBuilder();
      StringBuilder collect = new StringBuilder(" WITH ");
      StringBuilder unwind = new StringBuilder(" UNWIND apoc.coll.toSet([x IN ");
      StringBuilder with = new StringBuilder(" WITH ").append(IDENTITY_PROPERTY_NAME).append(",");
      StringBuilder ret = new StringBuilder(" RETURN ").append(IDENTITY_PROPERTY_NAME);

      for (Map.Entry<String, Map<String, String>> entry : labelToProperties.entrySet()) {
        String label = entry.getKey();
        Map<String, String> propertyMap = entry.getValue();
        String quotedLabel = getQuoteName(label);

        String keyProperty = null;
        if (isDummy) {
          keyProperty = getUniqueConstraintName(session, label);
        }

        call.append("CALL { MATCH (")
            .append(quotedLabel)
            .append(':')
            .append(quotedLabel)
            .append(") RETURN ")
            .append(quotedLabel)
            .append(" } ");
        unwind.append(quotedLabel).append('+');
        with.append("[x IN ")
            .append(quotedLabel)
            .append(" WHERE x.")
            .append(IDENTITY_PROPERTY_NAME)
            .append("=")
            .append(IDENTITY_PROPERTY_NAME)
            .append("|x.")
            .append(quotedLabel)
            .append("][0] AS ")
            .append(quotedLabel)
            .append(",");

        if (isDummy) {
          if (keyProperty == null) {
            collect
                .append("collect({")
                .append(IDENTITY_PROPERTY_NAME)
                .append(": ")
                .append("id(" + quotedLabel + "),");
          } else {
            propertyMap.remove(keyProperty);
            collect
                .append("collect({")
                .append(IDENTITY_PROPERTY_NAME)
                .append(": ")
                .append(quotedLabel)
                .append(".`")
                .append(keyProperty)
                .append("`,");
          }
        } else {
          propertyMap.remove(keyProperty);
          collect
              .append("collect({")
              .append(IDENTITY_PROPERTY_NAME)
              .append(": ")
              .append(quotedLabel)
              .append(DOT)
              .append(IDENTITY_PROPERTY_NAME)
              .append(",");
        }
        collect
            .append(quotedLabel)
            .append(": ")
            .append(quotedLabel)
            .append("}) AS ")
            .append(quotedLabel)
            .append(",");

        for (String property : propertyMap.keySet()) {
          ret.append(',')
              .append(quotedLabel)
              .append(DOT)
              .append(getQuoteName(property))
              .append(" AS ")
              .append(getQuoteName(label + "." + property));
        }
      }

      filter = filter.copy();
      FilterTransformer filterTransformer =
          new FilterTransformer(IDENTITY_PROPERTY_NAME, storageUnit, null);
      filter = pushDownFilter(filter, labelToProperties);
      String filterStr = filterTransformer.toString(filter);

      String where = filterStr.isEmpty() ? "" : " WHERE " + filterStr;

      String query =
          call
              + collect.substring(0, collect.length() - 1)
              + unwind.substring(0, unwind.length() - 1)
              + "| x.NEO4JID]) AS NEO4JID "
              + with.substring(0, with.length() - 1)
              + where
              + ret;

      LOGGER.info("query: {}", query);
      List<Record> records =
          session.readTransaction(
              tx -> {
                Result result = tx.run(query);
                return result.list();
              });

      List<Column> columns = new ArrayList<>();

      for (Map.Entry<String, Map<String, String>> entry : labelToProperties.entrySet()) {
        String label = entry.getKey();
        for (Map.Entry<String, String> property : entry.getValue().entrySet()) {
          String pathName = label + DOT + property.getKey();
          DataType type = fromStringDataType(property.getValue().toUpperCase());
          Map<Long, Object> data = new HashMap<>();
          for (Record record : records) {
            if (record.get(pathName) != null
                && !record.get(pathName).isNull()
                && !(record.get(pathName) instanceof NullValue)) {
              data.put(
                  record.get(IDENTITY_PROPERTY_NAME).asLong(), transform(record.get(pathName)));
            }
          }
          Column c = new Column(trimPrefix(pathName), type, data);
          columns.add(c);
        }
      }

      return columns;
    } catch (Exception e) {
      throw new IllegalStateException("Failed to read Neo4j columns", e);
    }
  }

  private static Filter pushDownFilter(
      Filter filter, Map<String, Map<String, String>> labelToProperties) {
    return LogicalFilterUtils.superSetPushDownIfMatch(
        expandFilter(filter, labelToProperties), Neo4jClientUtils::isUnsupportedFilter);
  }

  /**
   * 判断一个原子条件能否直接下推给 Neo4j，返回 true 表示不能（下推时换成 true，由 IGinX 在内存中过滤）。
   *
   * <p>BINARY 列在 Neo4j 里字符串存成 String、二进制存成 byte[]，同一列两种都可能有。Cypher 在两种类型之间做范围比较或正则匹配时返回 null，
   * 不等于的结果也和 IGinX 不一致，所以 BINARY 条件只下推“等于某个字符串”和“IN 一组字符串”；常量是二进制时一律不下推。两列之间的比较只下推等于。
   */
  private static boolean isUnsupportedFilter(Filter filter) {
    switch (filter.getType()) {
      case Value:
        ValueFilter valueFilter = (ValueFilter) filter;
        if (valueFilter.getValue().getDataType() != DataType.BINARY) {
          return false;
        }
        Op op = valueFilter.getOp();
        return LogicalFilterUtils.hasNonTextBinaryConstant(filter)
            || (op != Op.E && op != Op.E_AND);
      case In:
        InFilter inFilter = (InFilter) filter;
        boolean hasBinary =
            inFilter.getValues().stream().anyMatch(v -> v.getDataType() == DataType.BINARY);
        return hasBinary
            && (inFilter.getInOp().isNotOp()
                || LogicalFilterUtils.hasNonTextBinaryConstant(filter));
      case Path:
        Op pathOp = ((PathFilter) filter).getOp();
        return pathOp != Op.E && pathOp != Op.E_AND;
      default:
        return false;
    }
  }

  public static Object transform(Object value) {
    if (value instanceof org.neo4j.driver.internal.value.IntegerValue) {
      return ((IntegerValue) value).asLong();
    } else if (value instanceof org.neo4j.driver.internal.value.FloatValue) {
      return ((FloatValue) value).asDouble();
    } else if (value instanceof org.neo4j.driver.internal.value.BooleanValue) {
      return ((BooleanValue) value).asBoolean();
    } else if (value instanceof org.neo4j.driver.internal.value.StringValue) {
      return ((StringValue) value).asString();
    } else if (value instanceof org.neo4j.driver.internal.value.BytesValue) {
      return ((BytesValue) value).asByteArray();
    } else {
      return value.toString();
    }
  }

  public static boolean clearDatabase(Session session) {
    clearConstraint(session);
    String query =
        "CALL apoc.periodic.iterate(\"MATCH (n) RETURN n\", \"DETACH DELETE n\",  {batchSize: 5000})";
    LOGGER.info("query: {}", query);
    session.run(query).consume();
    return true;
  }

  public static void clearConstraint(Session session) {
    Result constraintsResult = session.run("SHOW CONSTRAINTS");

    constraintsResult.stream()
        .forEach(
            record -> {
              String constraintName = record.get("name").asString();
              String dropQuery = String.format("DROP CONSTRAINT %s", constraintName);

              try {
                session.run(dropQuery).consume();
              } catch (Exception e) {
              }
            });
  }

  public static boolean removeProperties(
      Session session, String label, Collection<String> properties) {
    if (properties == null || properties.size() < 1) return false;
    StringBuilder q =
        new StringBuilder("MATCH (n:").append(getQuoteName(label)).append(") REMOVE ");
    for (String property : properties) {
      q.append("n.").append(getQuoteName(property)).append(",");
    }
    q.deleteCharAt(q.length() - 1);
    LOGGER.info("query: {}", q);
    session.run(q.toString()).consume();
    return true;
  }

  public static boolean deleteByRange(
      Session session, String label, Collection<String> properties, KeyRange keyRange) {
    if (properties == null || properties.size() < 1) return false;
    StringBuilder q =
        new StringBuilder("MATCH (n:")
            .append(getQuoteName(label))
            .append(") WHERE n.")
            .append(IDENTITY_PROPERTY_NAME)
            .append(" >=")
            .append(keyRange.getActualBeginKey())
            .append(" AND n.")
            .append(IDENTITY_PROPERTY_NAME)
            .append(" <=")
            .append(keyRange.getActualEndKey())
            .append(" SET ");
    for (String property : properties) {
      q.append("n.").append(getQuoteName(property)).append("=null,");
    }
    q.deleteCharAt(q.length() - 1);
    LOGGER.info("query: {}", q);
    session.run(q.toString()).consume();
    return true;
  }
}
