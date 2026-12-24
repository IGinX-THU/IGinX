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
package cn.edu.tsinghua.iginx.rest;

import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.utils.JobFromYAML;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import cn.edu.tsinghua.iginx.utils.TaskFromYAML;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** JSON request bodies of {@link SessionResource}. Invalid ones raise IllegalArgumentException. */
final class SessionPayloads {

  static final ObjectMapper MAPPER =
      JsonMapper.builder()
          .enable(MapperFeature.ACCEPT_CASE_INSENSITIVE_ENUMS)
          .enable(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS)
          .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
          .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
          .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
          .build();

  private SessionPayloads() {}

  static <T> T parse(InputStream body, Class<T> type) throws IOException {
    T payload = MAPPER.readValue(body, type);
    require(payload != null, "The request body must be a JSON object");
    return payload;
  }

  static void require(boolean condition, String message) {
    if (!condition) throw new IllegalArgumentException(message);
  }

  private static <T> List<T> requireList(List<T> list, String name) {
    require(list != null && !list.isEmpty(), "\"" + name + "\" must be a nonempty array");
    require(!list.contains(null), "\"" + name + "\" must not contain null");
    return list;
  }

  private static String requireText(String text, String name) {
    require(text != null && !text.trim().isEmpty(), "\"" + name + "\" must not be empty");
    return text;
  }

  static final class Sql {
    public String statement;
    public int fetchSize = 1000;

    Sql validate() {
      requireText(statement, "statement");
      require(fetchSize > 0, "\"fetchSize\" must be positive");
      return this;
    }
  }

  static final class DeleteColumns {
    public List<String> paths;
    public List<Map<String, List<String>>> tags;
    public TagFilterType tagFilterType;

    DeleteColumns validate() {
      requireList(paths, "paths");
      return this;
    }
  }

  static final class LastQuery {
    public List<String> paths;
    public long startKey;
    public List<Map<String, List<String>>> tags;
    public TagFilterType tagFilterType;
    public TimePrecision timePrecision;

    LastQuery validate() {
      requireList(paths, "paths");
      return this;
    }
  }

  static final class CurveMatch {
    public List<String> paths;
    public Long startKey;
    public Long endKey;
    public List<Double> curveQuery;
    public long curveUnit;

    CurveMatch validate() {
      requireList(paths, "paths");
      requireList(curveQuery, "curveQuery");
      require(startKey != null && endKey != null, "\"startKey\" and \"endKey\" are required");
      require(startKey <= endKey, "\"startKey\" must not exceed \"endKey\"");
      require(curveUnit > 0, "\"curveUnit\" must be positive");
      return this;
    }
  }

  static final class NewUser {
    public String username;
    public String password;
    public Set<AuthType> auths;

    NewUser validate() {
      requireText(username, "username");
      requireText(password, "password");
      require(auths != null && !auths.contains(null), "\"auths\" must be an array of permissions");
      return this;
    }
  }

  static final class UserChange {
    public String password;
    public Set<AuthType> auths;

    UserChange validate() {
      require(password != null || auths != null, "\"password\" or \"auths\" is required");
      if (password != null) requireText(password, "password");
      require(auths == null || !auths.contains(null), "\"auths\" must not contain null");
      return this;
    }
  }

  static final class Engine {
    public String ip;
    public int port;
    public StorageEngineType type;
    public Map<String, String> extraParams = new HashMap<>();
    public String schemaPrefix = "";
    public String dataPrefix = "";
  }

  static final class NewEngines {
    public List<Engine> storageEngines;

    List<StorageEngine> toThrift() {
      List<StorageEngine> engines = new ArrayList<>();
      for (Engine engine : requireList(storageEngines, "storageEngines")) {
        requireText(engine.ip, "ip");
        require(
            engine.type != null && engine.type != StorageEngineType.unknown,
            "\"type\" must be a storage engine type");
        require(engine.extraParams != null, "\"extraParams\" must be an object");
        require(
            engine.schemaPrefix.isEmpty() && engine.dataPrefix.isEmpty(),
            "Set schema_prefix and data_prefix in \"extraParams\"");
        engines.add(new StorageEngine(engine.ip, engine.port, engine.type, engine.extraParams));
      }
      return engines;
    }
  }

  static final class RemovedEngines {
    public List<Engine> storageEngines;
    public boolean forAllIginx;

    List<RemovedStorageEngineInfo> toThrift() {
      List<RemovedStorageEngineInfo> engines = new ArrayList<>();
      for (Engine engine : requireList(storageEngines, "storageEngines")) {
        requireText(engine.ip, "ip");
        engines.add(
            new RemovedStorageEngineInfo(
                engine.ip,
                engine.port,
                Objects.toString(engine.schemaPrefix, ""),
                Objects.toString(engine.dataPrefix, "")));
      }
      return engines;
    }
  }

  enum Layout {
    ROW,
    COLUMN
  }

  static final class Records {
    public Layout layout = Layout.ROW;
    public boolean aligned;
    public List<String> paths;
    public List<DataType> dataTypes;
    public long[] keys;
    public JsonNode[][] values;
    public List<Map<String, String>> tags;
    public TimePrecision timePrecision;

    /** Checks all dimensions and converts the values; the result has the layout of the request. */
    Object[][] toValues() {
      requireList(paths, "paths");
      requireList(dataTypes, "dataTypes");
      require(layout != null, "\"layout\" must be row or column");
      require(
          StringUtils.allHasMoreThanOneSubPath(paths),
          "Every path must have at least two levels, such as \"a.b\"");
      require(paths.size() == dataTypes.size(), "\"paths\" and \"dataTypes\" differ in length");
      require(
          tags == null || tags.isEmpty() || tags.size() == paths.size(),
          "\"paths\" and \"tags\" differ in length");
      require(keys != null && keys.length > 0, "\"keys\" must be a nonempty array");
      require(values != null, "\"values\" must be an array of arrays");
      boolean byRow = layout == Layout.ROW;
      int outer = byRow ? keys.length : paths.size();
      int inner = byRow ? paths.size() : keys.length;
      require(values.length == outer, "\"values\" must contain " + outer + " arrays");
      Object[][] result = new Object[outer][inner];
      for (int i = 0; i < outer; i++) {
        require(
            values[i] != null && values[i].length == inner,
            "values[" + i + "] must contain " + inner + " elements");
        for (int j = 0; j < inner; j++) {
          result[i][j] = toValue(values[i][j], dataTypes.get(byRow ? j : i), i, j);
          require(
              !aligned || result[i][j] != null,
              "values[" + i + "][" + j + "] is null, but the records are declared as aligned");
        }
      }
      return result;
    }

    private static Object toValue(JsonNode node, DataType type, int i, int j) {
      if (node == null || node.isNull()) return null;
      switch (type) {
        case BOOLEAN:
          if (node.isBoolean()) return node.booleanValue();
          break;
        case INTEGER:
          if (node.isIntegralNumber() && node.canConvertToInt()) return node.intValue();
          break;
        case LONG:
          if (node.isIntegralNumber() && node.canConvertToLong()) return node.longValue();
          break;
        case FLOAT:
          Double number = toDouble(node);
          if (number != null) return number.floatValue();
          break;
        case DOUBLE:
          number = toDouble(node);
          if (number != null) return number;
          break;
        case BINARY:
          if (node.isTextual()) return node.textValue().getBytes(StandardCharsets.UTF_8);
          break;
        default:
          break;
      }
      throw new IllegalArgumentException("values[" + i + "][" + j + "] is not a valid " + type);
    }

    /** JSON has no literals for the special numbers; responses spell them as these strings too. */
    private static Double toDouble(JsonNode node) {
      if (node.isNumber()) return node.doubleValue();
      switch (node.asText()) {
        case "NaN":
          return Double.NaN;
        case "Infinity":
          return Double.POSITIVE_INFINITY;
        case "-Infinity":
          return Double.NEGATIVE_INFINITY;
        default:
          return null;
      }
    }
  }

  /** The body has the same structure as the YAML file of COMMIT TRANSFORM JOB. */
  static JobFromYAML parseJob(InputStream body) throws IOException {
    JobFromYAML job = parse(body, JobFromYAML.class);
    if (job.getExportType() == null) job.setExportType("none");
    for (TaskFromYAML task : requireList(job.getTaskList(), "taskList")) {
      requireText(task.getTaskType(), "taskType");
      if (task.getTaskType().equalsIgnoreCase("sql")) {
        requireList(task.getSqlList(), "sqlList");
      } else {
        requireText(task.getPyTaskName(), "pyTaskName");
        requireText(task.getDataFlowType(), "dataFlowType");
      }
    }
    if (job.getExportType().equalsIgnoreCase("file"))
      requireText(job.getExportFile(), "exportFile");
    return job;
  }
}
