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
package cn.edu.tsinghua.iginx.engine;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MAX_VAL;
import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MIN_VAL;

import cn.edu.tsinghua.iginx.conf.Config;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.SqlControl;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawDataType;
import cn.edu.tsinghua.iginx.engine.shared.exception.UncheckedExecutionException;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.*;
import cn.edu.tsinghua.iginx.sql.statement.*;
import cn.edu.tsinghua.iginx.sql.statement.select.UnarySelectStatement;
import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.thrift.TagFilterType;
import cn.edu.tsinghua.iginx.utils.Bitmap;
import cn.edu.tsinghua.iginx.utils.ByteUtils;
import cn.edu.tsinghua.iginx.utils.TimeUtils;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.stream.Collectors;

public class ContextBuilder {

  private static ContextBuilder instance;

  private static final Config config = ConfigDescriptor.getInstance().getConfig();

  private ContextBuilder() {}

  public static ContextBuilder getInstance() {
    if (instance == null) {
      synchronized (ContextBuilder.class) {
        if (instance == null) {
          instance = new ContextBuilder();
        }
      }
    }
    return instance;
  }

  private static long nanosPerUnit(TimePrecision precision) {
    return TimeUtils.getTimeInNs(1L, precision == null ? config.getTimePrecision() : precision);
  }

  public long getTimeWithPrecision(long time, TimePrecision timePrecision) {
    return Math.multiplyExact(time, nanosPerUnit(timePrecision));
  }

  // Clamp each half-open endpoint independently. Disjoint ranges stay empty, even if both
  // endpoints overflow in the same direction. Full-domain bounds are already in nanoseconds.
  private static long endpoint(long value, TimePrecision precision) {
    if (value <= KEY_MIN_VAL) {
      return KEY_MIN_VAL;
    }
    if (value == KEY_MAX_VAL) {
      return KEY_MAX_VAL;
    }
    return BigInteger.valueOf(value)
        .multiply(BigInteger.valueOf(nanosPerUnit(precision)))
        .max(BigInteger.valueOf(KEY_MIN_VAL))
        .min(BigInteger.valueOf(KEY_MAX_VAL))
        .longValueExact();
  }

  public RequestContext build(DeleteColumnsReq req) {
    DeleteColumnsStatement statement = new DeleteColumnsStatement(req.getPaths());
    if (req.isSetTagsList()) {
      statement.setTagFilter(constructTagFilterFromTagList(req.getTagsList(), req.getFilterType()));
    }
    return new RequestContext(req.getSessionId(), statement);
  }

  public RequestContext build(InsertColumnRecordsReq req) {
    return buildFromInsertReq(
        req.getSessionId(),
        RawDataType.Column,
        req.getPaths(),
        req.getDataTypeList(),
        req.getKeys(),
        req.getValuesList(),
        req.getBitmapList(),
        req.getTagsList(),
        req.getTimePrecision());
  }

  public RequestContext build(InsertNonAlignedColumnRecordsReq req) {
    return buildFromInsertReq(
        req.getSessionId(),
        RawDataType.NonAlignedColumn,
        req.getPaths(),
        req.getDataTypeList(),
        req.getKeys(),
        req.getValuesList(),
        req.getBitmapList(),
        req.getTagsList(),
        req.getTimePrecision());
  }

  public RequestContext build(InsertRowRecordsReq req) {
    return buildFromInsertReq(
        req.getSessionId(),
        RawDataType.Row,
        req.getPaths(),
        req.getDataTypeList(),
        req.getKeys(),
        req.getValuesList(),
        req.getBitmapList(),
        req.getTagsList(),
        req.getTimePrecision());
  }

  public RequestContext build(InsertNonAlignedRowRecordsReq req) {
    return buildFromInsertReq(
        req.getSessionId(),
        RawDataType.NonAlignedRow,
        req.getPaths(),
        req.getDataTypeList(),
        req.getKeys(),
        req.getValuesList(),
        req.getBitmapList(),
        req.getTagsList(),
        req.getTimePrecision());
  }

  private RequestContext buildFromInsertReq(
      long sessionId,
      RawDataType rawDataType,
      List<String> paths,
      List<DataType> types,
      byte[] timestamps,
      List<ByteBuffer> valueList,
      List<ByteBuffer> bitmapList,
      List<Map<String, String>> tagsList,
      TimePrecision timePrecision) {
    long[] timeArray = ByteUtils.getLongArrayFromByteArray(timestamps);
    List<Long> times = new ArrayList<>(timeArray.length);
    long scale = nanosPerUnit(timePrecision);
    for (long time : timeArray) {
      long key;
      try {
        key = Math.multiplyExact(time, scale);
      } catch (ArithmeticException e) {
        throw new UncheckedExecutionException(
            "Row key " + time + " is out of range in nanoseconds.", e);
      }
      if (!InsertStatement.isWritableKey(key)) {
        throw new UncheckedExecutionException("Reserved row key: " + key);
      }
      times.add(key);
    }

    List<Bitmap> bitmaps;
    Object[] values;
    if (rawDataType == RawDataType.Row || rawDataType == RawDataType.NonAlignedRow) {
      bitmaps =
          bitmapList.stream()
              .map(x -> new Bitmap(paths.size(), x.array()))
              .collect(Collectors.toList());
      values = ByteUtils.getRowValuesByDataType(valueList, types, bitmapList);
    } else {
      bitmaps =
          bitmapList.stream()
              .map(x -> new Bitmap(times.size(), x.array()))
              .collect(Collectors.toList());
      values = ByteUtils.getColumnValuesByDataType(valueList, types, bitmapList, times.size());
    }

    InsertStatement statement =
        new InsertStatement(rawDataType, paths, times, values, types, bitmaps, tagsList);
    statement.normalizeRpcOrder();
    return new RequestContext(sessionId, statement);
  }

  public RequestContext build(DeleteDataInColumnsReq req) {
    DeleteStatement statement =
        new DeleteStatement(
            req.getPaths(),
            endpoint(req.getStartKey(), req.getTimePrecision()),
            endpoint(req.getEndKey(), req.getTimePrecision()));

    if (req.isSetTagsList()) {
      statement.setTagFilter(constructTagFilterFromTagList(req.getTagsList(), req.getFilterType()));
    }
    return new RequestContext(req.getSessionId(), statement);
  }

  public RequestContext build(QueryDataReq req) {
    UnarySelectStatement statement =
        new UnarySelectStatement(
            req.getPaths(),
            endpoint(req.getStartKey(), req.getTimePrecision()),
            endpoint(req.getEndKey(), req.getTimePrecision()));

    if (req.isSetTagsList()) {
      statement.setTagFilter(constructTagFilterFromTagList(req.getTagsList(), req.getFilterType()));
    }
    return new RequestContext(req.getSessionId(), statement);
  }

  public RequestContext build(AggregateQueryReq req) {
    UnarySelectStatement statement =
        new UnarySelectStatement(
            req.getPaths(),
            endpoint(req.getStartKey(), req.getTimePrecision()),
            endpoint(req.getEndKey(), req.getTimePrecision()),
            req.getAggregateType());

    if (req.isSetTagsList()) {
      statement.setTagFilter(constructTagFilterFromTagList(req.getTagsList(), req.getFilterType()));
    }
    return new RequestContext(req.getSessionId(), statement);
  }

  public RequestContext build(DownsampleQueryReq req) {
    long width;
    try {
      width = getTimeWithPrecision(req.getPrecision(), req.getTimePrecision());
    } catch (ArithmeticException e) {
      throw new UncheckedExecutionException(
          "Downsample precision " + req.getPrecision() + " is out of range in nanoseconds.", e);
    }
    if (width <= 0) {
      throw new UncheckedExecutionException("Downsample precision must be positive.");
    }
    UnarySelectStatement statement =
        new UnarySelectStatement(
            req.getPaths(),
            endpoint(req.getStartKey(), req.getTimePrecision()),
            endpoint(req.getEndKey(), req.getTimePrecision()),
            req.getAggregateType(),
            width);
    // The RPC has two required endpoints. All three clients encode an omitted interval
    // with this pair. SQL has a separate syntax flag, even for an explicit full range.
    statement.setImplicitDownsampleInterval(
        req.getStartKey() == KEY_MIN_VAL && req.getEndKey() == KEY_MAX_VAL);

    if (req.isSetTagsList()) {
      statement.setTagFilter(constructTagFilterFromTagList(req.getTagsList(), req.getFilterType()));
    }
    return new RequestContext(req.getSessionId(), statement);
  }

  public RequestContext build(ShowColumnsReq req) {
    ShowColumnsStatement statement = new ShowColumnsStatement();
    return new RequestContext(req.getSessionId(), statement);
  }

  public RequestContext build(ExecuteSqlReq req) {
    return new RequestContext(req.getSessionId(), req.getStatement());
  }

  public RequestContext build(ExecuteStatementReq req) {
    RequestContext context = new RequestContext(req.getSessionId(), req.getStatement(), true);
    if (req.isSetTimeout() && req.getTimeout() > 0 && req.getTimeout() < Long.MAX_VALUE)
      context.setSqlControl(new SqlControl(req.getTimeout()));
    return context;
  }

  public RequestContext build(LoadCSVReq req) {
    return new RequestContext(req.getSessionId(), req.getStatement());
  }

  public RequestContext build(LoadUDFReq req) {
    return new RequestContext(req.getSessionId(), req.getStatement());
  }

  public RequestContext build(LastQueryReq req) {
    UnarySelectStatement statement =
        new UnarySelectStatement(
            req.getPaths(),
            endpoint(req.getStartKey(), req.getTimePrecision()),
            KEY_MAX_VAL,
            AggregateType.LAST);

    if (req.isSetTagsList()) {
      statement.setTagFilter(constructTagFilterFromTagList(req.getTagsList(), req.getFilterType()));
    }
    return new RequestContext(req.getSessionId(), statement);
  }

  private TagFilter constructTagFilterFromTagList(
      List<Map<String, List<String>>> tagList, TagFilterType type) {
    if (type == null) {
      type = TagFilterType.Or;
    }
    switch (type) {
      case Base:
      case And: // 合取范式
        List<TagFilter> andTagFilterList = new ArrayList<>();
        tagList.forEach(
            map -> {
              List<TagFilter> orTagFilterList = new ArrayList<>();
              map.forEach(
                  (key, value) -> {
                    for (String val : value) {
                      orTagFilterList.add(new BaseTagFilter(key, val));
                    }
                  });
              andTagFilterList.add(new AndTagFilter(orTagFilterList));
            });
        return andTagFilterList.isEmpty() ? null : new AndTagFilter(andTagFilterList);
      case Or: // 析取范式
        List<TagFilter> orTagFilterList = new ArrayList<>();
        tagList.forEach(
            map -> {
              List<TagFilter> andTagList = new ArrayList<>();
              map.forEach((key, value) -> andTagList.add(new BaseTagFilter(key, value.get(0))));
              orTagFilterList.add(new OrTagFilter(andTagList));
            });
        return orTagFilterList.isEmpty() ? null : new OrTagFilter(orTagFilterList);
      case BasePrecise:
      case Precise: // 转换为析取范式
        List<BasePreciseTagFilter> baseTagFilterList = new ArrayList<>();
        List<Map<String, String>> rawTags = convertToDNF(tagList);
        rawTags.forEach(map -> baseTagFilterList.add(new BasePreciseTagFilter(map)));
        return baseTagFilterList.isEmpty() ? null : new PreciseTagFilter(baseTagFilterList);
      case WithoutTag:
        return new WithoutTagFilter();
      default:
        throw new IllegalArgumentException("tagkv type not right!");
    }
  }

  private List<Map<String, String>> convertToDNF(List<Map<String, List<String>>> tagList) {
    List<Map<String, String>> dnfList = new ArrayList<>();
    List<Map.Entry<String, List<String>>> valList = new ArrayList<>();
    tagList.forEach(
        map -> {
          valList.addAll(map.entrySet());
        });
    tagList.forEach(map -> generateDNF(valList, 0, new HashMap<>(), dnfList));
    return dnfList;
  }

  private void generateDNF(
      List<Map.Entry<String, List<String>>> entry,
      int index,
      Map<String, String> currentMap,
      List<Map<String, String>> dnfList) {
    if (index == entry.size()) {
      dnfList.add(currentMap);
      return;
    }

    String key = entry.get(index).getKey();
    List<String> valList = entry.get(index).getValue();
    for (String val : valList) {
      currentMap.put(key, val);
      generateDNF(entry, index + 1, new HashMap<>(currentMap), dnfList);
    }
  }
}
