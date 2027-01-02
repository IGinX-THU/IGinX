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
package cn.edu.tsinghua.iginx.rest.query.aggregator;

import cn.edu.tsinghua.iginx.rest.RestSession;
import cn.edu.tsinghua.iginx.rest.RestUtils;
import cn.edu.tsinghua.iginx.rest.bean.QueryResultDataset;
import cn.edu.tsinghua.iginx.session.SessionQueryDataSet;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.thrift.TimePrecision;
import java.util.List;
import java.util.Map;

public class QueryAggregatorDiff extends QueryAggregator {

  public QueryAggregatorDiff() {
    super(QueryAggregatorType.DIFF);
  }

  private void processData(
      QueryResultDataset queryResultDataset,
      SessionQueryDataSet sessionQueryDataSet,
      DataType type,
      int n,
      int m) {
    Number last = null;
    Number now = null;
    int datapoints = 0;

    for (int i = 0; i < n; i++) {
      for (int j = 0; j < m; j++) {
        Object value = sessionQueryDataSet.getValues().get(i).get(j);
        if (value != null) {
          if (now == null) {
            now = (Number) value;
          }
          datapoints += 1;
        }
      }
      if (i != 0) {
        queryResultDataset.add(sessionQueryDataSet.getKeys()[i], subtract(now, last, type));
      }
      last = now;
      now = null;
    }
    queryResultDataset.setSampleSize(datapoints);
  }

  private Number subtract(Number now, Number last, DataType type) {
    if (type == DataType.LONG) {
      return now.longValue() - last.longValue();
    }
    return now.doubleValue() - last.doubleValue();
  }

  @Override
  public QueryResultDataset doAggregate(
      RestSession session,
      List<String> paths,
      List<Map<String, List<String>>> tagList,
      long startKey,
      long endKey,
      TimePrecision timePrecision) {
    QueryResultDataset queryResultDataset = new QueryResultDataset();
    try {
      SessionQueryDataSet sessionQueryDataSet =
          session.queryData(paths, startKey, endKey, tagList, timePrecision);
      queryResultDataset.setPaths(getPathsFromSessionQueryDataSet(sessionQueryDataSet));
      int n = sessionQueryDataSet.getKeys().length;
      if (n == 0) {
        return queryResultDataset;
      }
      DataType type = RestUtils.checkType(sessionQueryDataSet);
      int m = sessionQueryDataSet.getPaths().size();
      switch (type) {
        case LONG:
        case DOUBLE:
          processData(queryResultDataset, sessionQueryDataSet, type, n, m);
          break;
        default:
          throw new Exception("Unsupported data type");
      }
    } catch (Exception e) {
      return handleFailure(e);
    }
    return queryResultDataset;
  }
}
