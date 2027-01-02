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
package cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream;

import cn.edu.tsinghua.iginx.auth.PathAuthorizer;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.storage.domain.Column;
import cn.edu.tsinghua.iginx.engine.physical.storage.execute.StoragePhysicalTaskExecutor;
import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.ShowColumns;
import cn.edu.tsinghua.iginx.engine.shared.source.GlobalSource;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Adds the columns that a query reads but its rows lack, without any value. A storage engine need
 * not return a column without values in the scanned rows, and the optimizer may skip the only
 * fragments that have it.
 */
public class StoredColumnLazyStream extends UnaryLazyStream {

  private static final Logger LOGGER = LoggerFactory.getLogger(StoredColumnLazyStream.class);

  private final Header header;

  private StoredColumnLazyStream(RowStream stream, List<Field> missing) throws PhysicalException {
    super(stream);
    Header input = stream.getHeader();
    List<Field> fields = new ArrayList<>(input.getFields());
    fields.addAll(missing);
    header = new Header(input.getKey(), fields, null, input.isRetainAllNullRows());
  }

  /** Columns that do not exist at all are still missing in the result. */
  public static RowStream complete(Project project, RowStream stream, RequestContext context)
      throws PhysicalException {
    if (project.getStoredColumns().isEmpty()) {
      return stream;
    }
    Set<String> names =
        stream.getHeader().getFields().stream().map(Field::getName).collect(Collectors.toSet());
    Map<String, String> missing = new HashMap<>();
    project
        .getStoredColumns()
        .forEach(
            (column, stored) -> {
              boolean exists =
                  StringUtils.isPattern(column)
                      ? names.stream().anyMatch(name -> StringUtils.match(name, column))
                      : names.contains(column);
              if (!exists
                  && project.getPatterns().stream()
                      .anyMatch(
                          pattern ->
                              StringUtils.match(pattern, column)
                                  || StringUtils.match(column, pattern))) {
                missing.put(column, stored);
              }
            });
    if (missing.isEmpty()) {
      return stream;
    }
    List<Field> fields;
    try {
      fields = readFields(missing, project, context);
    } catch (PhysicalException e) {
      LOGGER.warn("failed to look up the columns {}", missing.values(), e);
      return stream;
    }
    return fields.isEmpty() ? stream : new StoredColumnLazyStream(stream, fields);
  }

  private static List<Field> readFields(
      Map<String, String> missing, Project project, RequestContext context)
      throws PhysicalException {
    // Users must not see the names of the columns that they may not read.
    ShowColumns showColumns =
        (ShowColumns)
            new PathAuthorizer(context)
                .rewrite(
                    new ShowColumns(
                        new GlobalSource(),
                        new HashSet<>(missing.values()),
                        project.getTagFilter(),
                        Integer.MAX_VALUE,
                        0));
    List<Field> fields = new ArrayList<>();
    Iterator<Column> columns =
        StoragePhysicalTaskExecutor.getInstance().iterateColumns(showColumns);
    while (columns.hasNext()) {
      Column column = columns.next();
      missing.forEach(
          (name, stored) -> {
            if (StringUtils.match(column.getPath(), stored)) {
              fields.add(
                  new Field(
                      rename(column.getPath(), stored, name),
                      column.getDataType(),
                      column.getTags()));
            }
          });
    }
    return fields;
  }

  private static String rename(String path, String stored, String name) {
    if (stored.equals(name)) {
      return path;
    }
    if (!StringUtils.isPattern(name)) {
      return name;
    }
    int suffix = Constants.ALL_PATH_SUFFIX.length();
    return name.substring(0, name.length() - suffix) + path.substring(stored.length() - suffix);
  }

  @Override
  public Header getHeader() {
    return header;
  }

  @Override
  public boolean hasNext() throws PhysicalException {
    return stream.hasNext();
  }

  @Override
  public Row next() throws PhysicalException {
    Row row = stream.next();
    Object[] values = Arrays.copyOf(row.getValues(), header.getFieldSize());
    return header.hasKey() ? new Row(header, row.getKey(), values) : new Row(header, values);
  }
}
