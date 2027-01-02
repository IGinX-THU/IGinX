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
package cn.edu.tsinghua.iginx.sql.statement.frompart;

import cn.edu.tsinghua.iginx.sql.statement.frompart.join.JoinCondition;
import cn.edu.tsinghua.iginx.sql.statement.select.SubQueryAlias;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public interface FromPart {

  FromPartType getType();

  List<Pair<String, String>> getAliasList();

  boolean hasAlias();

  /** Whether the columns of this source have other names in the query than in the source. */
  default boolean isRenamed() {
    return hasAlias();
  }

  boolean hasSinglePrefix();

  List<String> getPatterns();

  String getOriginPrefix();

  String getPrefix();

  JoinCondition getJoinCondition();

  void setJoinCondition(JoinCondition joinCondition);

  List<String> getFreeVariables();

  /** Whether every row of this source has a row key. */
  boolean hasRowKey();

  /** Report a reference to a column that this source cannot have, or has more than once. */
  default void checkColumn(String path) {}

  /** The references to check again when the columns are known, see {@link SubQueryAlias}. */
  default Map<String, String> getReferences() {
    return Collections.emptyMap();
  }
}
