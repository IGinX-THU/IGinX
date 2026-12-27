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
package cn.edu.tsinghua.iginx.sql.statement.select.subclause;

import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.statement.frompart.FromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.SubQueryFromPart;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class FromClause {
  private List<FromPart> fromParts;
  private boolean hasJoinParts = false;
  private final Set<String> pathSet;

  public FromClause() {
    fromParts = new ArrayList<>();
    pathSet = new HashSet<>();
  }

  public void setFromParts(List<FromPart> fromParts) {
    if (fromParts.size() > 1) {
      Set<String> prefixes = new HashSet<>();
      for (FromPart part : fromParts) {
        // An anonymous derived table can inherit a path for its key without
        // declaring that path as a table name in the enclosing FROM scope.
        if (part instanceof SubQueryFromPart && !part.hasAlias()) {
          continue;
        }
        String prefix = part.getPrefix();
        if (prefix != null && !prefixes.add(prefix)) {
          throw new SQLParserException("Duplicate table prefix in FROM: " + prefix);
        }
      }
    }
    this.fromParts = fromParts;
  }

  public List<FromPart> getFromParts() {
    return fromParts;
  }

  public void setHasJoinParts(boolean hasJoinParts) {
    this.hasJoinParts = hasJoinParts;
  }

  public boolean hasJoinParts() {
    return hasJoinParts;
  }

  public void addFromPart(FromPart fromPart) {
    fromParts.add(fromPart);
  }

  public Set<String> getPathSet() {
    return pathSet;
  }

  public void addPath(String path) {
    pathSet.add(path);
  }
}
