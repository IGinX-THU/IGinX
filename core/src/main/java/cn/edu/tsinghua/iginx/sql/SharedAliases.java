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
package cn.edu.tsinghua.iginx.sql;

import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.sql.SqlParser.*;
import cn.edu.tsinghua.iginx.sql.key.KeyNames;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Finds the columns that need the name of their source. A column that a subquery names with AS is
 * shown under this alias alone, as long as the subquery itself has no name. If a FROM clause has
 * the alias twice, as in {@code FROM (SELECT v AS s FROM n), (SELECT v AS s FROM m)}, or if USING
 * looks for it in both sources, the columns are n.s and m.s instead.
 */
final class SharedAliases {

  private SharedAliases() {}

  /** For each source of the FROM clause, in order, the aliases that need the name of the source. */
  static List<Set<String>> find(FromClauseContext from) {
    return find(from, getAliases(from));
  }

  private static List<Set<String>> find(FromClauseContext from, List<Set<String>> aliases) {
    List<Set<String>> shared = new ArrayList<>();
    for (int i = 0; i < aliases.size(); i++) {
      Set<String> others = new HashSet<>();
      for (int j = 0; j < aliases.size(); j++) {
        if (j != i) {
          others.addAll(aliases.get(j));
        }
      }
      // USING of a join refers to the source of the join and to the one before it.
      if (i > 0) {
        others.addAll(getJoinColumns(from.joinPart(i - 1)));
      }
      if (i < from.joinPart().size()) {
        others.addAll(getJoinColumns(from.joinPart(i)));
      }
      others.retainAll(aliases.get(i));
      shared.add(others);
    }
    return shared;
  }

  private static List<String> getJoinColumns(JoinPartContext part) {
    return part.colList() == null
        ? Collections.emptyList()
        : part.colList().path().stream().map(KeyNames::path).collect(Collectors.toList());
  }

  private static List<Set<String>> getAliases(FromClauseContext from) {
    List<Set<String>> aliases = new ArrayList<>();
    aliases.add(getAliases(from.tableReference()));
    from.joinPart().forEach(part -> aliases.add(getAliases(part.tableReference())));
    return aliases;
  }

  /** The columns of a source that have an alias and no name of a source. */
  private static Set<String> getAliases(TableReferenceContext source) {
    if (source.subquery() == null || source.asClause() != null) {
      return Collections.emptySet();
    }
    QueryClauseContext query = source.subquery().queryClause();
    while (query.select() == null) {
      query = query.inBracketQuery != null ? query.inBracketQuery : query.leftQuery;
    }
    SelectContext select = query.select();
    Set<String> inner = new HashSet<>();
    if (select.fromClause() != null) {
      List<Set<String>> all = getAliases(select.fromClause());
      List<Set<String>> shared = find(select.fromClause(), all);
      for (int i = 0; i < all.size(); i++) {
        Set<String> named = shared.get(i);
        all.get(i).stream().filter(alias -> !named.contains(alias)).forEach(inner::add);
      }
    }

    Set<String> aliases = new HashSet<>();
    for (SelectSublistContext item : select.selectClause().selectSublist()) {
      if (item.asClause() != null) {
        String alias = KeyNames.identifier(item.asClause().identifier());
        // An ordinary column named key always has the name of its source.
        if (!alias.equalsIgnoreCase(Constants.KEY)) {
          aliases.add(alias);
        }
      } else if (item.asKeyClause() == null
          && item.expression() != null
          && item.expression().path() != null) {
        String column = KeyNames.path(item.expression().path());
        inner.stream()
            .filter(
                alias ->
                    column.equals(Constants.ALL_PATH)
                        || column.equals(alias)
                        || column.endsWith("." + alias))
            .forEach(aliases::add);
      }
    }
    return aliases;
  }
}
