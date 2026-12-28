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
package cn.edu.tsinghua.iginx.sql.statement.select;

import static cn.edu.tsinghua.iginx.sql.SQLConstant.DOT;
import static cn.edu.tsinghua.iginx.sql.SQLConstant.L_PARENTHESES;
import static cn.edu.tsinghua.iginx.sql.SQLConstant.R_PARENTHESES;

import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.operator.Rename;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Names the columns of a subquery. Its alias replaces the name of the source of each column. */
public class SubQueryAlias {

  private final String alias;

  private final List<String> sources;

  /** The name of each column inside the subquery and outside it. */
  private final List<Pair<String, String>> aliasList = new ArrayList<>();

  /**
   * References that only the data can resolve, because the subquery selects its columns with a
   * wildcard. The value is what to report if there is no such column, or null to report nothing.
   */
  private final Map<String, String> references = new LinkedHashMap<>();

  public SubQueryAlias(String alias, SelectStatement subQuery) {
    this(alias, subQuery, Collections.emptyList());
  }

  /** @param columns the names listed after the alias, empty to derive them from the subquery */
  public SubQueryAlias(String alias, SelectStatement subQuery, List<String> columns) {
    this.alias = alias;
    this.sources = new ArrayList<>(subQuery.getSourceNames());
    // FROM t JOIN t.s: the column t.s.v belongs to t.s
    this.sources.sort((a, b) -> b.length() - a.length());

    List<Expression> expressions = subQuery.getExpressions();
    if (!columns.isEmpty()) {
      for (int i = 0; i < columns.size(); i++) {
        add(nameInside(expressions.get(i)), alias + DOT + columns.get(i));
      }
      return;
    }
    for (Expression expression : expressions) {
      String name = nameInside(expression);
      if (expression.hasAlias() || expression.getType() != Expression.ExpressionType.Base) {
        boolean arithmetic =
            !expression.hasAlias()
                && (expression.getType() == Expression.ExpressionType.Binary
                    || expression.getType() == Expression.ExpressionType.Unary);
        // The alias `key` is shown with the source.
        String outside = expression.hasAlias() ? withoutSource(name) : name;
        add(name, alias + DOT + (arithmetic ? L_PARENTHESES + name + R_PARENTHESES : outside));
      } else {
        if (name.equals(Constants.ALL_PATH)) {
          for (String source : sources) {
            add(source + Constants.ALL_PATH_SUFFIX, alias + Constants.ALL_PATH_SUFFIX);
          }
        }
        add(name, alias + DOT + withoutSource(name));
      }
    }
  }

  private static String nameInside(Expression expression) {
    return expression.hasAlias() ? expression.getAlias() : expression.getColumnName();
  }

  private void add(String inside, String outside) {
    aliasList.add(new Pair<>(inside, outside));
  }

  private String withoutSource(String name) {
    for (String source : sources) {
      if (name.startsWith(source + DOT)) {
        return name.substring(source.length() + DOT.length());
      }
    }
    return name;
  }

  public List<Pair<String, String>> getAliasList() {
    return aliasList;
  }

  public Map<String, String> getReferences() {
    return references;
  }

  /**
   * Report a reference to a column that several columns share, or that names the source as well.
   *
   * @param prefix the name of the subquery in the query that refers to it
   */
  public void check(String prefix, String path) {
    if (!path.startsWith(prefix + DOT)) {
      return;
    }
    String name = path.substring(prefix.length() + DOT.length());
    String outside = alias + DOT + name;
    boolean pattern = StringUtils.isPattern(path);
    boolean open = false;
    int matches = 0;
    for (Pair<String, String> pair : aliasList) {
      if (StringUtils.isPattern(pair.v)) {
        open |= pattern || StringUtils.match(outside, pair.v);
      } else if (StringUtils.match(pair.v, outside)) {
        matches++;
      }
    }
    if (matches > 1 && !pattern) {
      throw new SQLParserException(Rename.ambiguousColumnMessage(path));
    }
    String shorter = withoutSource(name);
    String missing =
        shorter.equals(name)
            ? null
            : String.format(
                "Column '%s' does not exist. The alias '%s' replaces the name of the source, use"
                    + " '%s' instead.",
                path, prefix, prefix + DOT + shorter);
    if (open) {
      if (!pattern || (missing != null && matches == 0)) {
        references.put(outside, matches == 0 ? missing : null);
      }
    } else if (matches == 0 && missing != null) {
      throw new SQLParserException(missing);
    }
  }
}
