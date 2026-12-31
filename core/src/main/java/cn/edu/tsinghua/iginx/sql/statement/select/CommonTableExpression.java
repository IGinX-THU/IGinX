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

import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.utils.Pair;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class CommonTableExpression {

  private final String name;

  private final List<String> columns;

  private final SelectStatement statement;

  private final SubQueryAlias columnNames;

  private Operator root;

  public CommonTableExpression(SelectStatement statement, String name) {
    this(statement, name, Collections.emptyList());
  }

  public CommonTableExpression(SelectStatement statement, String name, List<String> columns) {
    this.name = name;
    this.columns = columns;
    this.statement = statement;
    this.columnNames = new SubQueryAlias(name, statement, columns);
  }

  public String getName() {
    return name;
  }

  public List<String> getColumns() {
    return columns;
  }

  public SelectStatement getStatement() {
    return statement;
  }

  public Operator getRoot() {
    return root;
  }

  public void setRoot(Operator root) {
    this.root = root;
  }

  public List<Pair<String, String>> getAliasList() {
    return columnNames.getAliasList();
  }

  /** @see SubQueryAlias#check */
  public void checkColumn(String prefix, String path) {
    columnNames.check(prefix, path);
  }

  public Map<String, String> getReferences() {
    return columnNames.getReferences();
  }
}
