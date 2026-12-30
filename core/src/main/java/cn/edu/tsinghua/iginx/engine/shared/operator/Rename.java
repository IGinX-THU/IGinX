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
package cn.edu.tsinghua.iginx.engine.shared.operator;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class Rename extends AbstractUnaryOperator {

  private final List<Pair<String, String>> aliasList;

  private final List<String> ignorePatterns; // 不进行重命名的列

  /**
   * The new names that the query refers to and that are only known to be right once the columns
   * are. The value is what to report if there is no such column, null to report nothing.
   */
  private final Map<String, String> references;

  /** Whether no other column of the result may have one of the new names. */
  private boolean unique;

  public Rename(Source source, List<Pair<String, String>> aliasList) {
    this(source, aliasList, new ArrayList<>());
  }

  public Rename(Source source, List<Pair<String, String>> aliasList, List<String> ignorePatterns) {
    this(source, aliasList, ignorePatterns, Collections.emptyMap());
  }

  public Rename(
      Source source,
      List<Pair<String, String>> aliasList,
      List<String> ignorePatterns,
      Map<String, String> references) {
    super(OperatorType.Rename, source);
    if (aliasList == null) {
      throw new IllegalArgumentException("aliasList shouldn't be null");
    }
    this.aliasList = aliasList;
    this.ignorePatterns = ignorePatterns;
    this.references = references;
  }

  public List<Pair<String, String>> getAliasList() {
    return aliasList;
  }

  public List<String> getIgnorePatterns() {
    return ignorePatterns;
  }

  public Map<String, String> getReferences() {
    return references;
  }

  public void setUnique(boolean unique) {
    this.unique = unique;
  }

  /**
   * @throws PhysicalException if the query refers to a new name that no column or that different
   *     columns have
   */
  public Header rename(Header header) throws PhysicalException {
    Set<String> newNames =
        unique ? aliasList.stream().map(Pair::getV).collect(Collectors.toSet()) : new HashSet<>();
    Header renamed = header.renamedHeader(aliasList, ignorePatterns);
    Set<String> columns = new HashSet<>();
    for (Field field : renamed.getFields()) {
      if (newNames.contains(field.getName()) && !columns.add(field.getFullName())) {
        throw new PhysicalException(repeatedNameMessage(field.getName()));
      }
    }
    for (Map.Entry<String, String> reference : references.entrySet()) {
      Set<String> oldNames = new HashSet<>();
      for (int i = 0; i < header.getFieldSize(); i++) {
        if (StringUtils.match(renamed.getField(i).getName(), reference.getKey())) {
          oldNames.add(header.getField(i).getName());
        }
      }
      if (oldNames.isEmpty() && reference.getValue() != null) {
        throw new PhysicalException(reference.getValue());
      }
      if (oldNames.size() > 1 && !StringUtils.isPattern(reference.getKey())) {
        throw new PhysicalException(ambiguousColumnMessage(reference.getKey()));
      }
    }
    return renamed;
  }

  public static String repeatedNameMessage(String name) {
    return "The select list has more than one column '" + name + "'. Give them different names.";
  }

  public static String ambiguousColumnMessage(String name) {
    return Header.ambiguousColumnMessage(name)
        + " Give the columns of the subquery different names with AS.";
  }

  @Override
  public Operator copy() {
    return copyWithSource(getSource().copy());
  }

  @Override
  public UnaryOperator copyWithSource(Source source) {
    Rename copy =
        new Rename(source, new ArrayList<>(aliasList), new ArrayList<>(ignorePatterns), references);
    copy.setUnique(unique);
    return copy;
  }

  @Override
  public String getInfo() {
    StringBuilder builder = new StringBuilder();
    builder.append("AliasList: ");
    aliasList.forEach(
        p -> builder.append("(").append(p.k).append(", ").append(p.v).append(")").append(","));
    builder.deleteCharAt(builder.length() - 1);
    if (!ignorePatterns.isEmpty()) {
      builder.append(", IgnorePatterns: ").append(ignorePatterns);
    }
    return builder.toString();
  }

  @Override
  public boolean equals(Object object) {
    if (this == object) {
      return true;
    }
    if (object == null || getClass() != object.getClass()) {
      return false;
    }
    Rename rename = (Rename) object;
    return aliasList.equals(rename.aliasList) && ignorePatterns.equals(rename.ignorePatterns);
  }
}
