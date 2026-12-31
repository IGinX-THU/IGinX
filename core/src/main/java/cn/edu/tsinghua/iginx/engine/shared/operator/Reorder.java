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
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionUtils;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;

public class Reorder extends AbstractUnaryOperator {

  private final List<String> patterns;

  private final List<Boolean> isPyUDF;

  private boolean needSelectedPath;

  /** Columns that belong to no wildcard, for example "n.v + 1", which "n.*" does not stand for. */
  private Set<String> excluded = Collections.emptySet();

  /** Whether the columns of the result must have different names. */
  private boolean unique;

  public Reorder(Source source, List<String> patterns) {
    this(source, patterns, new ArrayList<>(patterns.size()), false);
    patterns.forEach(p -> isPyUDF.add(false));
  }

  public Reorder(
      Source source, List<String> patterns, List<Boolean> isPyUDF, boolean needSelectedPath) {
    super(OperatorType.Reorder, source);
    if (patterns == null) {
      throw new IllegalArgumentException("patterns shouldn't be null");
    }
    this.patterns = patterns;
    this.isPyUDF = isPyUDF;
    this.needSelectedPath = needSelectedPath;
  }

  @Override
  public Operator copy() {
    return copyWithSource(getSource().copy());
  }

  @Override
  public UnaryOperator copyWithSource(Source source) {
    Reorder copy =
        new Reorder(source, new ArrayList<>(patterns), new ArrayList<>(isPyUDF), needSelectedPath);
    copy.setExcluded(excluded);
    copy.setUnique(unique);
    return copy;
  }

  /** @throws PhysicalException if columns have the same name although they must not */
  public Header.ReorderedHeaderWrapped reorder(Header header) throws PhysicalException {
    Header.ReorderedHeaderWrapped reordered =
        header.reorderedHeaderWrapped(patterns, isPyUDF, excluded);
    if (unique) {
      Rename.checkColumnNames(reordered.getHeader());
    }
    return reordered;
  }

  public List<String> getPatterns() {
    return patterns;
  }

  public List<Boolean> getIsPyUDF() {
    return isPyUDF;
  }

  public void setPatterns(List<String> patterns) {
    this.patterns.clear();
    this.patterns.addAll(patterns);
    this.isPyUDF.clear();
    patterns.forEach(p -> isPyUDF.add(isUdfPath(p)));
  }

  public boolean isNeedSelectedPath() {
    return needSelectedPath;
  }

  public void setNeedSelectedPath(boolean needSelectedPath) {
    this.needSelectedPath = needSelectedPath;
  }

  /** Whether the column belongs to the pattern, which is one of the patterns of this operator. */
  public boolean matches(String column, String pattern) {
    return pattern.equals(column)
        || (!excluded.contains(column) && StringUtils.match(column, pattern));
  }

  public void setExcluded(Set<String> excluded) {
    this.excluded = excluded;
  }

  public void setUnique(boolean unique) {
    this.unique = unique;
  }

  @Override
  public String getInfo() {
    StringBuilder builder = new StringBuilder();
    builder.append("Order: ");
    for (String pattern : patterns) {
      builder.append(pattern).append(",");
    }
    builder.deleteCharAt(builder.length() - 1);
    return builder.toString();
  }

  /**
   * 从路径判断是否是用户自定义函数
   *
   * @param path 路径
   * @return 是否是用户自定义函数
   */
  private static boolean isUdfPath(String path) {
    // 从路径中判断是否是用户自定义函数
    if (path.contains("(") && path.contains(")")) {
      // 获取函数名
      String funcName = path.substring(0, path.indexOf("("));
      // 判断是否是用户自定义函数
      try {
        return FunctionUtils.isPyUDF(funcName);
      } catch (IllegalArgumentException e) {
        // 如果出现异常，是因为该函数不是系统函数且没在UDF中注册，说明不是用户自定义函数，可能是表达中的括号
        return false;
      }
    }
    return false;
  }

  @Override
  public boolean equals(Object object) {
    if (this == object) {
      return true;
    }
    if (object == null || getClass() != object.getClass()) {
      return false;
    }
    Reorder reorder = (Reorder) object;
    return patterns.equals(reorder.patterns)
        && isPyUDF.equals(reorder.isPyUDF)
        && needSelectedPath == reorder.needSelectedPath;
  }
}
