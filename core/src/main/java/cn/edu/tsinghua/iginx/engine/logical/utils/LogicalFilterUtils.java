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
package cn.edu.tsinghua.iginx.engine.logical.utils;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.ExprUtils;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.metadata.entity.ColumnsInterval;
import cn.edu.tsinghua.iginx.metadata.entity.FragmentMeta;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.BinaryValueUtils;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import java.util.*;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class LogicalFilterUtils {

  public static Filter toDNF(Filter filter) {
    filter = removeNot(filter);
    filter = removeSingleFilter(filter);
    FilterType type = filter.getType();
    switch (type) {
      case Key:
      case Value:
      case Path:
      case Bool:
      case Expr:
      case In:
        return filter;
      case Not:
        throw new SQLParserException("Get DNF failed, filter has not-subFilter.");
      case And:
        return toDNF((AndFilter) filter);
      case Or:
        return toDNF((OrFilter) filter);
      default:
        throw new SQLParserException("Get DNF failed, token type is: " + filter.getType());
    }
  }

  private static Filter toDNF(AndFilter andFilter) {
    List<Filter> children = andFilter.getChildren();
    List<Filter> dnfChildren = new ArrayList<>();
    children.forEach(child -> dnfChildren.add(toDNF(child)));

    boolean childrenWithoutOr = true;
    for (Filter child : dnfChildren) {
      if (child.getType().equals(FilterType.Or)) {
        childrenWithoutOr = false;
        break;
      }
    }

    List<Filter> newChildren = new ArrayList<>();
    if (childrenWithoutOr) {
      dnfChildren.forEach(
          child -> {
            if (FilterType.isLeafFilter(child.getType())) {
              newChildren.add(child);
            } else {
              newChildren.addAll(((AndFilter) child).getChildren());
            }
          });
      return new AndFilter(newChildren);
    } else {
      newChildren.addAll(getConjunctions(dnfChildren));
      return new OrFilter(newChildren);
    }
  }

  private static Filter toDNF(OrFilter orFilter) {
    List<Filter> children = orFilter.getChildren();
    List<Filter> newChildren = new ArrayList<>();
    children.forEach(
        child -> {
          Filter newChild = toDNF(child);
          if (FilterType.isLeafFilter(newChild.getType())
              || newChild.getType().equals(FilterType.And)) {
            newChildren.add(newChild);
          } else {
            newChildren.addAll(((OrFilter) newChild).getChildren());
          }
        });
    return new OrFilter(newChildren);
  }

  private static List<Filter> getConjunctions(List<Filter> filters) {
    List<Filter> cur = getAndChild(filters.get(0));
    for (int i = 1; i < filters.size(); i++) {
      cur = getConjunctions(cur, getAndChild(filters.get(i)));
    }
    return cur;
  }

  private static List<Filter> getConjunctions(List<Filter> first, List<Filter> second) {
    List<Filter> ret = new ArrayList<>();
    for (Filter firstFilter : first) {
      for (Filter secondFilter : second) {
        ret.add(
            mergeToConjunction(
                new ArrayList<>(Arrays.asList(firstFilter.copy(), secondFilter.copy()))));
      }
    }
    return ret;
  }

  private static Filter mergeToConjunction(List<Filter> filters) {
    List<Filter> children = new ArrayList<>();
    filters.forEach(
        child -> {
          if (FilterType.isLeafFilter(child.getType())) {
            children.add(child);
          } else {
            children.addAll(((AndFilter) child).getChildren());
          }
        });
    return new AndFilter(children);
  }

  private static List<Filter> getAndChild(Filter filter) {
    if (filter.getType().equals(FilterType.Or)) {
      return ((OrFilter) filter).getChildren();
    } else {
      return Collections.singletonList(filter);
    }
  }

  public static Filter toCNF(Filter filter) {
    filter = removeNot(filter);
    filter = removeSingleFilter(filter);
    FilterType type = filter.getType();
    switch (type) {
      case Key:
      case Value:
      case Path:
      case Bool:
      case Expr:
      case In:
        return filter;
      case Not:
        throw new SQLParserException("Get CNF failed, filter has not-subFilter.");
      case And:
        return toCNF((AndFilter) filter);
      case Or:
        return toCNF((OrFilter) filter);
      default:
        throw new SQLParserException("Get CNF failed, token type is: " + filter.getType());
    }
  }

  private static Filter toCNF(AndFilter andFilter) {
    List<Filter> children = andFilter.getChildren();
    List<Filter> newChildren = new ArrayList<>();
    children.forEach(
        child -> {
          Filter newChild = toDNF(child);
          if (FilterType.isLeafFilter(newChild.getType())
              || newChild.getType().equals(FilterType.Or)) {
            newChildren.add(newChild);
          } else {
            newChildren.addAll(((AndFilter) newChild).getChildren());
          }
        });
    return new AndFilter(newChildren);
  }

  private static Filter toCNF(OrFilter orFilter) {
    List<Filter> children = orFilter.getChildren();
    List<Filter> cnfChildren = new ArrayList<>();
    children.forEach(child -> cnfChildren.add(toCNF(child)));

    boolean childrenWithoutAnd = true;
    for (Filter child : cnfChildren) {
      if (child.getType().equals(FilterType.And)) {
        childrenWithoutAnd = false;
        break;
      }
    }

    List<Filter> newChildren = new ArrayList<>();
    if (childrenWithoutAnd) {
      cnfChildren.forEach(
          child -> {
            if (FilterType.isLeafFilter(child.getType())) {
              newChildren.add(child);
            } else {
              newChildren.addAll(((OrFilter) child).getChildren());
            }
          });
      return new OrFilter(newChildren);
    } else {
      newChildren.addAll(getDisjunctions(cnfChildren));
      return new AndFilter(newChildren);
    }
  }

  private static List<Filter> getDisjunctions(List<Filter> filters) {
    List<Filter> cur = getOrChild(filters.get(0));
    for (int i = 1; i < filters.size(); i++) {
      cur = getDisjunctions(cur, getOrChild(filters.get(i)));
    }
    return cur;
  }

  private static List<Filter> getDisjunctions(List<Filter> first, List<Filter> second) {
    List<Filter> ret = new ArrayList<>();
    for (Filter firstFilter : first) {
      for (Filter secondFilter : second) {
        ret.add(
            mergeToDisjunction(
                new ArrayList<>(Arrays.asList(firstFilter.copy(), secondFilter.copy()))));
      }
    }
    return ret;
  }

  private static Filter mergeToDisjunction(List<Filter> filters) {
    List<Filter> children = new ArrayList<>();
    filters.forEach(
        child -> {
          if (FilterType.isLeafFilter(child.getType())) {
            children.add(child);
          } else {
            children.addAll(((OrFilter) child).getChildren());
          }
        });
    return new OrFilter(children);
  }

  private static List<Filter> getOrChild(Filter filter) {
    if (filter.getType().equals(FilterType.And)) {
      return ((AndFilter) filter).getChildren();
    } else {
      return Collections.singletonList(filter);
    }
  }

  public static Filter removeSingleFilter(Filter filter) {
    if (filter.getType().equals(FilterType.Or)) {
      List<Filter> children = ((OrFilter) filter).getChildren();
      for (int i = 0; i < children.size(); i++) {
        Filter childWithoutSingle = removeSingleFilter(children.get(i));
        children.set(i, childWithoutSingle);
      }
      return children.size() == 1 ? children.get(0) : filter;
    } else if (filter.getType().equals(FilterType.And)) {
      List<Filter> children = ((AndFilter) filter).getChildren();
      for (int i = 0; i < children.size(); i++) {
        Filter childWithoutSingle = removeSingleFilter(children.get(i));
        children.set(i, childWithoutSingle);
      }
      return children.size() == 1 ? children.get(0) : filter;
    } else if (filter.getType().equals(FilterType.Not)) {
      NotFilter notFilter = (NotFilter) filter;
      notFilter.setChild(removeSingleFilter(notFilter.getChild()));
      return filter;
    }
    return filter;
  }

  public static Filter removeNot(Filter filter) {
    FilterType type = filter.getType();
    switch (type) {
      case Key:
      case Value:
      case Path:
      case Bool:
      case Expr:
      case In:
        return filter;
      case And:
        return removeNot((AndFilter) filter);
      case Or:
        return removeNot((OrFilter) filter);
      case Not:
        return removeNot((NotFilter) filter);
      default:
        throw new SQLParserException(String.format("Unknown token [%s] in reverse filter.", type));
    }
  }

  private static Filter removeNot(AndFilter andFilter) {
    List<Filter> andChildren = andFilter.getChildren();
    for (int i = 0; i < andChildren.size(); i++) {
      Filter childWithoutNot = removeNot(andChildren.get(i));
      andChildren.set(i, childWithoutNot);
    }
    return andFilter;
  }

  private static Filter removeNot(OrFilter orFilter) {
    List<Filter> orChildren = orFilter.getChildren();
    for (int i = 0; i < orChildren.size(); i++) {
      Filter childWithoutNot = removeNot(orChildren.get(i));
      orChildren.set(i, childWithoutNot);
    }
    return orFilter;
  }

  private static Filter removeNot(NotFilter notFilter) {
    return reverseFilter(notFilter.getChild());
  }

  private static Filter reverseFilter(Filter filter) {
    if (filter == null) return null;

    FilterType type = filter.getType();
    switch (filter.getType()) {
      case Key:
        ((KeyFilter) filter).reverseFunc();
        return filter;
      case Value:
        ((ValueFilter) filter).reverseFunc();
        return filter;
      case Path:
        ((PathFilter) filter).reverseFunc();
        return filter;
      case Expr:
        ((ExprFilter) filter).reverseFunc();
        return filter;
      case In:
        ((InFilter) filter).reverseFunc();
        return filter;
      case Bool:
        return new BoolFilter(!((BoolFilter) filter).isTrue());
      case And:
        List<Filter> andChildren = ((AndFilter) filter).getChildren();
        for (int i = 0; i < andChildren.size(); i++) {
          Filter childWithoutNot = reverseFilter(andChildren.get(i));
          andChildren.set(i, childWithoutNot);
        }
        return new OrFilter(andChildren);
      case Or:
        List<Filter> orChildren = ((OrFilter) filter).getChildren();
        for (int i = 0; i < orChildren.size(); i++) {
          Filter childWithoutNot = reverseFilter(orChildren.get(i));
          orChildren.set(i, childWithoutNot);
        }
        return new AndFilter(orChildren);
      case Not:
        return removeNot(((NotFilter) filter).getChild());

      default:
        throw new SQLParserException(String.format("Unknown token [%s] in reverse filter.", type));
    }
  }

  public static List<KeyRange> getKeyRangesFromFilter(final Filter filter) {
    // 先将filter中的非keyfilter全部去掉，否则toDNF可能会指数爆炸
    Filter copy = removeExceptKeyFilter(filter.copy());
    if (copy == null || copy.getType() == FilterType.Bool) return new ArrayList<>();
    copy = toDNF(copy);
    List<KeyRange> keyRanges = new ArrayList<>();
    extractKeyRange(keyRanges, copy);
    return unionKeyRanges(keyRanges);
  }

  /**
   * 去除所有非KeyFilter、AndFilter、OrFilter,以在toDNF时不会指数爆炸
   *
   * @param filter 待处理的filter
   * @return 处理后的filter
   */
  private static Filter removeExceptKeyFilter(Filter filter) {
    switch (filter.getType()) {
      case And:
        // AndFilter可以把所有的非KeyFilter、OrFilter去掉
        AndFilter andFilter = (AndFilter) filter;
        // 展开所有的AndFilter children,并去除所有非Or、KeyFilter
        List<Filter> andChildren =
            andFilter.getChildren().stream()
                .flatMap(
                    child -> {
                      if (child.getType() == FilterType.And) {
                        return ((AndFilter) child).getChildren().stream();
                      }
                      return Stream.of(child);
                    })
                .map(LogicalFilterUtils::removeExceptKeyFilter)
                .filter(f -> f.getType() == FilterType.Key || f.getType() == FilterType.Or)
                .collect(Collectors.toList());

        if (andChildren.isEmpty()) return new BoolFilter(true);
        if (andChildren.size() == 1) return andChildren.get(0);
        return new AndFilter(andChildren);
      case Or:
        // 如果orFilter中有非KeyFilter/AndFilter,则返回True,因为有可能仅命中非KeyFilter，那就不受keyfilter的约束
        OrFilter orFilter = (OrFilter) filter;
        List<Filter> children = orFilter.getChildren();
        // 展开所有的OrFilter children
        children =
            children.stream()
                .flatMap(
                    child -> {
                      if (child.getType() == FilterType.Or) {
                        return ((OrFilter) child).getChildren().stream();
                      }
                      return Stream.of(child);
                    })
                .collect(Collectors.toList());

        // 如果所有的children都是KeyFilter或者AndFilter,则返回一个新的OrFilter,否则返回True
        if (children.stream()
            .map(LogicalFilterUtils::removeExceptKeyFilter)
            .allMatch(f -> f.getType() == FilterType.Key || f.getType() == FilterType.And)) {
          return new OrFilter(children);
        }
        return new BoolFilter(true);

      case Key:
        return filter;
      default:
        return new BoolFilter(true);
    }
  }

  private static void extractKeyRange(List<KeyRange> keyRanges, Filter f) {
    FilterType type = f.getType();
    switch (type) {
      case Not:
      case Value:
      case Path:
      case Bool:
      case Expr:
      case In:
        break;
      case Key:
        keyRanges.add(getKeyRangesFromKeyFilter((KeyFilter) f));
        break;
      case And:
        KeyRange range = getKeyRangeFromAndFilter((AndFilter) f);
        if (range != null) keyRanges.add(range);
        break;
      case Or:
        List<KeyRange> ranges = getKeyRangeFromOrFilter((OrFilter) f);
        if (!ranges.isEmpty()) {
          keyRanges.addAll(ranges);
        }
        break;
      default:
        throw new SQLParserException(String.format("Illegal token [%s] in extractKeyRange.", type));
    }
  }

  private static List<KeyRange> getKeyRangeFromOrFilter(OrFilter filter) {
    List<KeyRange> keyRanges = new ArrayList<>();
    filter.getChildren().forEach(f -> extractKeyRange(keyRanges, f));
    return unionKeyRanges(keyRanges);
  }

  private static KeyRange getKeyRangeFromAndFilter(AndFilter filter) {
    List<KeyRange> keyRanges = new ArrayList<>();
    filter.getChildren().forEach(f -> extractKeyRange(keyRanges, f));
    return intersectKeyRanges(keyRanges);
  }

  private static KeyRange getKeyRangesFromKeyFilter(KeyFilter filter) {
    switch (filter.getOp()) {
      case L:
      case L_AND:
        return new KeyRange(0, filter.getValue());
      case LE:
      case LE_AND:
        return new KeyRange(0, filter.getValue() + 1);
      case G:
      case G_AND:
        return new KeyRange(filter.getValue() + 1, Long.MAX_VALUE);
      case GE:
      case GE_AND:
        return new KeyRange(filter.getValue(), Long.MAX_VALUE);
      case E:
      case E_AND:
        return new KeyRange(filter.getValue(), filter.getValue() + 1);
      case NE:
      case NE_AND:
        throw new SQLParserException("Not support [!=] in delete clause.");
      default:
        throw new SQLParserException(
            String.format("Unknown op [%s] in getKeyRangesFromKeyFilter.", filter.getOp()));
    }
  }

  private static List<KeyRange> unionKeyRanges(List<KeyRange> keyRanges) {
    if (keyRanges == null || keyRanges.isEmpty()) return new ArrayList<>();
    keyRanges.sort(
        (tr1, tr2) -> {
          long diff = tr1.getBeginKey() - tr2.getBeginKey();
          return diff == 0 ? 0 : diff > 0 ? 1 : -1;
        });

    List<KeyRange> res = new ArrayList<>();

    KeyRange cur = keyRanges.get(0);
    for (int i = 1; i < keyRanges.size(); i++) {
      KeyRange union = unionTwoKeyRanges(cur, keyRanges.get(i));
      if (union == null) {
        res.add(cur);
        cur = keyRanges.get(i);
      } else {
        cur = union;
      }
    }
    res.add(cur);
    return res;
  }

  private static KeyRange unionTwoKeyRanges(KeyRange first, KeyRange second) {
    if (first.getEndKey() < second.getBeginKey() || first.getBeginKey() > second.getEndKey()) {
      return null;
    }
    long begin = Math.min(first.getBeginKey(), second.getBeginKey());
    long end = Math.max(first.getEndKey(), second.getEndKey());
    return new KeyRange(begin, end);
  }

  private static KeyRange intersectKeyRanges(List<KeyRange> keyRanges) {
    if (keyRanges == null || keyRanges.isEmpty()) return null;
    KeyRange ret = keyRanges.get(0);
    for (int i = 1; i < keyRanges.size(); i++) {
      ret = intersectTwoKeyRanges(ret, keyRanges.get(i));
    }
    return ret;
  }

  private static KeyRange intersectTwoKeyRanges(KeyRange first, KeyRange second) {
    if (first == null || second == null) return null;
    if (first.getEndKey() < second.getBeginKey() || first.getBeginKey() > second.getEndKey())
      return null;

    long begin = Math.max(first.getBeginKey(), second.getBeginKey());
    long end = Math.min(first.getEndKey(), second.getEndKey());
    return new KeyRange(begin, end);
  }

  public static Filter getSubFilterFromPatterns(Filter filter, List<String> patterns) {
    Filter filterWithoutNot = removeNot(filter);
    Filter filterWithTrue =
        setTrue(
            filterWithoutNot,
            new Predicate<String>() {
              @Override
              public boolean test(String s) {
                for (String pattern : patterns) {
                  if (s.equals(pattern)) {
                    return true;
                  } else if (s.contains("*") && pattern.matches(StringUtils.reformatPath(s))) {
                    return true;
                  } else if (pattern.contains("*")
                      && s.matches(StringUtils.reformatPath(pattern))) {
                    return true;
                  }
                }
                return false;
              }
            });
    return mergeTrue(filterWithTrue);
  }

  public static Filter getSubFilterFromPrefix(Filter filter, String prefix) {
    Filter filterWithoutNot = removeNot(filter);
    Filter filterWithTrue =
        setTrue(
            filterWithoutNot,
            new Predicate<String>() {
              @Override
              public boolean test(String s) {
                return s.startsWith(prefix + ".");
              }
            });
    return mergeTrue(filterWithTrue);
  }

  public static Filter getSubFilterFromFragment(Filter filter, ColumnsInterval columnsInterval) {
    Filter filterWithoutNot = removeNot(filter);
    Filter filterWithTrue =
        setTrue(
            filterWithoutNot,
            new Predicate<String>() {
              @Override
              public boolean test(String s) {
                return columnRangeContainPath(columnsInterval, s);
              }
            });
    return mergeTrue(filterWithTrue);
  }

  public static Filter getSubFilterFromFragments(
      Filter filter, List<ColumnsInterval> columnsIntervals) {
    Filter filterWithoutNot = removeNot(filter);
    Filter filterWithTrue =
        setTrue(
            filterWithoutNot,
            new Predicate<String>() {
              @Override
              public boolean test(String s) {
                return columnsIntervals.stream()
                    .anyMatch(columnsInterval -> columnRangeContainPath(columnsInterval, s));
              }
            });
    return mergeTrue(filterWithTrue);
  }

  public static Filter removeWildCardOrFilterByFragment(
      Filter filter, Set<FragmentMeta> fragmentMetaSet) {
    Filter filterWithTrue = setWildCardOrFilterTrueByFragment(filter, fragmentMetaSet);
    return mergeTrue(filterWithTrue);
  }

  /**
   * filter中的带*通配符的path的orFilter,如果该path匹配上多个column range不同的分片，不下推。
   *
   * @param filter 要处理的filter
   * @param fragmentMetaSet 所有的分片信息
   * @return 处理后的filter
   */
  public static Filter setWildCardOrFilterTrueByFragment(
      Filter filter, Set<FragmentMeta> fragmentMetaSet) {
    switch (filter.getType()) {
      case Or:
        List<Filter> orChildren = ((OrFilter) filter).getChildren();
        for (int i = 0; i < orChildren.size(); i++) {
          Filter childFilter =
              setWildCardOrFilterTrueByFragment(orChildren.get(i), fragmentMetaSet);
          orChildren.set(i, childFilter);
        }
        return new OrFilter(orChildren);
      case And:
        List<Filter> andChildren = ((AndFilter) filter).getChildren();
        for (int i = 0; i < andChildren.size(); i++) {
          Filter childFilter =
              setWildCardOrFilterTrueByFragment(andChildren.get(i), fragmentMetaSet);
          andChildren.set(i, childFilter);
        }
        return new AndFilter(andChildren);
      case Value:
        String path = ((ValueFilter) filter).getPath();
        Op valueOp = ((ValueFilter) filter).getOp();

        if (path.contains("*")
            && Op.isOrOp(valueOp)
            && wildcardPathMatchMultiFragments(path, fragmentMetaSet)) {
          return new BoolFilter(true);
        }

        return filter;

      case In:
        String inPath = ((InFilter) filter).getPath();
        InFilter.InOp inOp = ((InFilter) filter).getInOp();
        if (inPath.contains("*")
            && inOp.isOrOp()
            && wildcardPathMatchMultiFragments(inPath, fragmentMetaSet)) {
          return new BoolFilter(true);
        }
        return filter;
      case Path:
        String pathA = ((PathFilter) filter).getPathA();
        String pathB = ((PathFilter) filter).getPathB();
        Op pathOp = ((PathFilter) filter).getOp();

        if (pathA.contains("*")
            && Op.isOrOp(pathOp)
            && wildcardPathMatchMultiFragments(pathA, fragmentMetaSet)) {
          return new BoolFilter(true);
        } else if (pathB.contains("*")
            && Op.isOrOp(pathOp)
            && wildcardPathMatchMultiFragments(pathB, fragmentMetaSet)) {
          return new BoolFilter(true);
        }

        return filter;
      default:
        return filter;
    }
  }

  /**
   * 判断filter中的带*通配符的path的orFilter,该path是否能匹配上多个column range不同的分片。
   *
   * @param path 带*通配符的path
   * @param fragmentMetaSet 所有的分片信息
   * @return true: 匹配上多个column range不同的分片，false: 匹配不上或者只匹配上一个column range的分片
   */
  private static boolean wildcardPathMatchMultiFragments(
      String path, Set<FragmentMeta> fragmentMetaSet) {
    ColumnsInterval columnsInterval = null;
    for (FragmentMeta fragmentMeta : fragmentMetaSet) {
      if (columnRangeContainPath(fragmentMeta.getColumnsInterval(), path)) {
        if (columnsInterval != null && !columnsInterval.equals(fragmentMeta.getColumnsInterval())) {
          return true;
        } else if (columnsInterval == null) {
          columnsInterval = fragmentMeta.getColumnsInterval();
        }
      }
    }
    return false;
  }

  /** 判断filter的path是否是聚合函数或UDF函数 */
  private static boolean isFunction(String path) {
    String pattern =
        "[^!&()+=|'%`;,<>?\\t\\n\u2E80\u2E81\u2E82\u2E83\u2E84\u2E85\\x00-\\x1F\\x7F\\[\\]\\-*\\s]\\(.+\\)";
    Matcher matcher = Pattern.compile(pattern).matcher(path);
    return matcher.find();
  }

  /** 判断filter的path是否在当前的ColumnsRange中 */
  private static boolean columnRangeContainPath(ColumnsInterval interval, String path) {
    if ((interval.getStartColumn() == null || interval.getStartColumn().compareTo(path) <= 0)
        && (interval.getEndColumn() == null || interval.getEndColumn().compareTo(path) > 0)) {
      return true;
    } else if (!path.contains("*")) {
      return false;
    }

    // 对带*通配符的path进行处理
    String pathPrefix = path.substring(0, path.indexOf("*"));
    String startColumnPrefix = interval.getStartColumn() == null ? "" : interval.getStartColumn();
    startColumnPrefix =
        startColumnPrefix.length() <= pathPrefix.length()
            ? startColumnPrefix
            : startColumnPrefix.substring(0, pathPrefix.length());
    String endColumnPrefix = interval.getEndColumn() == null ? "" : interval.getEndColumn();
    endColumnPrefix =
        endColumnPrefix.length() <= pathPrefix.length()
            ? endColumnPrefix
            : endColumnPrefix.substring(0, pathPrefix.length());
    if ((startColumnPrefix.isEmpty() || startColumnPrefix.compareTo(pathPrefix) <= 0)
        && (endColumnPrefix.isEmpty() || endColumnPrefix.compareTo(pathPrefix) > 0)) {
      return true;
    }

    String endColumnSuffix = interval.getEndColumn() == null ? "" : interval.getEndColumn();
    endColumnSuffix =
        endColumnSuffix.length() <= pathPrefix.length()
            ? ""
            : endColumnSuffix.substring(pathPrefix.length());
    boolean endColumnSuffixIsAllSharp = endColumnSuffix.matches("^#+$");

    String startColumn = interval.getStartColumn() == null ? "" : interval.getStartColumn();
    String endColumn = interval.getEndColumn() == null ? "" : interval.getEndColumn();
    String endColumnCutStartColumn =
        endColumn.length() <= startColumn.length() ? "" : endColumn.substring(startColumn.length());
    boolean endColumnCutStartColumnIsAllSharp = endColumnCutStartColumn.matches("^#+$");
    if (!endColumnSuffix.isEmpty()
        && endColumnPrefix.compareTo(pathPrefix) == 0
        && !endColumnSuffixIsAllSharp
        && (endColumn.startsWith(startColumn) || !endColumnCutStartColumnIsAllSharp)) {
      return true;
    }

    return false;
  }

  private static Filter setTrue(Filter filter, Predicate<String> predicate) {
    switch (filter.getType()) {
      case Or:
        List<Filter> orChildren = ((OrFilter) filter).getChildren();
        for (int i = 0; i < orChildren.size(); i++) {
          Filter childFilter = setTrue(orChildren.get(i), predicate);
          orChildren.set(i, childFilter);
        }
        return new OrFilter(orChildren);
      case And:
        List<Filter> andChildren = ((AndFilter) filter).getChildren();
        for (int i = 0; i < andChildren.size(); i++) {
          Filter childFilter = setTrue(andChildren.get(i), predicate);
          andChildren.set(i, childFilter);
        }
        return new AndFilter(andChildren);
      case Value:
      case In:
        String path;
        boolean isOrOp;
        if (filter.getType() == FilterType.Value) {
          path = ((ValueFilter) filter).getPath();
          isOrOp = Op.isOrOp(((ValueFilter) filter).getOp());
        } else {
          path = ((InFilter) filter).getPath();
          isOrOp = ((InFilter) filter).getInOp().isOrOp();
        }
        if (isFunction(path)) {
          return new BoolFilter(true);
        }
        if (!predicate.test(path)) {
          return new BoolFilter(true);
        }
        if (isOrOp && path.contains("*")) {
          return new BoolFilter(true);
        }
        return filter;
      case Path:
        String pathA = ((PathFilter) filter).getPathA();
        String pathB = ((PathFilter) filter).getPathB();
        if (Op.isOrOp(((PathFilter) filter).getOp())
            && (pathA.contains("*") || pathB.contains("*"))) {
          return new BoolFilter(true);
        }
        if (!predicate.test(pathA) || !predicate.test(pathB)) {
          return new BoolFilter(true);
        }
        return filter;
      case Expr:
        ExprFilter exprFilter = (ExprFilter) filter;
        List<String> pathAList = ExprUtils.getPathFromExpr(exprFilter.getExpressionA());
        List<String> pathBList = ExprUtils.getPathFromExpr(exprFilter.getExpressionB());
        boolean pathAHasStar = pathAList.stream().anyMatch(s -> s.contains("*"));
        boolean pathBHasStar = pathBList.stream().anyMatch(s -> s.contains("*"));
        if (Op.isOrOp(((ExprFilter) filter).getOp()) && (pathAHasStar || pathBHasStar)) {
          return new BoolFilter(true);
        }
        boolean matchPathA = pathAList.stream().allMatch(predicate);
        boolean matchPathB = pathBList.stream().allMatch(predicate);
        if (!matchPathA || !matchPathB) {
          return new BoolFilter(true);
        }
        return filter;
      default:
        return filter;
    }
  }

  public static Filter mergeTrue(Filter filter) {
    switch (filter.getType()) {
      case Or:
        List<Filter> orChildren = ((OrFilter) filter).getChildren();
        orChildren.replaceAll(LogicalFilterUtils::mergeTrue);
        List<Filter> orRemovedList = new ArrayList<>();
        for (Filter childFilter : orChildren) {
          if (childFilter.getType() == FilterType.Bool) {
            if (((BoolFilter) childFilter).isTrue()) {
              return new BoolFilter(true);
            } else {
              orRemovedList.add(childFilter);
            }
          }
        }
        orChildren.removeAll(orRemovedList);
        if (orChildren.size() == 0) {
          return new BoolFilter(false);
        } else if (orChildren.size() == 1) {
          return orChildren.get(0);
        } else {
          return new OrFilter(orChildren);
        }
      case And:
        List<Filter> andChildren = ((AndFilter) filter).getChildren();
        andChildren.replaceAll(LogicalFilterUtils::mergeTrue);
        List<Filter> andRemovedList = new ArrayList<>();
        for (Filter childFilter : andChildren) {
          if (childFilter.getType() == FilterType.Bool) {
            if (((BoolFilter) childFilter).isTrue()) {
              andRemovedList.add(childFilter);
            } else {
              return new BoolFilter(false);
            }
          }
        }
        andChildren.removeAll(andRemovedList);
        if (andChildren.size() == 0) {
          return new BoolFilter(true);
        } else if (andChildren.size() == 1) {
          return andChildren.get(0);
        } else {
          return new AndFilter(andChildren);
        }
      default:
        return filter;
    }
  }

  /** 去除filter中不符合Project的Pattern的Path，这部分无法下推 */
  public static Filter removePathByPatterns(Filter filter, List<String> patterns) {
    Filter newFilter = removePath(filter, patterns);
    return mergeTrue(newFilter);
  }

  private static boolean isInPatterns(String path, List<String> patterns) {
    for (String pattern : patterns) {
      String regexPattern = pattern;
      regexPattern = regexPattern.replaceAll("[.^${}]", "\\\\$0");
      regexPattern = regexPattern.replace("*", ".*");
      regexPattern = "^" + regexPattern + "$";
      Matcher matcher = Pattern.compile(regexPattern).matcher(path);
      if (matcher.find()) {
        return true;
      }
    }
    return false;
  }

  private static Filter removePath(Filter filter, List<String> patterns) {
    switch (filter.getType()) {
      case Or:
        List<Filter> orChildren = ((OrFilter) filter).getChildren();
        for (Filter orChild : orChildren) {
          Filter newFilter = removePath(orChild, patterns);
          orChildren.set(orChildren.indexOf(orChild), newFilter);
        }
        break;
      case And:
        List<Filter> andChildren = ((AndFilter) filter).getChildren();
        for (Filter andChild : andChildren) {
          Filter newFilter = removePath(andChild, patterns);
          andChildren.set(andChildren.indexOf(andChild), newFilter);
        }
        break;
      case Value:
        String path = ((ValueFilter) filter).getPath();
        if (!isInPatterns(path, patterns)) {
          return new BoolFilter(true);
        }
        return filter;
      case In:
        String inPath = ((InFilter) filter).getPath();
        if (!isInPatterns(inPath, patterns)) {
          return new BoolFilter(true);
        }
        return filter;
      case Path:
        String pathA = ((PathFilter) filter).getPathA();
        String pathB = ((PathFilter) filter).getPathB();
        if (!isInPatterns(pathA, patterns) || !isInPatterns(pathB, patterns)) {
          return new BoolFilter(true);
        }
        return filter;
      default:
        return filter;
    }
    return filter;
  }

  /** 合并两个filter,并且去除重复的Filter */
  public static Filter mergeFilter(Filter filter1, Filter filter2) {
    if (filter1 == null) {
      return filter2;
    }
    if (filter2 == null) {
      return filter1;
    }

    // filter有重复的情况
    List<Filter> andChildren1 = new ArrayList<>();
    List<Filter> andChildren2 = new ArrayList<>();

    if (filter1.getType() == FilterType.And) {
      andChildren1.addAll(((AndFilter) filter1).getChildren());
    } else {
      andChildren1.add(filter1);
    }
    if (filter2.getType() == FilterType.And) {
      andChildren2.addAll(((AndFilter) filter2).getChildren());
    } else {
      andChildren2.add(filter2);
    }

    List<Filter> andChildren = new ArrayList<>(andChildren1);
    for (Filter child2 : andChildren2) {
      boolean isExist = false;
      for (Filter child1 : andChildren1) {
        if (child1.toString().equals(child2.toString())) {
          isExist = true;
          break;
        }
      }
      if (!isExist) {
        andChildren.add(child2);
      }
    }

    return new AndFilter(andChildren);
  }

  /**
   * 获取filter中的所有ExprFilter
   *
   * @param filter 给定的大filter
   * @return filter中的所有ExprFilter的List
   */
  public static List<ExprFilter> getExprFilters(Filter filter) {
    List<ExprFilter> exprFilters = new ArrayList<>();
    filter.accept(
        new FilterVisitor() {
          @Override
          public void visit(AndFilter filter) {}

          @Override
          public void visit(OrFilter filter) {}

          @Override
          public void visit(NotFilter filter) {}

          @Override
          public void visit(KeyFilter filter) {}

          @Override
          public void visit(ValueFilter filter) {}

          @Override
          public void visit(PathFilter filter) {}

          @Override
          public void visit(BoolFilter filter) {}

          @Override
          public void visit(ExprFilter exprFilter) {
            exprFilters.add(exprFilter);
          }

          @Override
          public void visit(InFilter filter) {}
        });
    return exprFilters;
  }

  public static Set<String> getPathsFromFilter(Filter filter) {
    final Set<String> paths = new HashSet<>();
    filter.accept(
        new FilterVisitor() {
          @Override
          public void visit(AndFilter filter) {}

          @Override
          public void visit(OrFilter filter) {}

          @Override
          public void visit(NotFilter filter) {}

          @Override
          public void visit(KeyFilter filter) {}

          @Override
          public void visit(ValueFilter filter) {
            paths.add(filter.getPath());
          }

          @Override
          public void visit(PathFilter filter) {
            paths.add(filter.getPathA());
            paths.add(filter.getPathB());
          }

          @Override
          public void visit(BoolFilter filter) {}

          @Override
          public void visit(ExprFilter filter) {
            paths.addAll(ExprUtils.getPathFromExpr(filter.getExpressionA()));
            paths.addAll(ExprUtils.getPathFromExpr(filter.getExpressionB()));
          }

          @Override
          public void visit(InFilter filter) {
            paths.add(filter.getPath());
          }
        });
    return paths;
  }

  /**
   * 将Filter分解为一系列AND连接的子条件，如果顶层Filter不是AND连接的话，转换为CNF再分解
   *
   * @param filter 待分解的Filter
   * @return 分解后的子条件列表
   */
  public static List<Filter> splitFilter(Filter filter) {
    if (filter == null) {
      return new ArrayList<>();
    }

    List<Filter> splitFilter = new ArrayList<>();
    if (filter.getType() != FilterType.And) {
      filter = toCNF(filter.copy());
    }

    if (filter.getType() != FilterType.And) {
      splitFilter.add(filter);
    } else {
      AndFilter andFilter = (AndFilter) filter;
      andFilter.getChildren().stream()
          .map(LogicalFilterUtils::splitFilter)
          .forEach(splitFilter::addAll);
    }
    return splitFilter;
  }

  /**
   * 判断一个值过滤或 IN 过滤的常量里有没有“真正的二进制”，即不能当作字符串处理的 BINARY 值（判定规则见 {@link
   * BinaryValueUtils#isText(byte[])}）。
   *
   * <p>很多数据源只能按字符串比较，这样的常量没法正确下推给它们，调用方据此决定是否放弃下推这个条件。
   *
   * @return true 表示常量里至少有一个这样的二进制值；false 表示没有，或者不是值过滤 / IN 过滤
   */
  public static boolean hasNonTextBinaryConstant(Filter filter) {
    switch (filter.getType()) {
      case Value:
        return isNonTextBinary(((ValueFilter) filter).getValue());
      case In:
        return ((InFilter) filter)
            .getValues().stream().anyMatch(LogicalFilterUtils::isNonTextBinary);
      default:
        return false;
    }
  }

  /**
   * 生成下推给数据源的过滤条件：条件里有数据源处理不了的部分时，改用超集下推，否则原样下推。
   *
   * <p>超集下推（{@link #superSetPushDown}）会把处理不了的条件换成 true，数据源因此会多返回一些行，再由 IGinX 在内存中按原条件精确过滤，
   * 结果仍然正确。原样下推则让数据源按原条件过滤，只返回需要的行。判断与改写前都会先展开 NOT：否则像 {@code NOT(s = 'hello')} 这类条件里，内层 {@code =}
   * 会被误判为“支持”，从而跳过超集改写，而消除 NOT 后得到的 {@code !=} 才是数据源真正处理不了的。
   *
   * @param matcher 判断一个原子条件数据源能否处理，返回 true 表示处理不了
   * @return 不需要超集下推时返回传入的 filter 本身；否则返回改写后的副本，传入的 filter 不会被修改
   */
  public static Filter superSetPushDownIfMatch(Filter filter, Predicate<Filter> matcher) {
    if (filter == null) {
      return null;
    }
    // 必须先消除 NOT 再判断：NOT 会把支持的条件（如 =）变成不支持的条件（如 !=）
    Filter withoutNot = removeNot(filter.copy());
    if (!containsMatch(withoutNot, matcher)) {
      return filter;
    }
    return superSetPushDown(filter.copy(), matcher);
  }

  /**
   * 判断过滤条件里有没有满足 matcher 的部分，会递归检查 AND / OR / NOT 内部的所有子条件。
   *
   * <p>用来在下推前判断有没有数据源处理不了的条件，从而决定要不要改用超集下推。
   *
   * @return true 表示至少有一个子条件（或条件本身）满足 matcher；false 表示都不满足
   */
  public static boolean containsMatch(Filter filter, Predicate<Filter> matcher) {
    if (matcher.test(filter)) {
      return true;
    }
    switch (filter.getType()) {
      case And:
        return ((AndFilter) filter).getChildren().stream().anyMatch(f -> containsMatch(f, matcher));
      case Or:
        return ((OrFilter) filter).getChildren().stream().anyMatch(f -> containsMatch(f, matcher));
      case Not:
        return containsMatch(((NotFilter) filter).getChild(), matcher);
      default:
        return false;
    }
  }

  private static boolean isNonTextBinary(Value value) {
    return value != null
        && value.getDataType() == DataType.BINARY
        && value.getBinaryV() != null
        && !BinaryValueUtils.isText(value.getBinaryV());
  }

  /**
   * 超集下推：把数据源处理不了的原子条件换成 true，得到一个“更宽松”的条件下推给数据源。
   *
   * <p>数据源按宽松条件返回的行一定包含所有满足原条件的行，可能还有多余的行，多余的行由 IGinX 在内存中按原条件过滤掉。先展开 NOT 是因为 NOT
   * 会把“更宽松”反转成“更严格”，导致漏行。
   *
   * @param unsupportedFilterMatcher 判断一个原子条件数据源能否处理，返回 true 表示处理不了、需要换成 true
   */
  public static Filter superSetPushDown(Filter filter, Predicate<Filter> unsupportedFilterMatcher) {
    Filter removedNotFilter = LogicalFilterUtils.removeNot(filter);
    Filter setUnsupportedFilterAsTrue =
        transform(
            removedNotFilter,
            f -> {
              if (unsupportedFilterMatcher.test(f)) {
                return new BoolFilter(true);
              }
              return f;
            });
    return LogicalFilterUtils.mergeTrue(setUnsupportedFilterAsTrue);
  }

  public static Filter transform(Filter filter, Function<Filter, Filter> mapper) {
    Filter mappedFilter = Objects.requireNonNull(mapper.apply(filter));
    if (mappedFilter != filter) {
      return mappedFilter;
    }
    switch (filter.getType()) {
      case Key:
      case Value:
      case Path:
      case Expr:
      case Bool:
      case In:
        return filter;
      case And:
        AndFilter andFilter = (AndFilter) filter;
        List<Filter> andChildren =
            andFilter.getChildren().stream()
                .map(f -> transform(f, mapper))
                .collect(Collectors.toList());
        return new AndFilter(andChildren);
      case Or:
        OrFilter orFilter = (OrFilter) filter;
        List<Filter> orChildren =
            orFilter.getChildren().stream()
                .map(f -> transform(f, mapper))
                .collect(Collectors.toList());
        return new OrFilter(orChildren);
      case Not:
      default:
        throw new IllegalArgumentException("unsupported filter: " + filter);
    }
  }
}
