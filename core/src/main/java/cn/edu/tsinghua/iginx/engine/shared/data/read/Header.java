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
package cn.edu.tsinghua.iginx.engine.shared.data.read;

import static cn.edu.tsinghua.iginx.engine.shared.Constants.RESERVED_COLS;

import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.expr.KeyExpression;
import cn.edu.tsinghua.iginx.engine.shared.operator.MarkJoin;
import cn.edu.tsinghua.iginx.thrift.ColumnRole;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import java.util.*;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public final class Header {

  public static final Header EMPTY_HEADER = new Header(Collections.emptyList());

  public static final Header EMPTY_HEADER_WITH_KEY = new Header(Field.KEY, Collections.emptyList());

  public static final Header SHOW_COLUMNS_HEADER =
      new Header(
          Arrays.asList(new Field("Path", DataType.BINARY), new Field("Type", DataType.BINARY)));

  private final Field key;

  private final List<Field> fields;

  private final List<ColumnRole> columnRoles;

  private final boolean retainAllNullRows;

  private final Map<String, Integer> indexMap;

  private final Map<Field, List<Integer>> duplicateIndexes;

  private final Map<String, List<Integer>> patternIndexCache;

  private List<DataType> types = null;

  public Header(List<Field> fields) {
    this(null, fields);
  }

  public Header(Field key, List<Field> fields) {
    this(key, fields, null);
  }

  public Header(Field key, List<Field> fields, List<ColumnRole> columnRoles) {
    // An empty storage fragment (including one filtered by tags) is not SELECT KEY.
    // Only an explicit key projection may retain rows with no value columns.
    this(key, fields, columnRoles, columnRoles != null && key != null && fields.isEmpty());
  }

  /** Each ROW_KEY references Row.key; all other positions consume one field in order. */
  public Header(
      Field key, List<Field> fields, List<ColumnRole> columnRoles, boolean retainAllNullRows) {
    this.key = key;
    this.retainAllNullRows = retainAllNullRows;
    List<ColumnRole> roles = new ArrayList<>();
    if (columnRoles == null) {
      if (key != null) {
        roles.add(ColumnRole.ROW_KEY);
      }
      this.fields = fields;
      for (Field field : fields) {
        roles.add(field.getRole());
      }
    } else {
      roles.addAll(columnRoles);
      int keyCount = Collections.frequency(roles, ColumnRole.ROW_KEY);
      if (roles.contains(null)
          || (keyCount > 0) != (key != null)
          || roles.size() - keyCount != fields.size()) {
        throw new IllegalArgumentException("Column roles do not match the row key and fields");
      }
      this.fields = new ArrayList<>(fields.size());
      for (ColumnRole role : roles) {
        if (role != ColumnRole.ROW_KEY) {
          this.fields.add(fields.get(this.fields.size()).withRole(role));
        }
      }
    }
    this.columnRoles = Collections.unmodifiableList(roles);
    this.indexMap = new HashMap<>();
    for (int i = 0; i < fields.size(); i++) {
      this.indexMap.put(fields.get(i).getFullName(), i);
    }
    if (indexMap.size() == fields.size()) {
      duplicateIndexes = Collections.emptyMap();
    } else {
      duplicateIndexes = new HashMap<>();
      for (int i = 0; i < this.fields.size(); i++) {
        Field field = this.fields.get(i);
        duplicateIndexes.computeIfAbsent(field, ignored -> new ArrayList<>()).add(i);
      }
    }
    for (int i = 0; i < fields.size(); i++) {
      String alias = fields.get(i).getJoinAlias();
      if (alias != null) {
        indexMap.putIfAbsent(alias, i);
      }
    }
    this.patternIndexCache = new HashMap<>();
  }

  public Field getKey() {
    return key;
  }

  public List<ColumnRole> getColumnRoles() {
    return columnRoles;
  }

  public boolean isRetainAllNullRows() {
    return retainAllNullRows;
  }

  public List<Field> getFields() {
    return fields;
  }

  public Field getField(int index) {
    return fields.get(index);
  }

  public Field getFieldByName(String name) {
    int index = indexOf(name);
    if (index == -1) {
      return null;
    }
    return fields.get(index);
  }

  public int getFieldSize() {
    return fields.size();
  }

  public boolean hasKey() {
    return key != null;
  }

  /** Match equal fields across fragments, keeping every occurrence within each input. */
  public static Header mergeFragments(List<Header> headers) {
    List<Field> fields = new ArrayList<>();
    Map<Field, Integer> counts = new HashMap<>();
    boolean retainAllNullRows = false;
    for (Header header : headers) {
      retainAllNullRows |= header.isRetainAllNullRows();
      Map<Field, Integer> seen = new HashMap<>();
      for (Field field : header.getFields()) {
        int occurrence = seen.merge(field, 1, Integer::sum);
        if (occurrence > counts.getOrDefault(field, 0)) {
          fields.add(field);
          counts.put(field, occurrence);
        }
      }
    }
    return new Header(headers.get(0).getKey(), fields, null, retainAllNullRows);
  }

  public int indexOf(Field field) {
    List<Integer> duplicates = duplicateIndexes.get(field);
    if (duplicates != null) {
      for (int index : duplicates) {
        if (fields.get(index) == field) {
          return index;
        }
      }
      return duplicates.get(0);
    }
    int index = indexOf(field.getFullName());
    return index >= 0 && fields.get(index).equals(field) ? index : -1;
  }

  /** Match the nth occurrence of an equal field across fragments, including repeated slots. */
  public int matchingIndex(Header source, int sourceIndex) {
    Field field = source.getField(sourceIndex);
    List<Integer> from = source.duplicateIndexes.get(field);
    int occurrence = from == null ? 0 : Collections.binarySearch(from, sourceIndex);
    List<Integer> to = duplicateIndexes.get(field);
    if (to == null) {
      return occurrence == 0 ? indexOf(field) : -1;
    }
    return occurrence < to.size() ? to.get(occurrence) : -1;
  }

  public int indexOf(String name) {
    int index = indexMap.getOrDefault(name, -1);
    return index >= 0 && isJoinKey(fields.get(index)) ? -1 : index;
  }

  /** Only explicit re-keying can retain an old key alongside a current row key. */
  public boolean isJoinKey(Field field) {
    return !hasKey() && field.getRole() == ColumnRole.SOURCE_KEY;
  }

  /** Columns that a plan adds for its own use are only selected by their full names. */
  public static boolean isInternal(Field field) {
    return field.getName().startsWith(KeyExpression.KEY_PREFIX)
        || field.getName().startsWith(MarkJoin.MARK_PREFIX)
        || field.getName().startsWith(MarkJoin.RENAMED_PREFIX);
  }

  private static boolean matches(Predicate<String> pattern, String text, Field field) {
    return text.equals(field.getJoinAlias())
        || (pattern.test(field.getName()) && !(isInternal(field) && StringUtils.isPattern(text)));
  }

  public List<Integer> patternIndexOf(String pattern) {
    if (patternIndexCache.containsKey(pattern)) {
      return patternIndexCache.get(pattern);
    } else {
      List<Integer> indexList = new ArrayList<>();
      Predicate<String> matches = StringUtils.toColumnMatcher(pattern);
      for (int i = 0; i < fields.size(); i++) {
        if (!isJoinKey(fields.get(i)) && matches(matches, pattern, fields.get(i))) {
          indexList.add(i);
        }
      }
      patternIndexCache.put(pattern, indexList);
      return indexList;
    }
  }

  public List<DataType> getDataTypes() {
    if (types != null) {
      return types;
    }
    types = new ArrayList<>();
    fields.forEach(field -> types.add(field.getType()));
    return types;
  }

  @Override
  public String toString() {
    return "Header{" + "key=" + key + ", fields=" + fields + '}';
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    Header header = (Header) o;
    return Objects.equals(key, header.key)
        && Objects.equals(fields, header.fields)
        && columnRoles.equals(header.columnRoles)
        && retainAllNullRows == header.retainAllNullRows
        && Objects.equals(indexMap, header.indexMap);
  }

  /**
   * 根据Project算子的patterns和isRemainKey计算投影后的header
   *
   * @param patterns Project算子参数
   * @param isRemainKey Project算子参数
   * @return 投影后的header、投影列的旧索引indexList
   */
  public Pair<Header, List<Integer>> projectedHeader(List<String> patterns, boolean isRemainKey) {
    List<Field> targetFields = new ArrayList<>();
    List<Integer> indexList = new ArrayList<>();
    List<Predicate<String>> matchers = new ArrayList<>();
    for (String pattern : patterns) {
      matchers.add(StringUtils.toColumnMatcher(pattern));
    }
    for (int i = 0; i < fields.size(); i++) {
      Field field = getField(i);
      // Physical JOIN slots are not selectable, including by '*' and qualified paths.
      if (isJoinKey(field)) continue;
      if (isRemainKey && field.getRole() == ColumnRole.SOURCE_KEY) {
        targetFields.add(field);
        indexList.add(i);
        continue;
      }
      for (int j = 0; j < matchers.size(); j++) {
        if (matches(matchers.get(j), patterns.get(j), field)
            || patterns.get(j).equals(field.getFullName())) {
          targetFields.add(field);
          indexList.add(i);
          break;
        }
      }
    }
    return new Pair<>(withFields(targetFields), indexList);
  }

  /** Drop the other fields. The row key and the remaining fields keep their order. */
  public Header retainFields(Set<Integer> indexes) {
    List<Field> retained = new ArrayList<>(indexes.size());
    List<ColumnRole> roles = new ArrayList<>();
    int index = 0;
    for (ColumnRole role : columnRoles) {
      if (role == ColumnRole.ROW_KEY) {
        roles.add(role);
      } else if (indexes.contains(index++)) {
        retained.add(fields.get(index - 1));
        roles.add(role);
      }
    }
    return new Header(key, retained, roles, retainAllNullRows);
  }

  private Header withFields(List<Field> targetFields) {
    if (!fields.equals(targetFields)) {
      return withDefaultRoles(targetFields);
    }
    // A JOIN alias belongs to this query block only. Field equality describes
    // physical columns and deliberately does not include lookup aliases.
    for (int i = 0; i < fields.size(); i++) {
      if (!Objects.equals(fields.get(i).getJoinAlias(), targetFields.get(i).getJoinAlias())) {
        return new Header(key, targetFields, columnRoles, retainAllNullRows);
      }
    }
    return this;
  }

  private Header withDefaultRoles(List<Field> targetFields) {
    // Dropping internal JOIN slots must not drop a matched or NULL-padded result row.
    boolean retain =
        retainAllNullRows || (!hasKey() && columnRoles.contains(ColumnRole.SOURCE_KEY));
    return new Header(key, targetFields, null, retain);
  }

  public Header withSchemaPrefix(String prefix) {
    if (prefix == null) {
      return this;
    }
    List<Field> prefixed = new ArrayList<>(fields.size());
    for (Field field : fields) {
      prefixed.add(field.renamed(prefix + "." + field.getName()));
    }
    return new Header(key, prefixed, columnRoles, retainAllNullRows);
  }

  /**
   * 根据Rename算子的aliasList和ignorePatterns计算重命名后的header
   *
   * @param aliasList 旧列名和新列名，都可以含通配符；同一列出现多次时，依次使用它的下一个新列名
   * @param ignorePatterns 不重命名的列名或列名模式
   * @return 重命名后的header
   */
  public Header renamedHeader(List<Pair<String, String>> aliasList, List<String> ignorePatterns)
      throws PhysicalException {
    Map<String, List<Integer>> exactAliases = new HashMap<>();
    List<Integer> wildcardAliases = new ArrayList<>();
    String prefixForOthers = "";
    for (int i = 0; i < aliasList.size(); i++) {
      Pair<String, String> pair = aliasList.get(i);
      if (pair.k.equals("*") && pair.v.endsWith(".*")) {
        prefixForOthers = pair.v.substring(0, pair.v.length() - 1);
      } else if (StringUtils.isPattern(pair.k)) {
        wildcardAliases.add(i);
      } else {
        exactAliases.computeIfAbsent(pair.k, ignored -> new ArrayList<>()).add(i);
      }
    }
    Map<String, Integer> counts = new HashMap<>();
    fields.forEach(field -> counts.merge(field.getFullName(), 1, Integer::sum));

    Map<String, Integer> positions = new HashMap<>();
    List<Field> newFields = new ArrayList<>();
    for (Field field : fields) {
      String name = field.getName();
      // 如果列名在ignorePatterns中，对该列不执行rename
      if (ignorePatterns.stream().anyMatch(pattern -> StringUtils.match(name, pattern))) {
        newFields.add(field);
        continue;
      }
      List<Integer> aliases =
          new ArrayList<>(exactAliases.getOrDefault(name, Collections.emptyList()));
      // SELECT *, v AS x: the first v is one of the columns behind the wildcard
      if (!isInternal(field) && aliases.size() < counts.get(field.getFullName())) {
        for (int i : wildcardAliases) {
          if (StringUtils.match(name, aliasList.get(i).k)) {
            aliases.add(i);
          }
        }
        Collections.sort(aliases);
      }
      int position = positions.merge(field.getFullName(), 1, Integer::sum) - 1;
      if (position < aliases.size()) {
        Pair<String, String> pair = aliasList.get(aliases.get(position));
        newFields.add(field.renamed(renameByPattern(name, pair.k, pair.v)));
      } else if (!prefixForOthers.isEmpty() && !isInternal(field)) {
        newFields.add(field.renamed(prefixForOthers + name));
      } else {
        newFields.add(field);
      }
    }

    // Renaming does not move or collapse repeated ROW_KEY display positions.
    return new Header(key, newFields, columnRoles, retainAllNullRows);
  }

  /** Every wildcard of the new pattern stands for the text that the same wildcard matched. */
  private static String renameByPattern(String name, String oldPattern, String newPattern) {
    if (!StringUtils.isPattern(oldPattern) || oldPattern.equals(newPattern)) {
      return StringUtils.isPattern(oldPattern) ? name : newPattern;
    }
    String[] oldParts = oldPattern.split("[*]", -1);
    String[] newParts = newPattern.split("[*]", -1);
    if (oldParts.length != newParts.length) {
      return newPattern;
    }
    String regex = Arrays.stream(oldParts).map(Pattern::quote).collect(Collectors.joining("(.*)"));
    Matcher matcher = Pattern.compile(regex, Pattern.DOTALL).matcher(name);
    if (!matcher.matches()) {
      return newPattern;
    }
    StringBuilder renamed = new StringBuilder(newParts[0]);
    for (int i = 1; i < newParts.length; i++) {
      renamed.append(matcher.group(i)).append(newParts[i]);
    }
    return renamed.toString();
  }

  public static class ReorderedHeaderWrapped {
    Header header;
    List<Field> targetFields;
    Map<Integer, Integer> reorderMap;

    public ReorderedHeaderWrapped(
        Header header, List<Field> targetFields, Map<Integer, Integer> reorderMap) {
      this.header = header;
      this.targetFields = targetFields;
      this.reorderMap = reorderMap;
    }

    public Header getHeader() {
      return header;
    }

    public List<Field> getTargetFields() {
      return targetFields;
    }

    public Map<Integer, Integer> getReorderMap() {
      return reorderMap;
    }
  }

  public static String ambiguousColumnMessage(String name) {
    return String.format("Column '%s' is ambiguous.", name);
  }

  /**
   * 获取重新排序后的header和辅助结果，以排序数据本体
   *
   * @param patterns 需要保留的列名或列名模式
   * @param isPyUDFList 指示每列是否是udf返回的，是则不排序
   * @param excluded 不属于任何列名模式的列，例如表达式"n.v + 1"不属于"n.*"
   * @return 排序后的ReorderedHeaderWrapped类，包含header（排序后）、targetFields（保留的列的列表）、reorderMap（保留列新索引：旧索引）
   */
  public ReorderedHeaderWrapped reorderedHeaderWrapped(
      List<String> patterns, List<Boolean> isPyUDFList, Set<String> excluded)
      throws PhysicalException {
    List<Field> targetFields = new ArrayList<>();
    Map<Integer, Integer> reorderMap = new HashMap<>();
    Set<Integer> reserved = new HashSet<>();

    // 保留关键字列，只出现一次
    for (int i = 0; i < fields.size(); i++) {
      Field field = getField(i);
      if (!isJoinKey(field) && RESERVED_COLS.contains(field.getName())) {
        reorderMap.put(targetFields.size(), i);
        targetFields.add(field);
        reserved.add(i);
      }
    }

    for (int index = 0; index < patterns.size(); index++) {
      String pattern = patterns.get(index);
      List<Pair<Field, Integer>> matchedFields = new ArrayList<>();
      if (StringUtils.isPattern(pattern)) {
        for (int i = 0; i < fields.size(); i++) {
          Field field = getField(i);
          if (!isJoinKey(field)
              && !isInternal(field)
              && !reserved.contains(i)
              && !excluded.contains(field.getName())
              && StringUtils.match(field.getName(), pattern)) {
            matchedFields.add(new Pair<>(field, i));
          }
        }
      } else {
        Set<String> patternSet = new HashSet<>();
        for (int i = 0; i < fields.size(); i++) {
          Field field = getField(i);
          if (pattern.equals(field.getJoinAlias())) {
            field = field.renamed(pattern);
          }
          if (pattern.equals(field.getName()) && !isJoinKey(field) && !reserved.contains(i)) {
            if (patternSet.contains(field.getFullName())) {
              throw new PhysicalException(ambiguousColumnMessage(pattern));
            }
            matchedFields.add(new Pair<>(field, i));
            patternSet.add(field.getFullName());
          }
        }
      }
      if (!matchedFields.isEmpty()) {
        // 不对同一个UDF里返回的多列进行重新排序
        if (!isPyUDFList.get(index)) {
          matchedFields.sort(Comparator.comparing(pair -> pair.getK().getFullName()));
        }
        matchedFields.forEach(
            pair -> {
              reorderMap.put(targetFields.size(), pair.getV());
              Field selected = pair.getK();
              targetFields.add(
                  selected.getJoinAlias() == null ? selected : selected.withJoinAlias(null));
            });
      }
    }

    // Only a query that selects KEY shows the row key at another place than before the columns.
    boolean showsKey =
        patterns.stream().anyMatch(pattern -> pattern.startsWith(KeyExpression.KEY_PREFIX));
    Header target = showsKey ? withFields(targetFields) : withDefaultRoles(targetFields);
    return new ReorderedHeaderWrapped(target, targetFields, reorderMap);
  }

  /**
   * 获取重新排序后的header
   *
   * @param patterns 需要保留的列名或列名模式
   * @param isPyUDFList 指示每列是否是udf返回的，是则不排序
   * @return 排序后的header
   */
  public Header reorderedHeader(List<String> patterns, List<Boolean> isPyUDFList)
      throws PhysicalException {
    return reorderedHeaderWrapped(patterns, isPyUDFList, Collections.emptySet()).getHeader();
  }

  /** A column that the result of a query has more than once, null if there is none. */
  public String getRepeatedColumn() {
    if (duplicateIndexes.isEmpty()) {
      return null;
    }
    Set<String> names = new HashSet<>();
    for (Field field : fields) {
      if (!isJoinKey(field) && !names.add(field.getFullName())) {
        return field.getName();
      }
    }
    return null;
  }

  @Override
  public int hashCode() {
    return Objects.hash(key, fields, columnRoles, retainAllNullRows, indexMap);
  }
}
