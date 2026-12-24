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

import static cn.edu.tsinghua.iginx.sql.utils.StringEscapeUtil.unescapeStringLiteral;

import cn.edu.tsinghua.iginx.engine.shared.function.FunctionUtils;
import cn.edu.tsinghua.iginx.sql.SqlParser.FromClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.NodeNameContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.PathContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SelectContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SubqueryContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.TableReferenceContext;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.antlr.v4.runtime.tree.ParseTree;

/** Prove source separation before the first read. The reader must still bind and authorize it. */
public final class DeleteReadGuard {
  private final List<String> targets = new ArrayList<>();
  private final Set<String> targetNames = new HashSet<>();
  private ParseTree clockOwner;

  /** Lazy scans can discover incomplete data while advancing or closing a subquery stream. */
  public static List<Object> readComplete(Function<List<Supplier<String>>, List<Object>> read) {
    List<Supplier<String>> warnings = new ArrayList<>();
    List<Object> values = read.apply(warnings);
    for (Supplier<String> source : warnings) {
      String warning = source.get();
      if (warning != null) {
        throw new SQLParserException("Incomplete DELETE source: " + warning);
      }
    }
    return values;
  }

  DeleteReadGuard(List<String> paths) {
    if (paths.isEmpty()) {
      throw new SQLParserException("Missing DELETE target.");
    }
    for (String path : paths) {
      targets.add(fixedPrefix(path));
      targetNames.add(path);
      int last = path.lastIndexOf('.');
      if (last > 0) {
        targetNames.add(path.substring(0, last));
      }
    }
  }

  private static String decode(NodeNameContext node) {
    return node.getStart().getType() == SqlParser.BACK_QUOTE_STRING_LITERAL_NOT_EMPTY
        ? unescapeStringLiteral(node.getText())
        : node.getText();
  }

  private static String path(PathContext path) {
    return path.nodeName().stream().map(DeleteReadGuard::decode).collect(Collectors.joining("."));
  }

  // A table scan can read any descendant. Include the separator so that a and aa stay distinct.
  // A wildcard need not stop at a node boundary; only its literal prefix proves disjointness.
  private static String fixedPrefix(String path) {
    int star = path.indexOf('*');
    return star < 0 ? path + "." : path.substring(0, star);
  }

  private void checkSource(TableReferenceContext table) {
    if (table.path() == null) {
      if (table.subquery() == null) {
        throw new SQLParserException("Metadata scans are not supported in DELETE subqueries.");
      }
      return; // Derived table: recursively inspect its actual inputs, never its alias.
    }
    String source = fixedPrefix(path(table.path()));
    for (String target : targets) {
      if (source.startsWith(target) || target.startsWith(source)) {
        throw new SQLParserException(
            "DELETE subquery may read its target without a snapshot: " + table.path().getText());
      }
    }
  }

  private static Set<String> localNames(SelectContext select) {
    FromClauseContext from = select.fromClause();
    if (from == null) {
      return Collections.emptySet();
    }
    Set<String> names = new HashSet<>();
    addName(names, from.tableReference());
    from.joinPart().forEach(join -> addName(names, join.tableReference()));
    return names;
  }

  private static void addName(Set<String> names, TableReferenceContext table) {
    if (table.asClause() != null) {
      SqlParser.IdentifierContext alias = table.asClause().identifier();
      names.add(alias.ID() != null ? alias.getText() : unescapeStringLiteral(alias.getText()));
    } else if (table.path() != null) {
      names.add(path(table.path()));
    }
  }

  void check(ParseTree condition) {
    visit(condition, null);
  }

  private void visit(ParseTree node, Set<String> local) {
    if (node instanceof SubqueryContext) {
      SelectContext select = ((SubqueryContext) node).queryClause().select();
      local = select == null ? Collections.emptySet() : localNames(select);
    } else if (node instanceof SelectContext) {
      SelectContext select = (SelectContext) node;
      if (select.selectClause().VALUE2META() != null) {
        throw new SQLParserException("Dynamic paths are not supported in DELETE subqueries.");
      }
      local = localNames(select);
    } else if (node instanceof TableReferenceContext) {
      checkSource((TableReferenceContext) node);
    } else if (node instanceof SqlParser.DateFormatContext
        && ((SqlParser.DateFormatContext) node).NOW() != null) {
      checkClock(node);
    } else if (node instanceof SqlParser.FunctionNameContext
        && !FunctionUtils.isSysFunc(node.getText())) {
      throw new SQLParserException("Cannot verify a read-only DELETE subquery with a UDF.");
    } else if (node instanceof PathContext
        && local != null
        && !(node.getParent() instanceof TableReferenceContext)) {
      checkReference((PathContext) node, local);
    }
    for (int i = 0; i < node.getChildCount(); i++) {
      visit(node.getChild(i), local);
    }
  }

  // The callback owns a separate query clock. Never compare independent samples of statement NOW.
  private void checkClock(ParseTree node) {
    ParseTree owner = null;
    for (ParseTree parent = node.getParent(); parent != null; parent = parent.getParent()) {
      if (parent instanceof SubqueryContext) {
        owner = parent;
      } else if (parent instanceof SqlParser.DeleteStatementContext) {
        if (owner == null) {
          owner = parent;
        }
        break;
      }
    }
    if (owner == null || (clockOwner != null && clockOwner != owner)) {
      throw new SQLParserException("DELETE cannot share NOW across independent query clocks.");
    }
    clockOwner = owner;
  }

  private void checkReference(PathContext reference, Set<String> local) {
    List<NodeNameContext> nodes = reference.nodeName();
    int last = nodes.size() - 1;
    if (last <= 0) {
      return;
    }
    String qualifier =
        nodes.subList(0, last).stream()
            .map(DeleteReadGuard::decode)
            .collect(Collectors.joining("."));
    if (local.contains(qualifier)
        || local.stream().anyMatch(name -> qualifier.startsWith(name + "."))) {
      return; // A local alias can shadow the deletion target.
    }
    // A relative path such as part.KEY can bind to a physical field of a local source.
    // The independent query binder (without a DELETE outer scope) must resolve it before use.
    if (targetNames.contains(qualifier)) {
      throw new SQLParserException(
          "Correlated or unbound DELETE subquery reference: " + reference.getText());
    }
  }
}
