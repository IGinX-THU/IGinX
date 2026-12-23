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
 * You should have received a copy of the GNU Lesser General Public
 * License along with this program; if not, write to the Free Software
 * Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301, USA.
 */
package cn.edu.tsinghua.iginx.sql.key;

import static cn.edu.tsinghua.iginx.sql.utils.StringEscapeUtil.unescapeStringLiteral;

import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.SqlParser.*;
import java.util.List;
import java.util.stream.Collectors;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.TerminalNode;

final class KeyNames {
  private KeyNames() {}

  static boolean isKey(PathContext path) {
    List<NodeNameContext> nodes = path.nodeName();
    return nodes.get(nodes.size() - 1).getStart().getType() == SqlParser.KEY;
  }

  static String identifier(IdentifierContext ctx) {
    return ctx.ID() != null ? ctx.getText() : unescapeStringLiteral(ctx.getText());
  }

  static String node(NodeNameContext ctx) {
    return ctx.identifier() == null ? ctx.getText() : identifier(ctx.identifier());
  }

  static String path(PathContext ctx) {
    return ctx.nodeName().stream().map(KeyNames::node).collect(Collectors.joining("."));
  }

  /** Expression labels are display-only. Do not rewrite a physical path or a quoted literal. */
  static String expression(ParseTree tree) {
    if (tree instanceof PathContext) {
      PathContext path = (PathContext) tree;
      if (path.getParent() instanceof TableReferenceContext || !isKey(path)) return path.getText();
      String text = path.getText();
      return text.substring(0, text.length() - 3) + "KEY";
    }
    if (tree instanceof TerminalNode) {
      return ((TerminalNode) tree).getSymbol().getType() == SqlParser.KEY ? "KEY" : tree.getText();
    }
    StringBuilder label = new StringBuilder();
    for (int i = 0; i < tree.getChildCount(); i++) label.append(expression(tree.getChild(i)));
    return label.toString();
  }

  static String argument(KeyPlan.Slot slot) {
    if (slot.key()) return "KEY";
    String name = slot.field.getName();
    int start = name.lastIndexOf('.') + 1;
    String node = name.substring(start);
    if (!node.equalsIgnoreCase("key")) return name;
    return name.substring(0, start)
        + (slot.role == cn.edu.tsinghua.iginx.thrift.ColumnRole.VALUE ? "`" + node + "`" : "KEY");
  }
}
