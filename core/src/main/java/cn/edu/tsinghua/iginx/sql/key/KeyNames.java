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
package cn.edu.tsinghua.iginx.sql.key;

import static cn.edu.tsinghua.iginx.sql.utils.StringEscapeUtil.unescapeStringLiteral;

import cn.edu.tsinghua.iginx.sql.SqlParser;
import cn.edu.tsinghua.iginx.sql.SqlParser.*;
import cn.edu.tsinghua.iginx.sql.SqlParser.ExpressionContext;
import java.util.List;
import java.util.stream.Collectors;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.TerminalNode;

/** How the syntax names the row key and ordinary columns. */
public final class KeyNames {
  private KeyNames() {}

  public static boolean isKey(PathContext path) {
    List<NodeNameContext> nodes = path.nodeName();
    return nodes.size() == 1 && nodes.get(0).getStart().getType() == SqlParser.KEY;
  }

  /** Whether the operand is the row key, written as a keyword or as a path. */
  public static boolean isKey(ParseTree operand) {
    return isKeyword(operand) || (operand instanceof PathContext && isKey((PathContext) operand));
  }

  public static boolean isKeyword(ParseTree tree) {
    return tree instanceof TerminalNode
        && ((TerminalNode) tree).getSymbol().getType() == SqlParser.KEY;
  }

  /** The expression without the brackets around it. */
  public static ExpressionContext unwrap(ExpressionContext expression) {
    while (expression != null && expression.inBracketExpr != null) {
      expression = expression.inBracketExpr;
    }
    return expression;
  }

  /** The path, constant or subquery an operand consists of, or else its expression. */
  public static ParseTree operand(ParseTree tree) {
    if (!(tree instanceof ExpressionContext)) return tree;
    ExpressionContext expression = unwrap((ExpressionContext) tree);
    if (expression.path() != null) return expression.path();
    if (expression.constant() != null) return expression.constant();
    return expression.subquery() != null ? expression.subquery() : expression;
  }

  public static String identifier(IdentifierContext ctx) {
    return ctx.ID() != null ? ctx.getText() : unescapeStringLiteral(ctx.getText());
  }

  public static String node(NodeNameContext ctx) {
    return ctx.identifier() == null ? ctx.getText() : identifier(ctx.identifier());
  }

  public static String path(PathContext ctx) {
    return ctx.nodeName().stream().map(KeyNames::node).collect(Collectors.joining("."));
  }

  /** Expression labels are display-only. Do not rewrite a physical path or a quoted literal. */
  public static String expression(ParseTree tree) {
    if (tree instanceof PathContext) {
      PathContext path = (PathContext) tree;
      if (path.getParent() instanceof TableReferenceContext || !isKey(path)) return path.getText();
      String text = path.getText();
      return text.substring(0, text.length() - 3) + "KEY";
    }
    if (tree instanceof TerminalNode) {
      return isKeyword(tree) ? "KEY" : tree.getText();
    }
    StringBuilder label = new StringBuilder();
    for (int i = 0; i < tree.getChildCount(); i++) label.append(expression(tree.getChild(i)));
    return label.toString();
  }
}
