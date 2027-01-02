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

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MAX_VAL;
import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MIN_VAL;
import static cn.edu.tsinghua.iginx.engine.shared.operator.MarkJoin.MARK_PREFIX;
import static cn.edu.tsinghua.iginx.sql.statement.select.SelectStatement.caseWhenCount;
import static cn.edu.tsinghua.iginx.sql.statement.select.SelectStatement.markJoinCount;
import static cn.edu.tsinghua.iginx.sql.statement.select.SelectStatement.sequenceCount;
import static cn.edu.tsinghua.iginx.sql.utils.StringEscapeUtil.unescapeStringLiteral;

import cn.edu.tsinghua.iginx.engine.logical.utils.LogicalFilterUtils;
import cn.edu.tsinghua.iginx.engine.logical.utils.PathUtils;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.ExprUtils;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.write.RawDataType;
import cn.edu.tsinghua.iginx.engine.shared.expr.BaseExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.BinaryExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.BracketExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.CaseWhenExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.ConstantExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Expression;
import cn.edu.tsinghua.iginx.engine.shared.expr.FromValueExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.FuncExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.KeyExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.Operator;
import cn.edu.tsinghua.iginx.engine.shared.expr.SequenceExpression;
import cn.edu.tsinghua.iginx.engine.shared.expr.UnaryExpression;
import cn.edu.tsinghua.iginx.engine.shared.file.CSVFile;
import cn.edu.tsinghua.iginx.engine.shared.file.read.ImportCsv;
import cn.edu.tsinghua.iginx.engine.shared.file.read.ImportFile;
import cn.edu.tsinghua.iginx.engine.shared.file.write.ExportByteStream;
import cn.edu.tsinghua.iginx.engine.shared.file.write.ExportCsv;
import cn.edu.tsinghua.iginx.engine.shared.file.write.ExportFile;
import cn.edu.tsinghua.iginx.engine.shared.function.FunctionUtils;
import cn.edu.tsinghua.iginx.engine.shared.function.MappingType;
import cn.edu.tsinghua.iginx.engine.shared.operator.JoinLogicalSchema;
import cn.edu.tsinghua.iginx.engine.shared.operator.MarkJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Rename;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.AndTagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.BasePreciseTagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.BaseTagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.OrTagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.PreciseTagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.WithoutTagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.type.OperatorType;
import cn.edu.tsinghua.iginx.sql.SqlParser.AddStorageEngineStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.AggLenContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.AndExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.AndPreciseExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.AndTagExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.CancelJobStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.CaseSpecificationContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ClearDataStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.CommitTransformJobStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.CommonTableExprContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.CompactStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ConstantContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.CountPointsStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.CsvFileContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.CteClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.CteColumnContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.DateExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.DateFormatContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.DeleteColumnsStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.DeleteStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.DownsampleClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.DropTaskStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ExportFileClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.FromClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.FunctionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.GroupByClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.GroupByItemContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ImportFileClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.InsertFromFileStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.InsertFullPathSpecContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.InsertMultiValueContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.InsertStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.InsertValuesSpecContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.JoinContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.JoinPartContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.LimitClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.NodeNameContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.OrExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.OrPreciseExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.OrTagExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.OrderByClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.OrderItemContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ParamContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.PathContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.PreciseTagExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.PredicateContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.PredicateWithSubqueryContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.QueryClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.RegisterTaskStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SearchedCaseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SearchedWhenClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SelectClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SelectContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SelectStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SelectSublistContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SequenceContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SetConfigStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SetRulesStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ShowClusterInfoStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ShowColumnsOptionsContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ShowColumnsStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ShowConfigStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ShowEligibleJobStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ShowJobStatusStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ShowRegisterTaskStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ShowReplicationStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ShowRulesStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.ShowSessionIDStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SimpleCaseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SimpleWhenClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SpecialClauseContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SqlStatementContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.StorageEngineContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.SubqueryContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.TableReferenceContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.TagEquationContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.TagExpressionContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.TagListContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.TimeIntervalContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.TimeValueContext;
import cn.edu.tsinghua.iginx.sql.SqlParser.WithClauseContext;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.key.CommaSources;
import cn.edu.tsinghua.iginx.sql.key.ExactKeys;
import cn.edu.tsinghua.iginx.sql.key.KeyNames;
import cn.edu.tsinghua.iginx.sql.statement.*;
import cn.edu.tsinghua.iginx.sql.statement.frompart.CteFromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.FromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.FromPartType;
import cn.edu.tsinghua.iginx.sql.statement.frompart.PathFromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.ShowColumnsFromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.SubQueryFromPart;
import cn.edu.tsinghua.iginx.sql.statement.frompart.join.JoinCondition;
import cn.edu.tsinghua.iginx.sql.statement.frompart.join.JoinType;
import cn.edu.tsinghua.iginx.sql.statement.select.BinarySelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.CommonTableExpression;
import cn.edu.tsinghua.iginx.sql.statement.select.SelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.UnarySelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.UnnamedColumns;
import cn.edu.tsinghua.iginx.sql.statement.select.subclause.KeyClause;
import cn.edu.tsinghua.iginx.sql.utils.ExpressionUtils;
import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import cn.edu.tsinghua.iginx.utils.TimeUtils;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.*;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class IginXSqlVisitor extends SqlBaseVisitor<Statement> {
  private final Instant statementTime = Instant.now();

  /** The name of a row key that a subquery or a set operator turns into an ordinary column. */
  private static final String KEY_VALUE = "key_value";

  private static final String NO_ROW_KEY = "The current query does not have a row key.";

  private int keyColumnCount = 0;

  private int renamedColumnCount = 0;

  /** The queries around the current one, which a condition may refer to. */
  private final Deque<UnarySelectStatement> scopes = new ArrayDeque<>();

  /** The source that a query joins while its ON condition is parsed. */
  private final Map<UnarySelectStatement, FromPart> joinedSources = new IdentityHashMap<>();

  /** Whether the expression is an argument of a function. */
  private boolean inFunction = false;

  /** The query with the columns that the expression uses, null for the columns of the sources. */
  private SelectStatement sortedResult = null;

  /** The stored columns that each query needs, null if a query may name missing columns. */
  private Map<UnarySelectStatement, Set<String>> storedColumns = null;

  /** Whether an integer overflow in the query is an error. */
  private boolean exact = false;

  @Override
  public Statement visitSqlStatement(SqlStatementContext ctx) {
    return visit(ctx.statement());
  }

  @Override
  public Statement visitInsertStatement(InsertStatementContext ctx) {
    boolean hasSubQuery = ctx.insertValuesSpec().queryClause() != null;

    InsertStatement insertStatement;
    if (hasSubQuery) {
      insertStatement = new InsertStatement(RawDataType.NonAlignedRow);
    } else {
      insertStatement = new InsertStatement(RawDataType.NonAlignedColumn);
    }

    parseInsertFullPathSpec(ctx.insertFullPathSpec(), insertStatement);

    InsertValuesSpecContext valuesSpecContext = ctx.insertValuesSpec();
    if (hasSubQuery) {
      SelectStatement selectStatement =
          parseQuery(
              valuesSpecContext.cteClause(),
              valuesSpecContext.queryClause(),
              valuesSpecContext.orderByClause(),
              valuesSpecContext.limitClause());
      ExactKeys.apply(selectStatement);
      long timeOffset = parseKeyOffset(valuesSpecContext.signedInteger());
      return new InsertFromSelectStatement(timeOffset, selectStatement, insertStatement);
    } else {
      // parse keys, values and types
      parseInsertValuesSpec(valuesSpecContext, insertStatement);
      if (insertStatement.getPaths().size() != insertStatement.getValues().length) {
        throw new SQLParserException("Insert path size and value size must be equal.");
      }
      insertStatement.sortData();
      return insertStatement;
    }
  }

  @Override
  public Statement visitInsertFromFileStatement(InsertFromFileStatementContext ctx) {
    ImportFile importFile = parseImportFileClause(ctx.importFileClause());

    InsertStatement insertStatement = new InsertStatement(RawDataType.NonAlignedRow);
    if (ctx.insertFullPathSpec() == null)
      parsePartialPathSpec(ctx.path(), ctx.tagList(), insertStatement);
    else parseInsertFullPathSpec(ctx.insertFullPathSpec(), insertStatement);

    long keyBase = parseKeyOffset(ctx.keyBase);
    String keyCol = ctx.keyName == null ? null : unescapeStringLiteral(ctx.keyName.getText());
    return new InsertFromCsvStatement(importFile, insertStatement, keyBase, keyCol);
  }

  private static long parseKeyOffset(SqlParser.SignedIntegerContext offset) {
    return offset == null ? 0 : parseLongLiteral(offset.getText());
  }

  private static long parseLongLiteral(String text) {
    try {
      return Long.parseLong(text);
    } catch (NumberFormatException e) {
      throw new SQLParserException("Out-of-range LONG literal: " + text);
    }
  }

  private void parsePartialPathSpec(
      PathContext pathCtx, TagListContext tagCtx, InsertStatement insertStatement) {
    insertStatement.setPrefixPath(parsePath(pathCtx));

    if (tagCtx != null) {
      Map<String, String> globalTags = parseTagList(tagCtx);
      insertStatement.setGlobalTags(globalTags);
    }
  }

  private void parseInsertFullPathSpec(
      InsertFullPathSpecContext ctx, InsertStatement insertStatement) {
    insertStatement.setPrefixPath(parsePath(ctx.path()));

    if (ctx.tagList() != null) {
      Map<String, String> globalTags = parseTagList(ctx.tagList());
      insertStatement.setGlobalTags(globalTags);
    }
    // The grammar requires a bare KEY first. Also reject an inserted token after error recovery.
    SqlParser.InsertColumnsSpecContext columns = ctx.insertColumnsSpec();
    if (columns.KEY() == null
        || columns.KEY().getSymbol().getTokenIndex() < 0
        || columns.insertPath().isEmpty()) {
      throw new SQLParserException("An insert requires KEY followed by at least one value column.");
    }
    Set<Pair<String, Map<String, String>>> columnsSet = new HashSet<>();
    columns
        .insertPath()
        .forEach(
            e -> {
              if (KeyNames.isKey(e.path())) {
                throw new SQLParserException(
                    "Only the first insert column may be KEY. Quote ordinary columns with backticks.");
              }
              String path = parsePath(e.path());
              Map<String, String> tags;
              if (e.tagList() != null) {
                if (insertStatement.hasGlobalTags()) {
                  throw new SQLParserException(
                      "Insert path couldn't has global tags and local tags at the same time.");
                }
                tags = parseTagList(e.tagList());
              } else {
                tags = insertStatement.getGlobalTags();
              }
              if (!columnsSet.add(new Pair<>(path, tags))) {
                throw new SQLParserException(
                    "Insert statements should not contain duplicate paths.");
              }
              insertStatement.setPath(path, tags);
            });
  }

  private String parsePath(PathContext ctx) {
    StringBuilder path = new StringBuilder();
    for (NodeNameContext nodeNameContext : ctx.nodeName()) {
      String nodeName = parseNodeName(nodeNameContext);
      path.append(nodeName);
      path.append(SQLConstant.DOT);
    }
    path.deleteCharAt(path.length() - 1);
    return path.toString();
  }

  private String parseNodeName(NodeNameContext ctx) {
    if (ctx.identifier() != null) {
      return parseIdentifier(ctx.identifier());
    }
    return ctx.getText();
  }

  private String parseIdentifier(SqlParser.IdentifierContext ctx) {
    if (ctx.BACK_QUOTE_STRING_LITERAL_NOT_EMPTY() != null) {
      String identifier = ctx.BACK_QUOTE_STRING_LITERAL_NOT_EMPTY().getText();
      return unescapeStringLiteral(identifier);
    }
    return ctx.getText();
  }

  /** Tag key: backtick-quoted → unescape (`` → `); plain ID → as-is. */
  private String parseTagKey(SqlParser.TagKeyContext ctx) {
    String text = ctx.getText();
    if (text.length() >= 2 && text.startsWith("`") && text.endsWith("`")) {
      return unescapeStringLiteral(text);
    }
    return text;
  }

  /** Tag value: single/double-quoted → unescape (quote-doubling only); STAR or ID → as-is. */
  private String parseTagValue(SqlParser.TagValueContext ctx) {
    String text = ctx.getText();
    if (text.length() >= 2
        && ((text.startsWith("'") && text.endsWith("'"))
            || (text.startsWith("\"") && text.endsWith("\"")))) {
      return unescapeStringLiteral(text);
    }
    return text;
  }

  private ImportFile parseImportFileClause(ImportFileClauseContext ctx) {
    if (ctx.csvFile() != null) {
      String filePath = unescapeStringLiteral(ctx.csvFile().filePath.getText());
      ImportCsv importCsv = new ImportCsv(filePath);
      parseCsvFile(ctx.csvFile(), importCsv.getCsvFile());
      if (ctx.HEADER() != null) {
        importCsv.setSkippingImportHeader(true);
      }
      return importCsv;
    } else {
      throw new SQLParserException("Unknown import file type");
    }
  }

  @Override
  public Statement visitDeleteStatement(DeleteStatementContext ctx) {
    DeleteStatement deleteStatement = new DeleteStatement();
    // parse delete paths
    ctx.path().forEach(e -> deleteStatement.addPath(parsePath(e)));
    // parse tag filter
    if (ctx.withClause() != null) {
      TagFilter tagFilter = parseWithClause(ctx.withClause());
      deleteStatement.setTagFilter(tagFilter);
    }
    if (ctx.whereClause() == null) {
      deleteStatement.setDeleteAllData();
    } else if (DeletePredicate.hasSubquery(ctx)) {
      deleteStatement.setPendingDelete(ctx);
    } else {
      deleteStatement.setStaticPredicate(new DeletePredicate(ctx).evaluate());
    }
    return deleteStatement;
  }

  @Override
  public Statement visitSelectStatement(SelectStatementContext ctx) {
    SelectStatement selectStatement =
        parseQuery(ctx.cteClause(), ctx.queryClause(), ctx.orderByClause(), ctx.limitClause());
    if (ctx.EXPLAIN() != null) {
      if (ctx.PHYSICAL() != null) {
        selectStatement.setNeedPhysicalExplain(true);
      } else {
        selectStatement.setNeedLogicalExplain(true);
      }
    }
    if (ctx.exportFileClause() != null) {
      if (ctx.EXPLAIN() != null) {
        throw new SQLParserException(
            "OUTFILE is not supported to be used in statement with EXPLAIN.");
      }
      ExportFile exportFile = parseExportFileClause(ctx.exportFileClause());
      return new ExportFileFromSelectStatement(selectStatement, exportFile);
    }
    return selectStatement;
  }

  private SelectStatement parseQuery(
      CteClauseContext cteClause,
      QueryClauseContext query,
      OrderByClauseContext orderByClause,
      LimitClauseContext limitClause) {
    List<CommonTableExpression> cteList = new ArrayList<>();
    if (cteClause != null) {
      parseCteClause(cteClause, cteList);
    }
    SelectStatement selectStatement = parseQueryClause(query, cteList, false);
    if (orderByClause != null) {
      parseOrderByClause(orderByClause, selectStatement);
    }
    if (limitClause != null) {
      parseLimitClause(limitClause, selectStatement);
    }
    return selectStatement;
  }

  /**
   * Parse a subquery that is executed on its own, independent of the statement around it.
   *
   * @param storedColumns receives the names and patterns of the stored columns that each of the
   *     queries needs. All other references to columns are valid.
   */
  public static SelectStatement parseIndependentSubQuery(
      SubqueryContext ctx, Map<UnarySelectStatement, Set<String>> storedColumns) {
    IginXSqlVisitor visitor = new IginXSqlVisitor();
    visitor.storedColumns = storedColumns;
    visitor.exact = true;
    return visitor.parseQuery(null, ctx.queryClause(), ctx.orderByClause(), ctx.limitClause());
  }

  private void parseCteClause(CteClauseContext ctx, List<CommonTableExpression> cteList) {
    Set<String> names = new HashSet<>();
    for (CommonTableExprContext cteCtx : ctx.commonTableExpr()) {
      String name = parseIdentifier(cteCtx.cteName().identifier());
      if (!names.add(name)) {
        throw new SQLParserException(
            String.format("WITH has more than one query '%s'. Give them different names.", name));
      }
      SelectStatement statement = parseQueryClause(cteCtx.queryClause(), cteList, false);
      if (cteCtx.orderByClause() != null) {
        parseOrderByClause(cteCtx.orderByClause(), statement);
      }
      if (cteCtx.limitClause() != null) {
        parseLimitClause(cteCtx.limitClause(), statement);
      }
      if (cteCtx.columnsList() != null) {
        List<String> columns = new ArrayList<>();
        for (CteColumnContext columnCtx : cteCtx.columnsList().cteColumn()) {
          String column = parseIdentifier(columnCtx.identifier());
          if (columns.contains(column)) {
            throw new SQLParserException(
                String.format(
                    "CTE %s has more than one column '%s'. Give them different names.",
                    name, column));
          }
          columns.add(column);
        }
        if (columns.size() != statement.getExpressions().size()) {
          throw new SQLParserException(
              String.format(
                  "CTE %s's renamed columns' size is %s, while selected expressions' size is %s",
                  name, columns.size(), statement.getExpressions().size()));
        }
        statement.convertKeys(this::newKeyColumn);
        cteList.add(new CommonTableExpression(statement, name, columns));
      } else {
        cteList.add(new CommonTableExpression(statement, name));
      }
    }
  }

  private SelectStatement parseQueryClause(
      QueryClauseContext ctx, List<CommonTableExpression> cteList, boolean isSubQuery) {
    if (ctx.inBracketQuery != null) {
      SelectStatement selectStatement = parseQueryClause(ctx.inBracketQuery, cteList, isSubQuery);
      if (ctx.orderByClause() != null) {
        parseOrderByClause(ctx.orderByClause(), selectStatement);
      }
      if (ctx.limitClause() != null) {
        parseLimitClause(ctx.limitClause(), selectStatement);
      }
      selectStatement.closeBrackets();
      return selectStatement;
    } else if (ctx.leftQuery != null && ctx.rightQuery != null) {
      SelectStatement leftSelectStatement = parseQueryClause(ctx.leftQuery, cteList, isSubQuery);
      SelectStatement rightSelectStatement = parseQueryClause(ctx.rightQuery, cteList, isSubQuery);
      if (leftSelectStatement.hasRowKey() != rightSelectStatement.hasRowKey()) {
        SelectStatement keyed =
            leftSelectStatement.hasRowKey() ? leftSelectStatement : rightSelectStatement;
        keyed.convertKeys(() -> KEY_VALUE);
      }
      OperatorType setOperator = parseSetOperator(ctx);
      boolean isDistinct = ctx.ALL() == null;
      BinarySelectStatement statement =
          new BinarySelectStatement(
              leftSelectStatement, setOperator, rightSelectStatement, isDistinct, isSubQuery);
      statement.setCteList(cteList);
      return statement;
    } else {
      UnarySelectStatement selectStatement = new UnarySelectStatement(isSubQuery);
      selectStatement.setCteList(cteList);
      scopes.push(selectStatement);
      parseSelect(ctx.select(), selectStatement);
      scopes.pop();
      if (storedColumns != null) {
        // The row key alone does not name a column.
        selectStatement.getFromParts().stream()
            .filter(part -> part.getType() == FromPartType.Path)
            .map(FromPart::getOriginPrefix)
            .map(source -> source.equals("*") ? source : source + Constants.ALL_PATH_SUFFIX)
            .forEach(getStoredColumns(selectStatement)::add);
      }
      return selectStatement;
    }
  }

  private OperatorType parseSetOperator(QueryClauseContext ctx) {
    if (ctx.INTERSECT() != null) {
      return OperatorType.Intersect;
    } else if (ctx.UNION() != null) {
      return OperatorType.Union;
    } else if (ctx.EXCEPT() != null) {
      return OperatorType.Except;
    } else {
      throw new SQLParserException("Unknown set operator in statement");
    }
  }

  private void parseSelect(SelectContext ctx, UnarySelectStatement selectStatement) {
    // Step 1. parse as much information as possible.
    // parse from paths
    if (ctx.fromClause() != null) {
      parseFromParts(ctx.fromClause(), selectStatement);
    }
    if (ctx.specialClause() != null && ctx.specialClause().downsampleClause() != null) {
      // The select list describes windows, whose key is not the one of the rows in it.
      selectStatement.setHasDownsample(true);
    }
    // parse select paths
    if (ctx.selectClause() != null) {
      parseSelectPaths(ctx.selectClause(), selectStatement);
    }
    // parse where clause
    if (ctx.whereClause() != null) {
      FilterData filterData = parseWhere(ctx.whereClause().orExpression(), selectStatement);
      Filter filter = LogicalFilterUtils.removeSingleFilter(filterData.getFilter());
      selectStatement.setFilter(filter);
      selectStatement.setHasValueFilter(true);
      filterData.getPathList().forEach(selectStatement::addWherePath);
      filterData.getSubQueryFromPartList().forEach(selectStatement::addWhereSubQueryPart);
    }
    // parse with clause
    if (ctx.withClause() != null) {
      TagFilter tagFilter = parseWithClause(ctx.withClause());
      selectStatement.setTagFilter(tagFilter);
    }
    // parse special clause
    if (ctx.specialClause() != null) {
      parseSpecialClause(ctx.specialClause(), selectStatement);
    }

    addCorrelatedPaths(selectStatement);

    // Step 2. decide the query type according to the information.
    selectStatement.checkQueryType();
  }

  /** Read the columns that only subqueries use. */
  private static void addCorrelatedPaths(UnarySelectStatement statement) {
    Stream.of(
            statement.getFromParts(),
            statement.getSelectSubQueryParts(),
            statement.getWhereSubQueryParts(),
            statement.getHavingSubQueryParts())
        .flatMap(List::stream)
        .flatMap(part -> part.getFreeVariables().stream())
        .filter(variable -> !statement.isFreeVariable(variable))
        .map(statement::getOriginPath)
        .filter(Objects::nonNull)
        .forEach(statement::addWherePath);
  }

  private ExportFile parseExportFileClause(ExportFileClauseContext ctx) {
    if (ctx.csvFile() != null) {
      String filePath = unescapeStringLiteral(ctx.csvFile().filePath.getText());
      ExportCsv exportCsv = new ExportCsv(filePath);
      parseCsvFile(ctx.csvFile(), exportCsv.getCsvFile());
      if (ctx.HEADER() != null) {
        exportCsv.setExportHeader(true);
      }
      return exportCsv;
    } else if (ctx.streamFile() != null) {
      String dirPath = unescapeStringLiteral(ctx.streamFile().dirPath.getText());
      return new ExportByteStream(dirPath);
    } else {
      throw new SQLParserException("Unknown export file type");
    }
  }

  private void parseCsvFile(CsvFileContext ctx, CSVFile csvFile) {
    if (ctx.fieldsOption() != null) {
      if (ctx.fieldsOption().TERMINATED() == null
          && ctx.fieldsOption().ENCLOSED() == null
          && ctx.fieldsOption().ESCAPED() == null) {
        throw new SQLParserException("FILEDS should be used with TERMINATED, ENCLOSED or ESCAPED.");
      }
      if (ctx.fieldsOption().TERMINATED() != null) {
        String delimiter = unescapeStringLiteral(ctx.fieldsOption().fieldsTerminated.getText());
        csvFile.setDelimiter(delimiter);
      }
      if (ctx.fieldsOption().ENCLOSED() != null) {
        String quote = unescapeStringLiteral(ctx.fieldsOption().enclosed.getText());
        if (quote.length() != 1) {
          throw new SQLParserException("a char is expected behind ENCLOSED BY.");
        }
        csvFile.setQuote(quote.charAt(0));
        if (ctx.fieldsOption().OPTIONALLY() != null) {
          csvFile.setOptionallyQuote(true);
        }
      }
      if (ctx.fieldsOption().ESCAPED() != null) {
        String escaped = unescapeStringLiteral(ctx.fieldsOption().escaped.getText());
        if (escaped.length() != 1) {
          throw new SQLParserException("a char is expected behind ENCLOSED BY.");
        }
        csvFile.setEscaped(escaped.charAt(0));
      }
    }

    if (ctx.linesOption() != null) {
      String recordSeparator = unescapeStringLiteral(ctx.linesOption().linesTerminated.getText());
      String CRLF = "\r\n";
      csvFile.setRecordSeparator(recordSeparator);
    }
  }

  @Override
  public Statement visitDeleteColumnsStatement(DeleteColumnsStatementContext ctx) {
    DeleteColumnsStatement deleteColumnsStatement = new DeleteColumnsStatement();
    ctx.path().forEach(e -> deleteColumnsStatement.addPath(parsePath(e)));

    if (ctx.withClause() != null) {
      TagFilter tagFilter = parseWithClause(ctx.withClause());
      deleteColumnsStatement.setTagFilter(tagFilter);
    }
    return deleteColumnsStatement;
  }

  @Override
  public Statement visitCountPointsStatement(CountPointsStatementContext ctx) {
    return new CountPointsStatement();
  }

  @Override
  public Statement visitClearDataStatement(ClearDataStatementContext ctx) {
    return new ClearDataStatement();
  }

  @Override
  public Statement visitShowReplicationStatement(ShowReplicationStatementContext ctx) {
    return new ShowReplicationStatement();
  }

  @Override
  public Statement visitAddStorageEngineStatement(AddStorageEngineStatementContext ctx) {
    AddStorageEngineStatement addStorageEngineStatement = new AddStorageEngineStatement();
    // parse engines
    List<StorageEngineContext> engines = ctx.storageEngineSpec().storageEngine();
    for (StorageEngineContext engine : engines) {
      String ipStr = engine.ip.getText();
      String ip = ipStr.substring(1, ipStr.length() - 1);
      int port = Integer.parseInt(engine.port.getText());
      String typeStr = engine.engineType.getText().trim();
      String type = typeStr.substring(1, typeStr.length() - 1);
      Map<String, String> extra = parseStorageEngineOptions(engine.storageEngineOption());
      addStorageEngineStatement.setEngines(
          new StorageEngine(ip, port, StorageEngineType.valueOf(type.toLowerCase()), extra));
    }
    return addStorageEngineStatement;
  }

  @Override
  public Statement visitAlterEngineStatement(SqlParser.AlterEngineStatementContext ctx) {
    long engineId = Long.parseLong(ctx.engineId.getText());
    Map<String, String> newParams = parseStorageEngineOptions(ctx.storageEngineOption());
    return new AlterEngineStatement(engineId, newParams);
  }

  @Override
  public Statement visitShowColumnsStatement(ShowColumnsStatementContext ctx) {
    return parseShowColumnsOptions(ctx.showColumnsOptions());
  }

  private ShowColumnsStatement parseShowColumnsOptions(ShowColumnsOptionsContext ctx) {
    ShowColumnsStatement showColumnsStatement = new ShowColumnsStatement();
    if (ctx != null) {
      for (PathContext pathRegex : ctx.path()) {
        showColumnsStatement.setPathRegex(parsePath(pathRegex));
      }
      if (ctx.withClause() != null) {
        TagFilter tagFilter = parseWithClause(ctx.withClause());
        showColumnsStatement.setTagFilter(tagFilter);
      }
      if (ctx.limitClause() != null) {
        parseLimitClause(ctx.limitClause(), showColumnsStatement);
      }
    }
    return showColumnsStatement;
  }

  @Override
  public Statement visitShowClusterInfoStatement(ShowClusterInfoStatementContext ctx) {
    return new ShowClusterInfoStatement();
  }

  @Override
  public Statement visitCreateUserStatement(SqlParser.CreateUserStatementContext ctx) {
    String username = parseNodeName(ctx.username);
    String password = parseNodeName(ctx.password);
    return new CreateUserStatement(username, password);
  }

  @Override
  public Statement visitGrantUserStatement(SqlParser.GrantUserStatementContext ctx) {
    String username = parseNodeName(ctx.username);
    Set<AuthType> authTypes = new HashSet<>();
    if (ctx.permissionSpec() != null) {
      ctx.permissionSpec().permission().forEach(e -> authTypes.add(parseAuthType(e.getText())));
    }
    return new GrantUserStatement(username, authTypes);
  }

  @Override
  public Statement visitChangePasswordStatement(SqlParser.ChangePasswordStatementContext ctx) {
    String username = parseNodeName(ctx.username);
    String password = parseNodeName(ctx.password);
    return new ChangePasswordStatement(username, password);
  }

  @Override
  public Statement visitDropUserStatement(SqlParser.DropUserStatementContext ctx) {
    String username = parseNodeName(ctx.username);
    return new DropUserStatement(username);
  }

  @Override
  public Statement visitShowUserStatement(SqlParser.ShowUserStatementContext ctx) {
    List<String> users = new ArrayList<>();
    if (ctx.userSpec() != null) {
      ctx.userSpec().nodeName().forEach(nodeName -> users.add(parseNodeName(nodeName)));
    }
    return new ShowUserStatement(users);
  }

  private AuthType parseAuthType(String authType) {
    switch (authType.trim().toLowerCase()) {
      case "read":
        return AuthType.Read;
      case "write":
        return AuthType.Write;
      case "admin":
        return AuthType.Admin;
      case "cluster":
        return AuthType.Cluster;
      default:
        throw new SQLParserException(String.format("Unknown auth type [%s].", authType));
    }
  }

  @Override
  public Statement visitRemoveStorageEngineStatement(
      SqlParser.RemoveStorageEngineStatementContext ctx) {
    RemoveStorageEngineStatement statement = new RemoveStorageEngineStatement();
    ctx.removedStorageEngine()
        .forEach(
            storageEngine -> {
              String ipStr = storageEngine.ip.getText();
              String ip =
                  ipStr.substring(
                      ipStr.indexOf(SQLConstant.QUOTE) + 1, ipStr.lastIndexOf(SQLConstant.QUOTE));
              String schemaPrefix = parseParamWithEscaped(storageEngine.schemaPrefix.getText());
              String dataPrefix = parseParamWithEscaped(storageEngine.dataPrefix.getText());
              statement.addStorageEngine(
                  new RemovedStorageEngineInfo(
                      ip,
                      Integer.parseInt(storageEngine.port.getText()),
                      schemaPrefix,
                      dataPrefix));
            });
    statement.setForAllIginx(ctx.ALL() != null);
    return statement;
  }

  private void parseFromParts(FromClauseContext ctx, UnarySelectStatement selectStatement) {
    List<FromPart> fromParts = new ArrayList<>();
    List<Set<String>> sharedAliases = SharedAliases.find(ctx);
    // a subquery may refer to the sources before it
    selectStatement.setFromParts(fromParts);
    // parse first FromPart
    fromParts.add(
        parseTableReference(
            ctx.tableReference(), selectStatement.getCteList(), sharedAliases.get(0)));
    // parse joined FromPart
    if (ctx.joinPart() != null && !ctx.joinPart().isEmpty()) {
      selectStatement.setHasJoinParts(true);
      boolean alignedByKey = CommaSources.alignedByKey((SelectContext) ctx.getParent());
      for (JoinPartContext joinPartContext : ctx.joinPart()) {
        FromPart joinPart =
            parseTableReference(
                joinPartContext.tableReference(),
                selectStatement.getCteList(),
                sharedAliases.get(fromParts.size()));
        // cross join, or sources listed by key
        if (joinPartContext.join() == null) {
          joinPart.setJoinCondition(
              alignedByKey
                  ? new JoinCondition(JoinType.FullOuterJoin, null, Collections.emptyList(), true)
                  : new JoinCondition());
          fromParts.add(joinPart);
          continue;
        }
        // inner join and outer join
        JoinType joinType = parseJoinType(joinPartContext.join());
        if (JoinType.isNaturalJoin(joinType)
            && (joinPartContext.ON() != null || joinPartContext.USING() != null)) {
          throw new SQLParserException("NATURAL JOIN cannot specify ON or USING.");
        }
        Filter filter = null;
        if (joinPartContext.orExpression() != null) {
          // The columns are looked up below, when the joined source is known as well.
          Map<UnarySelectStatement, Set<String>> requiredColumns = storedColumns;
          storedColumns = null;
          joinedSources.put(selectStatement, joinPart);
          filter =
              parseOrExpression(joinPartContext.orExpression(), selectStatement, Pos.FromClause)
                  .getFilter();
          joinedSources.remove(selectStatement);
          storedColumns = requiredColumns;
        }
        List<String> columns = new ArrayList<>();
        boolean isJoinByKey = joinPartContext.KEY() != null;
        if (joinPartContext.colList() != null) {
          for (PathContext pathContext : joinPartContext.colList().path()) {
            if (!KeyNames.isKey(pathContext)) {
              String column = parsePath(pathContext);
              if (columns.contains(column)) {
                throw new SQLParserException(
                    String.format("Column '%s' is specified more than once in USING.", column));
              }
              columns.add(column);
            } else if (isJoinByKey) {
              throw new SQLParserException("KEY is specified more than once in USING.");
            } else {
              isJoinByKey = true;
            }
          }
        }
        if (isJoinByKey && !(selectStatement.isKeyed() && joinPart.hasRowKey())) {
          throw new SQLParserException(NO_ROW_KEY);
        }
        joinPart.setJoinCondition(new JoinCondition(joinType, filter, columns, isJoinByKey));
        fromParts.add(joinPart);
      }
      if (fromParts.stream().anyMatch(part -> !part.hasRowKey())) {
        // The text of a subquery does not always tell whether it keeps the row key.
        for (int i = 0; i < ctx.joinPart().size(); i++) {
          if (ctx.joinPart(i).join() == null) {
            fromParts.get(i + 1).setJoinCondition(new JoinCondition());
          }
        }
      }
    }
    checkShowColumnsRename(fromParts);
    checkSourceNames(fromParts);

    List<String> paths = new ArrayList<>();
    for (FromPart fromPart : fromParts) {
      JoinCondition joinCondition = fromPart.getJoinCondition();
      if (joinCondition != null && joinCondition.getFilter() != null) {
        Filter filter = joinCondition.getFilter();
        List<String> filterPaths = FilterUtils.getAllPathsFromFilter(filter);
        filterPaths.forEach(path -> paths.addAll(transformPath(path, selectStatement)));
      }
    }
    for (int i = 1; i < fromParts.size(); i++) {
      for (String column : fromParts.get(i).getJoinCondition().getJoinColumns()) {
        paths.add(fromParts.get(i - 1).getPrefix() + SQLConstant.DOT + column);
        paths.add(fromParts.get(i).getPrefix() + SQLConstant.DOT + column);
      }
    }
    paths.forEach(selectStatement::addFromPath);
  }

  /** @param sharedAliases see {@link SharedAliases} */
  private FromPart parseTableReference(
      TableReferenceContext ctx, List<CommonTableExpression> cteList, Set<String> sharedAliases) {
    if (ctx.path() != null) {
      String fromPath = parsePath(ctx.path());
      for (CommonTableExpression cte : cteList) {
        if (cte.getName().equals(fromPath)) {
          return ctx.asClause() != null
              ? new CteFromPart(cte, parseIdentifier(ctx.asClause().identifier()))
              : new CteFromPart(cte);
        }
      }
      return ctx.asClause() != null
          ? new PathFromPart(fromPath, parseIdentifier(ctx.asClause().identifier()))
          : new PathFromPart(fromPath);
    } else if (ctx.subquery() != null) {
      SelectStatement subStatement = parseQueryClause(ctx.subquery().queryClause(), cteList, true);
      if (ctx.subquery().orderByClause() != null) {
        parseOrderByClause(ctx.subquery().orderByClause(), subStatement);
      }
      if (ctx.subquery().limitClause() != null) {
        parseLimitClause(ctx.subquery().limitClause(), subStatement);
      }
      // 计算子查询的自由变量
      subStatement.initFreeVariables();
      return ctx.asClause() != null
          ? new SubQueryFromPart(subStatement, parseIdentifier(ctx.asClause().identifier()))
          : new SubQueryFromPart(subStatement, sharedAliases);
    } else {
      ShowColumnsStatement statement = parseShowColumnsOptions(ctx.showColumnsOptions());
      return ctx.asClause() != null
          ? new ShowColumnsFromPart(statement, parseIdentifier(ctx.asClause().identifier()))
          : new ShowColumnsFromPart(statement);
    }
  }

  /** Sources with the same name have columns with the same names. */
  private static void checkSourceNames(List<FromPart> fromParts) {
    Set<String> names = new HashSet<>();
    for (FromPart fromPart : fromParts) {
      // Without a name, a subquery keeps the names of its columns.
      boolean named =
          fromPart.hasAlias()
              || fromPart.getType() == FromPartType.Path
              || fromPart.getType() == FromPartType.Cte;
      if (named && !names.add(fromPart.getPrefix())) {
        throw new SQLParserException(
            String.format(
                "FROM has more than one source '%s'. Give them different names with AS.",
                fromPart.getPrefix()));
      }
    }
  }

  private void checkShowColumnsRename(List<FromPart> fromParts) {
    if (fromParts.size() < 2) {
      return;
    }
    int num = 0;
    for (FromPart fromPart : fromParts) {
      if (fromPart.getType().equals(FromPartType.ShowColumns) && !fromPart.hasAlias()) {
        num++;
      }
      if (num >= 2) {
        throw new SQLParserException(
            "As clause is expected when multiple ShowColumns are joined together.");
      }
    }
  }

  private JoinType parseJoinType(JoinContext joinContext) {
    if (joinContext.NATURAL() != null) {
      if (joinContext.LEFT() != null) {
        return JoinType.LeftNaturalJoin;
      } else if (joinContext.RIGHT() != null) {
        return JoinType.RightNaturalJoin;
      } else if (joinContext.FULL() != null) {
        return JoinType.FullNaturalJoin;
      } else {
        return JoinType.InnerNaturalJoin;
      }
    } else if (joinContext.LEFT() != null) {
      return JoinType.LeftOuterJoin;
    } else if (joinContext.RIGHT() != null) {
      return JoinType.RightOuterJoin;
    } else if (joinContext.FULL() != null) {
      return JoinType.FullOuterJoin;
    } else {
      return JoinType.InnerJoin;
    }
  }

  @Override
  public Statement visitShowRegisterTaskStatement(ShowRegisterTaskStatementContext ctx) {
    return new ShowRegisterTaskStatement();
  }

  @Override
  public Statement visitRegisterTaskStatement(RegisterTaskStatementContext ctx) {
    String filePath = unescapeStringLiteral(ctx.filePath.getText());

    List<UDFClassPair> classPairs = new ArrayList<>();
    ctx.udfClassRef()
        .forEach(
            e -> {
              UDFClassPair p =
                  new UDFClassPair(e.name.getText().trim(), e.className.getText().trim());
              p.name = unescapeStringLiteral(p.name).trim();
              p.classPath = unescapeStringLiteral(p.classPath).trim();
              classPairs.add(p);
            });

    List<UDFType> types = new ArrayList<>();
    ctx.udfType()
        .forEach(
            e -> {
              switch (e.getText().trim().toLowerCase()) {
                case "udsf":
                  types.add(UDFType.UDSF);
                  break;
                case "udtf":
                  types.add(UDFType.UDTF);
                  break;
                case "udaf":
                  types.add(UDFType.UDAF);
                  break;
                default:
                  types.add(UDFType.TRANSFORM);
              }
            });
    return new RegisterTaskStatement(filePath, classPairs, types);
  }

  @Override
  public Statement visitDropTaskStatement(DropTaskStatementContext ctx) {
    String name = unescapeStringLiteral(ctx.name.getText());
    return new DropTaskStatement(name);
  }

  @Override
  public Statement visitCommitTransformJobStatement(CommitTransformJobStatementContext ctx) {
    String path = unescapeStringLiteral(ctx.filePath.getText());
    return new CommitTransformJobStatement(path);
  }

  @Override
  public Statement visitShowJobStatusStatement(ShowJobStatusStatementContext ctx) {
    long jobId = Long.parseLong(ctx.jobId.getText());
    return new ShowJobStatusStatement(jobId);
  }

  @Override
  public Statement visitCancelJobStatement(CancelJobStatementContext ctx) {
    long jobId = Long.parseLong(ctx.jobId.getText());
    return new CancelJobStatement(jobId);
  }

  @Override
  public Statement visitShowEligibleJobStatement(ShowEligibleJobStatementContext ctx) {
    if (ctx.jobStatus() == null) {
      return new ShowEligibleJobStatement(null);
    } else {
      JobState jobState;
      switch (ctx.jobStatus().getText().toUpperCase()) {
        case "UNKNOWN":
          jobState = JobState.JOB_UNKNOWN;
          break;
        case "FINISHED":
          jobState = JobState.JOB_FINISHED;
          break;
        case "CREATED":
          jobState = JobState.JOB_CREATED;
          break;
        case "IDLE":
          jobState = JobState.JOB_IDLE;
          break;
        case "RUNNING":
          jobState = JobState.JOB_RUNNING;
          break;
        case "PARTIALLY_FAILING":
          jobState = JobState.JOB_PARTIALLY_FAILING;
          break;
        case "PARTIALLY_FAILED":
          jobState = JobState.JOB_PARTIALLY_FAILED;
          break;
        case "FAILING":
          jobState = JobState.JOB_FAILING;
          break;
        case "FAILED":
          jobState = JobState.JOB_FAILED;
          break;
        case "CLOSING":
          jobState = JobState.JOB_CLOSING;
          break;
        case "CLOSED":
          jobState = JobState.JOB_CLOSED;
          break;
        default:
          throw new SQLParserException(
              "Illegal job state. Accept: UNKNOWN/FINISHED/CREATED/IDLE/RUNNING/PARTIALLY_FAILING/PARTIALLY_FAILED/FAILING/FAILED/CLOSING/CLOSED");
      }
      return new ShowEligibleJobStatement(jobState);
    }
  }

  @Override
  public Statement visitCompactStatement(CompactStatementContext ctx) {
    return new CompactStatement();
  }

  @Override
  public Statement visitSetConfigStatement(SetConfigStatementContext ctx) {
    String name = unescapeStringLiteral(ctx.configName.getText());
    String value = unescapeStringLiteral(ctx.configValue.getText());
    return new SetConfigStatement(name, value);
  }

  @Override
  public Statement visitShowConfigStatement(ShowConfigStatementContext ctx) {
    String configName;
    if (ctx.configName == null) {
      configName = "*";
    } else {
      configName = unescapeStringLiteral(ctx.configName.getText());
    }
    return new ShowConfigStatement(configName);
  }

  @Override
  public Statement visitShowSessionIDStatement(ShowSessionIDStatementContext ctx) {
    return new ShowSessionIDStatement();
  }

  @Override
  public Statement visitSetRulesStatement(SetRulesStatementContext ctx) {
    Map<String, Boolean> rulesChange = new HashMap<>();

    ctx.ruleAssignment()
        .forEach(
            ruleAssignmentContext -> {
              String ruleName = ruleAssignmentContext.ruleName.getText();
              boolean enable = ruleAssignmentContext.ruleValue.getText().equalsIgnoreCase("on");
              rulesChange.put(ruleName, enable);
            });
    return new SetRulesStatement(rulesChange);
  }

  @Override
  public Statement visitShowRulesStatement(ShowRulesStatementContext ctx) {
    return new ShowRulesStatement();
  }

  private static void checkKeyReplacement(SelectClauseContext ctx) {
    if (ctx.selectSublist().stream().filter(item -> item.asKeyClause() != null).count() > 1) {
      throw new SQLParserException("Only one 'AS KEY' can be used in each select at most.");
    }
  }

  private void parseSelectPaths(SelectClauseContext ctx, UnarySelectStatement selectStatement) {
    if (ctx.VALUE2META() != null) {
      parseSelectPathsWithValue2Meta(ctx, selectStatement);
      return;
    }

    if (ctx.DISTINCT() != null) {
      selectStatement.setDistinct(true);
    }

    checkKeyReplacement(ctx);
    for (SelectSublistContext select : ctx.selectSublist()) {
      List<Expression> ret;
      if (select.expression() != null) {
        ret = parseExpression(select.expression(), selectStatement);
        if (select.asClause() == null && select.expression().getText().equals("*")) {
          ret = listBySource(ret, selectStatement);
        }
      } else if (select.sequence() != null) {
        ret = parseSequence(select.sequence());
      } else if (select.KEY() != null) {
        ret = Collections.singletonList(parseKey(selectStatement, Pos.SelectClause));
      } else {
        throw new SQLParserException("Unknown selected item: " + select.getText());
      }
      if (ret.size() != 1 && (select.asClause() != null || select.asKeyClause() != null)) {
        throw new SQLParserException(
            String.format(
                "A selected subquery with %d columns cannot get a name with AS. "
                    + "Select a single column, or use the subquery in FROM.",
                ret.size()));
      }
      if (ret.size() == 1) {
        if (select.asClause() != null) {
          ret.get(0).setAlias(parseAlias(select.asClause(), ret.get(0), selectStatement));
        } else if (select.asKeyClause() != null) {
          String replacement = newKeyColumn();
          ret.get(0).setAlias(replacement);
          selectStatement.getKeyClause().setReplacementColumn(replacement);
        }
      }
      ret.forEach(IginXSqlVisitor::hideKeyColumn);
      ret.forEach(selectStatement::addSelectClauseExpression);
    }
    if (!returnsPaths(selectStatement)) {
      checkColumnNames(selectStatement);
    }
    checkJoinedColumns(selectStatement);
  }

  /** FIRST and LAST always return the columns path and value. */
  private static boolean returnsPaths(UnarySelectStatement selectStatement) {
    return selectStatement.getExpressions().stream()
        .allMatch(
            expression ->
                expression.getType() == Expression.ExpressionType.Function
                    && ((FuncExpression) expression).isLastFirst());
  }

  /**
   * The columns of a query must have different names. Which columns are behind a wildcard is only
   * known once the data is, so that the same check follows for the result.
   */
  private static void checkColumnNames(UnarySelectStatement selectStatement) {
    selectStatement.setHasUniqueColumns(true);
    List<Expression> expressions = selectStatement.getExpressions();
    Set<String> names = new HashSet<>();
    if (selectStatement.hasDownsample()) {
      names.addAll(Constants.RESERVED_COLS);
    }
    for (Expression expression : expressions) {
      String name = expression.hasAlias() ? expression.getAlias() : expression.getColumnName();
      if (KeyClause.isInternal(name)) {
        name = Constants.KEY;
      }
      if (!names.add(name)) {
        throw new SQLParserException(Rename.repeatedNameMessage(name));
      }
    }
    for (Expression wildcard : expressions) {
      if (!StringUtils.isPattern(wildcard.getColumnName())) {
        continue;
      }
      for (Expression expression : expressions) {
        if (expression != wildcard
            && !expression.hasAlias()
            && ExpressionUtils.covers(wildcard, expression)) {
          throw new SQLParserException(Rename.repeatedNameMessage(expression.getColumnName()));
        }
      }
    }
  }

  /** A join that does not merge the row keys has none, so its sources need other columns. */
  private static void checkJoinedColumns(UnarySelectStatement selectStatement) {
    if (!selectStatement.hasJoinParts() || selectStatement.isKeyed()) {
      return;
    }
    for (Expression expression : selectStatement.getExpressions()) {
      for (String path : ExprUtils.getPathFromExpr(expression)) {
        if (StringUtils.isPattern(path) && !hasColumns(selectStatement, path)) {
          throw new SQLParserException(
              "The selected sources have no column besides KEY, which this join does not keep. "
                  + "Select the row key as an ordinary column, for example KEY AS id.");
        }
      }
    }
  }

  private static boolean hasColumns(UnarySelectStatement selectStatement, String pattern) {
    List<FromPart> parts =
        selectStatement.getFromParts().stream()
            .filter(
                part ->
                    pattern.equals(Constants.ALL_PATH)
                        || part.getPrefix() == null
                        || pattern.startsWith(part.getPrefix() + SQLConstant.DOT))
            .collect(Collectors.toList());
    return parts.isEmpty() || parts.stream().anyMatch(IginXSqlVisitor::hasColumns);
  }

  /** Whether a source may have a column besides its row key. */
  private static boolean hasColumns(FromPart part) {
    SelectStatement query = getQuery(part);
    if (query == null) {
      return true;
    }
    UnarySelectStatement select = query.getFirstUnarySelectStatement();
    return select.getExpressions().stream()
        .anyMatch(
            expression -> {
              String name =
                  expression.hasAlias() ? expression.getAlias() : expression.getColumnName();
              return StringUtils.isPattern(name)
                  ? hasColumns(select, name)
                  : !KeyClause.isInternal(name);
            });
  }

  /** An ordinary column named key is shown with its source, because a bare key is a row key. */
  private String parseAlias(
      SqlParser.AsClauseContext ctx, Expression expression, UnarySelectStatement selectStatement) {
    String alias = parseIdentifier(ctx.identifier());
    if (!alias.equalsIgnoreCase(Constants.KEY)) {
      return alias;
    }
    String source = null;
    for (FromPart fromPart : selectStatement.getFromParts()) {
      String prefix = fromPart.getPrefix();
      if (selectStatement.getFromParts().size() == 1
          || (prefix != null && expression.getColumnName().startsWith(prefix + SQLConstant.DOT))) {
        source = prefix;
      }
    }
    return source == null ? alias : source + SQLConstant.DOT + alias;
  }

  /** The name of an expression shows KEY instead of the column that it reads the row key from. */
  private static void hideKeyColumn(Expression expression) {
    String name = expression.getColumnName();
    String label = KeyClause.getLabel(name);
    if (!expression.hasAlias()
        && expression.getType() != Expression.ExpressionType.Base
        && !name.equals(label)) {
      expression.setAlias(label);
    }
  }

  private String newKeyColumn() {
    return KeyExpression.KEY_PREFIX + keyColumnCount++;
  }

  /** Let the subquery of an expression return the row keys that it selects as columns. */
  private void convertKeys(SelectStatement statement, boolean isExists) {
    statement.convertKeys(this::newKeyColumn);
    statement.setResultUse(isExists ? KeyClause.ResultUse.Rows : KeyClause.ResultUse.Columns);
    statement.retainNullRows();
  }

  /**
   * Parse the condition of a query. If the query joins its sources without merging their row keys,
   * a condition on KEY has to hold for the row key of each of them.
   */
  private FilterData parseWhere(OrExpressionContext ctx, UnarySelectStatement selectStatement) {
    FilterData filterData = parseOrExpression(ctx, selectStatement);
    List<FilterData> filters = new ArrayList<>();
    filters.add(filterData);
    while (selectStatement.getKeyClause().nextSource()) {
      filters.add(parseOrExpression(ctx, selectStatement));
    }
    return filters.size() == 1 ? filterData : new FilterData(filters, FilterType.And);
  }

  /** The row key of the rows that the clause works on, as a column of these rows. */
  private Expression parseKey(UnarySelectStatement selectStatement, Pos pos) {
    if (sortedResult != null) {
      return parseOrderKey(sortedResult);
    }
    KeyClause keyClause = selectStatement.getKeyClause();
    int keyCount = checkRowKey(selectStatement, pos);
    if (keyCount > 1) {
      while (keyClause.getSourceColumns().size() < keyCount) {
        keyClause.getSourceColumns().add(newKeyColumn());
      }
      return new BaseExpression(keyClause.getCurrentSourceColumn());
    }
    if (selectStatement.hasDownsample() && !inFunction && !filterPosSet.contains(pos)) {
      if (keyClause.getWindowColumn() == null) {
        keyClause.setWindowColumn(newKeyColumn());
      }
      return new BaseExpression(keyClause.getWindowColumn());
    }
    if (keyClause.getInputColumn() == null) {
      keyClause.setInputColumn(newKeyColumn());
    }
    return new BaseExpression(keyClause.getInputColumn());
  }

  /** The full name of the column that a clause names. */
  private String parseColumn(PathContext ctx, UnarySelectStatement statement, Pos pos) {
    if (KeyNames.isKey(ctx)) {
      return parseKey(statement, pos).getColumnName();
    }
    String path = parsePath(ctx);
    return getFullPath(path, statement, pos);
  }

  /** Sources aligned by key keep their order in SELECT *; other joins sort all columns by name. */
  private static List<Expression> listBySource(
      List<Expression> all, UnarySelectStatement selectStatement) {
    List<FromPart> fromParts = selectStatement.getFromParts();
    if (fromParts.stream()
        .noneMatch(
            part -> part.getJoinCondition() != null && part.getJoinCondition().isJoinByKey())) {
      return all;
    }
    List<String> patterns =
        fromParts.stream()
            .flatMap(part -> getOutputPatterns(part).stream())
            .filter(pattern -> !KeyClause.isInternal(pattern))
            .collect(Collectors.toList());
    for (String pattern : patterns) {
      if (!StringUtils.isPattern(pattern) && Collections.frequency(patterns, pattern) > 1) {
        throw new SQLParserException(Rename.repeatedNameMessage(pattern));
      }
      // Unnamed subqueries may overlap. Never list a column twice.
      if (patterns.stream().filter(other -> StringUtils.match(pattern, other)).count() > 1) {
        return all;
      }
    }
    return patterns.stream().map(BaseExpression::new).collect(Collectors.toList());
  }

  /** The query behind a source, null if there is none. */
  private static SelectStatement getQuery(FromPart part) {
    if (part instanceof SubQueryFromPart) {
      return ((SubQueryFromPart) part).getSubQuery();
    }
    return part instanceof CteFromPart ? ((CteFromPart) part).getCte().getStatement() : null;
  }

  /** The columns of a source as the outer query names them, "*" if only execution knows them. */
  private static List<String> getOutputPatterns(FromPart part) {
    SelectStatement query = getQuery(part);
    if (query == null) {
      return part.getPatterns();
    }
    List<String> patterns = getOutputPatterns(query);
    if (patterns.contains(Constants.ALL_PATH)) {
      return patterns;
    }
    if (part instanceof CteFromPart) {
      return part.getPatterns();
    }
    return part.hasAlias()
        ? Collections.singletonList(part.getPrefix() + Constants.ALL_PATH_SUFFIX)
        : ((SubQueryFromPart) part).getUnnamedColumns().getNames(patterns);
  }

  private static List<String> getOutputPatterns(SelectStatement query) {
    while (query instanceof BinarySelectStatement) {
      query = ((BinarySelectStatement) query).getLeftQuery();
    }
    UnarySelectStatement select = (UnarySelectStatement) query;
    if (select.hasDownsample()) {
      // window_start and window_end never get the alias of the source
      return Collections.singletonList(Constants.ALL_PATH);
    }
    List<String> patterns = new ArrayList<>();
    for (Expression expression : select.getExpressions()) {
      if (expression instanceof FuncExpression && ((FuncExpression) expression).isPyUDF()) {
        // a UDF names its columns itself
        return Collections.singletonList(Constants.ALL_PATH);
      } else if (expression.hasAlias()) {
        patterns.add(expression.getAlias());
      } else if (expression.getColumnName().equals(Constants.ALL_PATH)) {
        select.getFromParts().forEach(part -> patterns.addAll(getOutputPatterns(part)));
      } else {
        patterns.add(expression.getColumnName());
      }
    }
    return patterns;
  }

  private List<Expression> parseSequence(SequenceContext ctx) {
    long start = 0;
    long increment = 1;
    if (ctx.start != null) {
      Object startObject = parseValue(ctx.start);
      if (!(startObject instanceof Long)) {
        throw new SQLParserException("The value of start in sequence should be a long.");
      }
      start = (Long) startObject;
      Object incrementObject = parseValue(ctx.increment);
      if (!(incrementObject instanceof Long)) {
        throw new SQLParserException("The value of increment in sequence should be a long.");
      }
      increment = (Long) incrementObject;
    }
    String sequenceName =
        SequenceExpression.SEQUENCE_PREFIX + "(" + start + ", " + increment + ")@" + sequenceCount;
    sequenceCount++;
    return Collections.singletonList(new SequenceExpression(start, increment, sequenceName));
  }

  private void parseSelectPathsWithValue2Meta(
      SelectClauseContext ctx, UnarySelectStatement selectStatement) {
    SelectStatement subStatement =
        parseQueryClause(ctx.queryClause(), selectStatement.getCteList(), false);
    if (ctx.orderByClause() != null) {
      parseOrderByClause(ctx.orderByClause(), subStatement);
    }
    if (ctx.limitClause() != null) {
      parseLimitClause(ctx.limitClause(), subStatement);
    }

    convertKeys(subStatement, false);
    selectStatement.addSelectClauseExpression(new FromValueExpression(subStatement));
    selectStatement.setHasValueToSelectedPath(true);
  }

  private List<Expression> parseExpression(
      ExpressionContext ctx, UnarySelectStatement selectStatement) {
    return parseExpression(ctx, selectStatement, Pos.SelectClause);
  }

  private List<Expression> parseExpression(
      ExpressionContext ctx, UnarySelectStatement selectStatement, Pos pos) {
    if (ctx.function() != null) {
      return Collections.singletonList(parseFuncExpression(ctx, selectStatement, pos));
    }
    if (ctx.path() != null && !ctx.path().isEmpty()) {
      return Collections.singletonList(parseBaseExpression(ctx, selectStatement, pos));
    }
    if (ctx.constant() != null) {
      return Collections.singletonList(new ConstantExpression(parseValue(ctx.constant())));
    }
    if (ctx.caseSpecification() != null) {
      return Collections.singletonList(
          parseCaseWhenExpression(ctx.caseSpecification(), selectStatement, pos));
    }

    List<Expression> ret = new ArrayList<>();
    if (KeyNames.isKey(KeyNames.operand(ctx))) {
      return Collections.singletonList(parseKey(selectStatement, pos));
    }
    if (ctx.inBracketExpr != null) {
      List<Expression> expressions = parseExpression(ctx.inBracketExpr, selectStatement, pos);
      for (Expression expression : expressions) {
        ret.add(new BracketExpression(expression));
      }
    } else if (ctx.expr != null) {
      List<Expression> expressions = parseExpression(ctx.expr, selectStatement, pos);
      Operator operator = parseOperator(ctx);
      for (Expression expression : expressions) {
        UnaryExpression unary = new UnaryExpression(operator, expression);
        unary.setExact(exact);
        ret.add(unary);
      }
    } else if (ctx.leftExpr != null && ctx.rightExpr != null) {
      List<Expression> leftExpressions = parseExpression(ctx.leftExpr, selectStatement, pos);
      List<Expression> rightExpressions = parseExpression(ctx.rightExpr, selectStatement, pos);
      Operator operator = parseOperator(ctx);
      for (Expression leftExpression : leftExpressions) {
        for (Expression rightExpression : rightExpressions) {
          BinaryExpression binary = new BinaryExpression(leftExpression, rightExpression, operator);
          binary.setExact(exact);
          ret.add(binary);
        }
      }
    } else if (ctx.subquery() != null) {
      SelectStatement subStatement = parseSubQuery(ctx.subquery(), selectStatement, "select");
      if (subStatement.getSelectType() != SelectStatement.SelectStatementType.UNARY) {
        throw new SQLParserException("Not supported for set operator used in select subquery.");
      }
      UnarySelectStatement subUnaryStatement = (UnarySelectStatement) subStatement;
      convertKeys(subUnaryStatement, false);
      // 计算子查询的自由变量
      subUnaryStatement.initFreeVariables();

      subUnaryStatement
          .getExpressions()
          .forEach(
              expression -> {
                String name =
                    expression.hasAlias() ? expression.getAlias() : expression.getColumnName();
                renameIfUsed(expression, selectStatement);
                String selectedPath =
                    expression.hasAlias() ? expression.getAlias() : expression.getColumnName();
                if (selectStatement.hasJoinParts()
                    && selectedPath.equals(name)
                    && !StringUtils.isPattern(name)
                    && !KeyClause.isInternal(name)) {
                  // "*" stands for the columns of the sources only
                  rename(expression);
                  selectedPath = expression.getAlias();
                }
                BaseExpression baseExpression = new BaseExpression(selectedPath);
                if (KeyClause.isInternal(selectedPath)) {
                  baseExpression.setAlias(KEY_VALUE);
                } else if (!selectedPath.equals(name)) {
                  baseExpression.setAlias(name);
                }
                ret.add(baseExpression);
              });

      Filter filter = new BoolFilter(true);

      selectStatement.addSelectSubQueryPart(
          new SubQueryFromPart(subUnaryStatement, new JoinCondition(JoinType.SingleJoin, filter)));
    } else {
      throw new SQLParserException("Illegal selected expression");
    }
    return ret;
  }

  private Expression parseFuncExpression(
      ExpressionContext ctx, UnarySelectStatement selectStatement, Pos pos) {
    FunctionContext funcCtx = ctx.function();
    String funcName = funcCtx.functionName().getText();

    boolean isDistinct = false;
    if (funcCtx.ALL() != null || funcCtx.DISTINCT() != null) {
      if (!FunctionUtils.isCanUseSetQuantifierFunction(funcName)) {
        throw new SQLParserException(
            "Function: " + funcName + " can't use ALL or DISTINCT in bracket.");
      }
      if (funcCtx.DISTINCT() != null) {
        isDistinct = true;
      }
    }

    List<Expression> columns = new ArrayList<>();
    boolean outerFunction = inFunction;
    inFunction = true;
    for (ExpressionContext exprCtx : funcCtx.expression()) {
      columns.addAll(parseExpression(exprCtx, selectStatement, pos));
    }
    inFunction = outerFunction;

    List<Object> args = new ArrayList<>();
    ListIterator<Expression> iter = columns.listIterator(columns.size());
    int expectedColumnsSize =
        FunctionUtils.isSysFunc(funcName)
            ? FunctionUtils.getExpectedParamNum(funcName)
            : 1; // 目前，只把UDF常数参数中的第一个转化成常量列传入UDF，剩余其它常量参数依然是作为现有UDF的常量参数传进去
    while (iter.hasPrevious() && columns.size() > expectedColumnsSize) {
      Expression expression = iter.previous();
      if (!ExpressionUtils.isConstantArithmeticExpr(expression)) {
        break;
      }
      Value value;
      try {
        value = ExprUtils.calculateExpr(null, expression);
      } catch (PhysicalException e) {
        throw new SQLParserException(
            String.format(
                "fail to calculate const arithmetic expression: %s, cause by: %s",
                expression.getColumnName(), e));
      }
      args.add(value.getValue());
      iter.remove();
    }
    Collections.reverse(args);

    Map<String, Object> kwargs = new HashMap<>();
    for (ParamContext paramContext : funcCtx.param()) {
      Object val = parseValue(paramContext.value);
      if (paramContext.key != null) {
        String key = paramContext.key.getText();
        kwargs.put(key, val);
      } else {
        args.add(val);
      }
    }
    FuncExpression function = new FuncExpression(funcName, columns, args, kwargs, isDistinct);
    function.setExact(exact);
    if (pos == Pos.HavingClause) {
      selectStatement.addHiddenFunction(function);
    }
    return function;
  }

  private Expression parseBaseExpression(
      ExpressionContext ctx, UnarySelectStatement selectStatement, Pos pos) {
    if (KeyNames.isKey(ctx.path())) {
      return parseKey(selectStatement, pos);
    }
    String selectedPath = parsePath(ctx.path());
    if (sortedResult != null) {
      return new BaseExpression(findResultColumn(selectedPath, sortedResult));
    }

    selectedPath = getFullPath(selectedPath, selectStatement, pos);
    if (filterPosSet.contains(pos)) {
      return new BaseExpression(selectedPath);
    }
    String originPath = getOriginPath(selectedPath, selectStatement);
    if (originPath != null && pos == Pos.SelectClause) {
      selectStatement.addSelectPath(originPath);
    }
    return new BaseExpression(selectedPath);
  }

  private Expression parseCaseWhenExpression(
      CaseSpecificationContext ctx, UnarySelectStatement selectStatement, Pos pos) {
    if (ctx.simpleCase() != null) {
      return parseSimpleCase(ctx.simpleCase(), selectStatement, pos);
    } else if (ctx.searchedCase() != null) {
      return parseSearchedCase(ctx.searchedCase(), selectStatement, pos);
    } else {
      throw new SQLParserException("Illegal case when selected expression");
    }
  }

  private CaseWhenExpression parseSimpleCase(
      SimpleCaseContext ctx, UnarySelectStatement selectStatement, Pos pos) {
    List<Filter> conditions = new ArrayList<>();
    List<Expression> results = new ArrayList<>();
    Expression leftExpr = parseExpression(ctx.expression(), selectStatement, pos).get(0);
    String leftPath = ExpressionUtils.transformToBaseExpr(leftExpr);

    for (SimpleWhenClauseContext context : ctx.simpleWhenClause()) {
      if (context.value != null) {
        Expression rightExpr = parseExpression(context.value, selectStatement, pos).get(0);
        String rightPath = ExpressionUtils.transformToBaseExpr(rightExpr);
        Op op =
            context.comparisonOperator() == null
                ? Op.E
                : Op.str2Op(context.comparisonOperator().getText().trim().toLowerCase());
        if (leftPath != null && rightPath != null) {
          conditions.add(new PathFilter(leftPath, op, rightPath));
        } else {
          conditions.add(new ExprFilter(leftExpr, op, rightExpr));
        }
      } else {
        String strOp = context.stringLikeOperator().getText().trim().toLowerCase();
        if (context.NOT() != null || context.EXCLAMATION() != null) {
          strOp = "not " + strOp;
        }
        Op op = Op.str2Op(strOp);
        String regex = context.regex.getText();
        Value value = new Value(unescapeStringLiteral(regex));
        if (leftPath != null) {
          conditions.add(new ValueFilter(leftPath, op, value));
        } else {
          conditions.add(new ExprFilter(leftExpr, op, new ConstantExpression(value)));
        }
      }

      results.add(parseExpression(context.result, selectStatement, pos).get(0));
    }
    Expression resultElse = null;
    if (ctx.elseClause() != null) {
      resultElse = parseExpression(ctx.elseClause().expression(), selectStatement, pos).get(0);
    }
    String columnName = CaseWhenExpression.CASE_WHEN_PREFIX + caseWhenCount;
    caseWhenCount++;
    return new CaseWhenExpression(conditions, results, resultElse, columnName);
  }

  private CaseWhenExpression parseSearchedCase(
      SearchedCaseContext ctx, UnarySelectStatement selectStatement, Pos pos) {
    List<Filter> conditions = new ArrayList<>();
    List<Expression> results = new ArrayList<>();
    for (SearchedWhenClauseContext context : ctx.searchedWhenClause()) {
      FilterData filterData =
          parseOrExpression(context.condition, selectStatement, Pos.SelectClause);
      if (pos == Pos.SelectClause) {
        filterData.getSubQueryFromPartList().forEach(selectStatement::addSelectSubQueryPart);
      } else if (!filterData.getSubQueryFromPartList().isEmpty()) {
        throw new SQLParserException(
            "Subquery is not supported to be used in case when expression.");
      }
      conditions.add(filterData.getFilter());
      filterData.getPathList().forEach(selectStatement::addSelectPath);
      results.add(parseExpression(context.result, selectStatement, pos).get(0));
    }

    Expression resultElse = null;
    if (ctx.elseClause() != null) {
      resultElse = parseExpression(ctx.elseClause().expression(), selectStatement, pos).get(0);
    }
    String columnName = CaseWhenExpression.CASE_WHEN_PREFIX + caseWhenCount;
    caseWhenCount++;
    return new CaseWhenExpression(conditions, results, resultElse, columnName);
  }

  private Operator parseOperator(ExpressionContext ctx) {
    if (ctx.STAR() != null) {
      return Operator.STAR;
    } else if (ctx.DIV() != null) {
      return Operator.DIV;
    } else if (ctx.MOD() != null) {
      return Operator.MOD;
    } else if (ctx.PLUS() != null) {
      return Operator.PLUS;
    } else if (ctx.MINUS() != null) {
      return Operator.MINUS;
    } else {
      throw new SQLParserException("Unknown operator in expression");
    }
  }

  private void parseSpecialClause(SpecialClauseContext ctx, UnarySelectStatement selectStatement) {
    if (ctx.downsampleClause() != null) {
      parseDownsampleClause(ctx.downsampleClause(), selectStatement);
    }
    if (ctx.groupByClause() != null) {
      parseGroupByClause(ctx.groupByClause(), selectStatement);
    }
    if (ctx.havingClause() != null) {
      FilterData filterData =
          parseOrExpression(ctx.havingClause().orExpression(), selectStatement, Pos.HavingClause);
      selectStatement.setHavingFilter(filterData.getFilter());
      filterData.getPathList().forEach(selectStatement::addHavingPath);
      filterData.getSubQueryFromPartList().forEach(selectStatement::addHavingSubQueryPart);
    }
  }

  private void parseDownsampleClause(
      DownsampleClauseContext ctx, UnarySelectStatement selectStatement) {
    if (ExprUtils.hasCaseWhen(selectStatement.getExpressions())) {
      throw new SQLParserException(
          "CASE WHEN is not supported to be selected when sql is downsample.");
    }
    long precision = parseAggLen(ctx.aggLen(0));
    // An explicit full-domain interval has the same scan bounds but a different window origin.
    selectStatement.setImplicitDownsampleInterval(ctx.timeInterval() == null);
    Pair<Long, Long> timeInterval = parseTimeInterval(ctx.timeInterval());
    long startKey = timeInterval.k;
    long endKey = timeInterval.v;
    selectStatement.setStartKey(startKey);
    selectStatement.setEndKey(endKey);
    selectStatement.setPrecision(precision);
    selectStatement.setSlideDistance(precision);
    selectStatement.setHasDownsample(true);
    if (ctx.SLIDE() != null) {
      long distance = parseAggLen(ctx.aggLen(1));
      selectStatement.setSlideDistance(distance);
    }

    // merge value filter and group time range filter
    KeyFilter startKeyFilter = new KeyFilter(Op.GE, startKey);
    KeyFilter endKeyFilter = new KeyFilter(Op.L, endKey);
    Filter mergedFilter;
    if (selectStatement.hasValueFilter()) {
      mergedFilter =
          new AndFilter(
              new ArrayList<>(
                  Arrays.asList(selectStatement.getFilter(), startKeyFilter, endKeyFilter)));
    } else {
      mergedFilter = new AndFilter(new ArrayList<>(Arrays.asList(startKeyFilter, endKeyFilter)));
      selectStatement.setHasValueFilter(true);
    }
    selectStatement.setFilter(mergedFilter);
  }

  private void parseGroupByClause(GroupByClauseContext ctx, UnarySelectStatement selectStatement) {
    selectStatement.setHasGroupBy(true);
    for (GroupByItemContext groupByItemContext : ctx.groupByItem()) {
      Expression groupByExpr = parseGroupByItem(groupByItemContext, selectStatement);
      if (selectStatement.getGroupByExpressions().stream()
          .noneMatch(groupByExpr::equalExceptAlias)) {
        selectStatement.setGroupByExpr(groupByExpr);
      }
    }

    // 检查SELECT子句中未被聚合的列是否在GROUP BY子句中出现
    selectStatement
        .getExpressions()
        .forEach(
            selectExpr -> {
              if (ExpressionUtils.getExprMappingType(selectExpr) == MappingType.RowMapping) {
                boolean foundInGroupBy = false;
                for (int i = 0; i < selectStatement.getGroupByExpressions().size(); i++) {
                  Expression groupByExpr = selectStatement.getGroupByExpressions().get(i);
                  if (selectExpr.equalExceptAlias(groupByExpr)) {
                    selectStatement.getGroupByExpressions().set(i, selectExpr);
                    foundInGroupBy = true;
                    break;
                  }
                }
                if (!foundInGroupBy) {
                  throw new SQLParserException(
                      String.format(
                          "Selected expression '%s' does not exist in GROUP BY clause.",
                          selectExpr.getColumnName()));
                }
              }
            });
  }

  private Expression parseGroupByItem(
      GroupByItemContext ctx, UnarySelectStatement selectStatement) {
    PathContext groupByPath = ctx.expression().path();
    if (groupByPath != null) {
      if (KeyNames.isKey(groupByPath)) {
        return parseKey(selectStatement, Pos.GroupByClause);
      }
      String path = parsePath(groupByPath);
      if (path.contains("*")) {
        throw new SQLParserException(
            String.format("GROUP BY column '%s' has '*', which is not supported.", path));
      }

      boolean isAmbiguous = findAliases(path, selectStatement).size() > 1;
      String fullPath = isAmbiguous ? path : getFullPath(path, selectStatement, Pos.GroupByClause);

      Set<Expression> groupByExprSet = new HashSet<>();
      for (Expression selectExpr : selectStatement.getExpressions()) {
        if (selectExpr.getColumnName().equals(fullPath)) { // 直接匹配select表达式
          groupByExprSet.add(selectExpr);
          continue;
        }
        if (isAlias(path, fullPath, selectExpr)) { // 根据别名匹配select表达式
          groupByExprSet.add(selectExpr);
        }
      }

      // 匹配到了多个select表达式
      if (groupByExprSet.size() > 1) {
        throw new SQLParserException(String.format("GROUP BY column '%s' is ambiguous.", path));
      }
      if (groupByExprSet.isEmpty() && isAmbiguous) {
        throw new SQLParserException(Header.ambiguousColumnMessage(path));
      }

      String originPath = getOriginPath(fullPath, selectStatement);
      if (originPath != null) {
        selectStatement.addGroupByPath(originPath);
      }

      // GROUP BY的列没有出现在SELECT子句中
      if (groupByExprSet.isEmpty()) {
        return new BaseExpression(fullPath);
      } else {
        return groupByExprSet.iterator().next();
      }
    } else {
      assert ctx.expression() != null;
      if (ctx.expression().subquery() != null) {
        throw new SQLParserException("Subquery is not supported in GROUP BY columns.");
      }
      Expression expr =
          parseExpression(ctx.expression(), selectStatement, Pos.GroupByClause).get(0);
      MappingType type = ExpressionUtils.getExprMappingType(expr);
      if (type == MappingType.SetMapping || type == MappingType.Mapping) {
        throw new SQLParserException("GROUP BY column can not use SetToSet/SetToRow functions.");
      }

      // 查找需要加入到pathSet的path
      List<BaseExpression> baseExpressions =
          ExpressionUtils.getBaseExpressionList(Collections.singletonList(expr), false);
      baseExpressions.forEach(
          baseExpression -> {
            String originPath = getOriginPath(baseExpression.getPathName(), selectStatement);
            if (originPath != null) {
              selectStatement.addGroupByPath(originPath);
            }
          });
      return expr;
    }
  }

  /** @param fullPath the path with its source, which is also a part of an alias named key */
  private static boolean isAlias(String path, String fullPath, Expression selectExpr) {
    String alias = selectExpr.getAlias();
    return path.equalsIgnoreCase(Constants.KEY)
        ? alias.equals(path) || alias.equals(fullPath)
        : alias.equals(path) && !path.toLowerCase().endsWith(SQLConstant.DOT + Constants.KEY);
  }

  // like standard SQL, limit N, M means limit M offset N
  private void parseLimitClause(LimitClauseContext ctx, SelectStatement selectStatement) {
    Pair<Integer, Integer> p = getLimitAndOffsetFromCtx(ctx);
    selectStatement.setLimit(p.k);
    selectStatement.setOffset(p.v);
  }

  private void parseLimitClause(LimitClauseContext ctx, ShowColumnsStatement statement) {
    Pair<Integer, Integer> p = getLimitAndOffsetFromCtx(ctx);
    statement.setLimit(p.k);
    statement.setOffset(p.v);
  }

  private Pair<Integer, Integer> getLimitAndOffsetFromCtx(LimitClauseContext ctx)
      throws SQLParserException {
    int limit = Integer.parseInt(ctx.INT().getText());
    int offset = 0;
    if (ctx.offsetClause() != null) {
      offset = Integer.parseInt(ctx.offsetClause().INT().getText());
    }
    return new Pair<>(limit, offset);
  }

  private void parseOrderByClause(OrderByClauseContext ctx, SelectStatement selectStatement) {
    if (ctx.KEY() != null) {
      selectStatement.setOrderByExpr(parseOrderKey(selectStatement));
      selectStatement.setAscending(ctx.DESC() == null);
    }
    if (ctx.orderItem() != null) {
      for (SqlParser.OrderItemContext itemCtx : ctx.orderItem()) {
        parseOrderItem(itemCtx, selectStatement);
      }
    }
  }

  /** Return how many row keys KEY means, which is more than one in the condition of a join. */
  private static int checkRowKey(UnarySelectStatement selectStatement, Pos pos) {
    boolean aggregated =
        pos == Pos.OrderByClause
            && selectStatement.getQueryType() == UnarySelectStatement.QueryType.AggregateQuery;
    int keyCount = pos == Pos.FromClause || aggregated ? 0 : selectStatement.getKeyCount();
    if (keyCount == 0 || (keyCount > 1 && pos != Pos.WhereClause)) {
      throw new SQLParserException(NO_ROW_KEY);
    }
    return keyCount;
  }

  private Expression parseOrderKey(SelectStatement selectStatement) {
    if (selectStatement.isResultSorted()) {
      if (!selectStatement.hasRowKey()) {
        throw new SQLParserException(NO_ROW_KEY);
      }
      return new KeyExpression(SQLConstant.KEY);
    }
    UnarySelectStatement statement = (UnarySelectStatement) selectStatement;
    if (statement.isDistinct() || statement.hasGroupBy() || statement.hasDownsample()) {
      return parseKey(statement, Pos.OrderByClause);
    }
    checkRowKey(statement, Pos.OrderByClause);
    return new KeyExpression(SQLConstant.KEY);
  }

  /** ORDER BY after a set operator or after brackets works on the columns of the result. */
  private void parseResultOrderItem(OrderItemContext ctx, SelectStatement selectStatement) {
    if (ctx.expression().path() != null) {
      String path = parsePath(ctx.expression().path());
      if (path.contains("*")) {
        throw new SQLParserException(
            String.format("ORDER BY column '%s' has '*', which is not supported.", path));
      }
      selectStatement.setOrderByExpr(new BaseExpression(findResultColumn(path, selectStatement)));
      return;
    }
    sortedResult = selectStatement;
    Expression expression =
        parseExpression(
                ctx.expression(), selectStatement.getFirstUnarySelectStatement(), Pos.OrderByClause)
            .get(0);
    sortedResult = null;
    selectStatement.setOrderByExpr(expression);
  }

  private String findResultColumn(String path, SelectStatement selectStatement) {
    UnarySelectStatement statement = selectStatement.getFirstUnarySelectStatement();
    boolean isAmbiguous = findAliases(path, statement).size() > 1;
    String fullPath = isAmbiguous ? path : getFullPath(path, statement, Pos.SelectClause);
    Set<String> columns = new HashSet<>();
    for (Expression column : selectStatement.getExpressions()) {
      String name = column.hasAlias() ? column.getAlias() : column.getColumnName();
      if (name.equals(path) || name.equals(fullPath)) {
        columns.add(name);
      }
    }
    if (columns.size() > 1) {
      throw new SQLParserException(String.format("ORDER BY column '%s' is ambiguous.", path));
    }
    if (columns.isEmpty() && isAmbiguous) {
      throw new SQLParserException(Header.ambiguousColumnMessage(path));
    }
    return columns.isEmpty() ? fullPath : columns.iterator().next();
  }

  private void parseOrderItem(OrderItemContext ctx, SelectStatement selectStatement) {
    UnarySelectStatement statement = selectStatement.getFirstUnarySelectStatement();
    if (KeyNames.isKey(KeyNames.operand(ctx.expression()))) {
      selectStatement.setOrderByExpr(parseOrderKey(selectStatement));
    } else if (selectStatement.isResultSorted()) {
      parseResultOrderItem(ctx, selectStatement);
    } else if (ctx.expression().path() != null) {
      String path = parsePath(ctx.expression().path());

      // 同一列可能被选择多次
      Map<String, Expression> orderByExprs = new HashMap<>();
      boolean isBehindWildcard = false;
      if (path.contains("*")) {
        throw new SQLParserException(
            String.format("ORDER BY column '%s' has '*', which is not supported.", path));
      }

      boolean isAmbiguous = findAliases(path, statement).size() > 1;
      String fullPath = isAmbiguous ? path : getFullPath(path, statement, Pos.OrderByClause);

      for (Expression selectExpr : selectStatement.getExpressions()) {
        if (ExpressionUtils.isWildcard(selectExpr)) {
          isBehindWildcard |= StringUtils.match(fullPath, selectExpr.getColumnName());
          continue;
        }
        if (fullPath.equals(selectExpr.getColumnName())) { // 直接匹配select表达式
          orderByExprs.put(fullPath, new BaseExpression(fullPath));
          continue;
        }
        if (isAlias(path, fullPath, selectExpr)) { // 根据别名匹配select表达式
          orderByExprs.put(selectExpr.getColumnName(), selectExpr);
        }
      }

      // 匹配到了多个select表达式
      if (orderByExprs.size() > 1) {
        throw new SQLParserException(String.format("ORDER BY column '%s' is ambiguous.", path));
      }
      if (orderByExprs.isEmpty() && isAmbiguous) {
        throw new SQLParserException(Header.ambiguousColumnMessage(path));
      }

      // SELECT v AS x, *: ORDER BY x means v, even if there is a column n.x
      if (orderByExprs.isEmpty() && isBehindWildcard) {
        orderByExprs.put(fullPath, new BaseExpression(fullPath));
      }

      // ORDER BY的表达式没有出现在SELECT子句中
      if (orderByExprs.isEmpty()) {
        String originPath = getOriginPath(fullPath, statement);
        if (originPath != null) {
          statement.addOrderByPath(originPath);
        }
        selectStatement.setOrderByExpr(new BaseExpression(fullPath));
      } else {
        selectStatement.setOrderByExpr(orderByExprs.values().iterator().next());
      }
    } else {
      if (ctx.expression().subquery() != null) {
        throw new SQLParserException("Subquery is not supported in ORDER BY columns.");
      }
      Expression expr = parseExpression(ctx.expression(), statement, Pos.OrderByClause).get(0);
      MappingType type = ExpressionUtils.getExprMappingType(expr);
      if (type == MappingType.SetMapping || type == MappingType.Mapping) {
        throw new SQLParserException("ORDER BY column can not use SetToSet/SetToRow functions.");
      }

      // 在SELECT子句中查找相同的表达式，替换ORDER BY中的表达式，避免重复计算（主要是case when）
      boolean foundInSelect = false;
      for (Expression selectExpr : selectStatement.getExpressions()) {
        if (ExpressionUtils.getExprMappingType(selectExpr) == MappingType.RowMapping
            && selectExpr.equalExceptAlias(expr)) {
          selectStatement.setOrderByExpr(selectExpr);
          foundInSelect = true;
          break;
        }
      }
      if (!foundInSelect) {
        selectStatement.setOrderByExpr(expr);
      }

      // 查找需要加入到pathSet的path
      List<BaseExpression> baseExpressions =
          ExpressionUtils.getBaseExpressionList(Collections.singletonList(expr), false);
      baseExpressions.forEach(
          baseExpression -> {
            String originPath = getOriginPath(baseExpression.getPathName(), statement);
            if (originPath != null) {
              ((UnarySelectStatement) selectStatement).addOrderByPath(originPath);
            }
          });
    }

    selectStatement.setAscending(ctx.DESC() == null);
  }

  private long parseAggLen(AggLenContext ctx) {
    try {
      return ctx.TIME_WITH_UNIT() == null
          ? Integer.parseInt(ctx.INT().getText())
          : TimeUtils.convertTimeWithUnitStrToLong(0, ctx.TIME_WITH_UNIT().getText());
    } catch (IllegalArgumentException | ArithmeticException | DateTimeException e) {
      throw new SQLParserException("Invalid or out-of-range window length: " + ctx.getText());
    }
  }

  private Pair<Long, Long> parseTimeInterval(TimeIntervalContext interval) {
    if (interval == null) {
      return new Pair<>(KEY_MIN_VAL, KEY_MAX_VAL);
    }
    long startKey = parseTime(interval.startTime);
    long endKey = parseTime(interval.endTime);
    // The successor of the exclusive domain limit clips to that limit, never to MIN_VALUE.
    if (interval.LR_BRACKET() != null && startKey < KEY_MAX_VAL) {
      startKey++;
    }
    if (interval.RS_BRACKET() != null && endKey < KEY_MAX_VAL) {
      endKey++;
    }
    if (startKey > endKey) {
      throw new SQLParserException("start key should be smaller than end key in key interval.");
    }
    return new Pair<>(Math.max(startKey, KEY_MIN_VAL), Math.max(endKey, KEY_MIN_VAL));
  }

  private TagFilter parseWithClause(WithClauseContext ctx) {
    if (ctx.WITHOUT() != null) {
      return new WithoutTagFilter();
    } else if (ctx.orTagExpression() != null) {
      return parseOrTagExpression(ctx.orTagExpression());
    } else {
      return parseOrPreciseExpression(ctx.orPreciseExpression());
    }
  }

  private TagFilter parseOrTagExpression(OrTagExpressionContext ctx) {
    List<TagFilter> children = new ArrayList<>();
    for (AndTagExpressionContext andCtx : ctx.andTagExpression()) {
      children.add(parseAndTagExpression(andCtx));
    }
    return new OrTagFilter(children);
  }

  private TagFilter parseAndTagExpression(AndTagExpressionContext ctx) {
    List<TagFilter> children = new ArrayList<>();
    for (TagExpressionContext tagCtx : ctx.tagExpression()) {
      children.add(parseTagExpression(tagCtx));
    }
    return new AndTagFilter(children);
  }

  private TagFilter parseTagExpression(TagExpressionContext ctx) {
    if (ctx.orTagExpression() != null) {
      return parseOrTagExpression(ctx.orTagExpression());
    }
    String tagKey = parseTagKey(ctx.tagKey());
    String tagValue = parseTagValue(ctx.tagValue());
    return new BaseTagFilter(tagKey, tagValue);
  }

  private TagFilter parseOrPreciseExpression(OrPreciseExpressionContext ctx) {
    List<BasePreciseTagFilter> children = new ArrayList<>();
    for (AndPreciseExpressionContext tagCtx : ctx.andPreciseExpression()) {
      children.add(parseAndPreciseExpression(tagCtx));
    }
    return new PreciseTagFilter(children);
  }

  private BasePreciseTagFilter parseAndPreciseExpression(AndPreciseExpressionContext ctx) {
    Map<String, String> tagKVMap = new HashMap<>();
    for (PreciseTagExpressionContext tagCtx : ctx.preciseTagExpression()) {
      String tagKey = parseTagKey(tagCtx.tagKey());
      String tagValue = parseTagValue(tagCtx.tagValue());
      tagKVMap.put(tagKey, tagValue);
    }
    return new BasePreciseTagFilter(tagKVMap);
  }

  private FilterData parseOrExpression(OrExpressionContext ctx, Statement statement) {
    return parseOrExpression(ctx, statement, Pos.WhereClause);
  }

  private FilterData parseOrExpression(OrExpressionContext ctx, Statement statement, Pos pos) {
    List<FilterData> children = new ArrayList<>();
    for (AndExpressionContext andCtx : ctx.andExpression()) {
      children.add(parseAndExpression(andCtx, statement, pos));
    }
    return children.size() == 1 ? children.get(0) : new FilterData(children, FilterType.Or);
  }

  private FilterData parseAndExpression(AndExpressionContext ctx, Statement statement, Pos pos) {
    List<FilterData> children = new ArrayList<>();
    for (PredicateContext predicateCtx : ctx.predicate()) {
      children.add(parsePredicate(predicateCtx, statement, pos));
    }
    return children.size() == 1 ? children.get(0) : new FilterData(children, FilterType.And);
  }

  private FilterData parsePredicate(PredicateContext ctx, Statement statement, Pos pos) {
    if (ctx.orExpression() != null) {
      FilterData filterData = parseOrExpression(ctx.orExpression(), statement, pos);
      if (ctx.NOT() != null || ctx.EXCLAMATION() != null) {
        filterData.setFilter(new NotFilter(filterData.getFilter()));
      }
      return filterData;
    } else if (ctx.predicate() != null) {
      FilterData filterData = parsePredicate(ctx.predicate(), statement, pos);
      filterData.setFilter(new NotFilter(filterData.getFilter()));
      return filterData;
    } else {
      StatementType type = statement.getType();
      if (type != StatementType.SELECT) {
        throw new SQLParserException(
            String.format(
                "%s clause can not use value or path filter.", type.toString().toLowerCase()));
      }

      if (ctx.predicateWithSubquery() != null) {
        return parseFilterWithSubQuery(
            ctx.predicateWithSubquery(), (UnarySelectStatement) statement, pos);
      } else if (ctx.comparisonOperator() != null) {
        return parseComparisonFilter(ctx, (UnarySelectStatement) statement, pos);
      } else if (ctx.array() != null && getInFilterPath(ctx.expression(0)) != null) {
        return parseInFilter(ctx, (UnarySelectStatement) statement, pos);
      } else if (ctx.array() == null && ctx.expression(0).path() != null) {
        return parseValueFilter(ctx, (UnarySelectStatement) statement, pos);
      } else {
        return parseExprValueFilter(ctx, (UnarySelectStatement) statement, pos);
      }
    }
  }

  private FilterData parseComparisonFilter(
      PredicateContext ctx, UnarySelectStatement statement, Pos pos) {
    PathContext pathA = ctx.expression(0).path();
    PathContext pathB = ctx.expression(1).path();
    if (pathA != null && pathB != null) {
      return parsePathFilter(ctx, statement, pos);
    } else if ((pathA != null || pathB != null) && getConstant(ctx) != null) {
      return KeyNames.isKey(pathA != null ? pathA : pathB)
          ? parseKeyFilter(ctx, statement, pos)
          : parseValueFilter(ctx, statement, pos);
    } else {
      return parseExprFilter(ctx, statement, pos);
    }
  }

  /** The constant that a comparison has as an operand. */
  private static ConstantContext getConstant(PredicateContext ctx) {
    ConstantContext constant = ctx.expression(0).constant();
    return constant != null ? constant : ctx.expression(1).constant();
  }

  /** The path if the operand of IN is a path or a function of nothing but a path. */
  private static PathContext getInFilterPath(ExpressionContext operand) {
    FunctionContext function = operand.function();
    if (function == null) {
      return operand.path();
    }
    boolean hasOnlyOneParam =
        function.expression().size() == 1
            && function.param().isEmpty()
            && function.ALL() == null
            && function.DISTINCT() == null;
    return hasOnlyOneParam ? function.expression(0).path() : null;
  }

  private FilterData parseInFilter(PredicateContext ctx, UnarySelectStatement statement, Pos pos) {
    FunctionContext function = ctx.expression(0).function();
    PathContext pathContext = getInFilterPath(ctx.expression(0));
    if (function == null && KeyNames.isKey(pathContext)) {
      return parseKeyInFilter(ctx, statement, pos);
    }
    String path = parseColumn(pathContext, statement, pos);
    List<Value> values = new ArrayList<>();

    // deal with having filter with functions like having avg(a) > 3.
    // we need a instead of avg(a) to combine fragments' raw data.
    if (function != null) {
      String funcName = function.functionName().getText();
      if (FunctionUtils.isSysFunc(funcName)) {
        funcName = funcName.toLowerCase();
      }
      path = funcName + "(" + path + ")";
    }

    for (ConstantContext constantContext : ctx.array().constant()) {
      values.add(new Value(parseValue(constantContext)));
    }
    InFilter.InOp inOp = InFilter.InOp.str2Op(ctx.inOperator().getText());

    boolean hasNull = values.removeIf(Value::isNull);
    Filter filter = new InFilter(path, inOp, values);
    if (hasNull) {
      // A null value makes the answer unknown, so NOT IN never holds.
      Filter unknown =
          new ExprFilter(new BaseExpression(path), getValueOp(inOp), new ConstantExpression(null));
      List<Filter> filters = new ArrayList<>(Arrays.asList(filter, unknown));
      filter = inOp.isNotOp() ? new AndFilter(filters) : new OrFilter(filters);
    }
    FilterData filterData = new FilterData(filter);
    filterData.addPaths(getPathsFromPredicate(statement, pathContext));
    return filterData;
  }

  /** The operator that compares with a single one of the values of IN. */
  private static Op getValueOp(InFilter.InOp inOp) {
    if (inOp.isNotOp()) {
      return inOp.isOrOp() ? Op.NE : Op.NE_AND;
    }
    return inOp.isOrOp() ? Op.E : Op.E_AND;
  }

  private FilterData parseKeyInFilter(
      PredicateContext ctx, UnarySelectStatement statement, Pos pos) {
    if (ctx.array().constant().isEmpty()) {
      throw new SQLParserException("IN requires at least one value: " + ctx.getText());
    }
    boolean isNotIn = InFilter.InOp.str2Op(ctx.inOperator().getText()).isNotOp();
    Op op = isNotIn ? Op.NE : Op.E;
    List<Filter> filters = new ArrayList<>();
    for (ConstantContext constant : ctx.array().constant()) {
      // A null value makes the answer unknown, so NOT IN never holds.
      filters.add(createKeyFilter(op, parseValue(constant), statement, pos));
    }
    return new FilterData(isNotIn ? new AndFilter(filters) : new OrFilter(filters));
  }

  private Filter createKeyFilter(Op op, Object value, UnarySelectStatement statement, Pos pos) {
    // Storage engines evaluate the bounds of a row key themselves.
    if (pos == Pos.WhereClause && statement.isKeyed() && value instanceof Long) {
      return new KeyFilter(op, (long) value);
    }
    return new ValueFilter(parseKey(statement, pos).getColumnName(), op, new Value(value));
  }

  private FilterData parseKeyFilter(PredicateContext ctx, UnarySelectStatement statement, Pos pos) {
    // A row has a single key, so there is no difference between any and all.
    Op op = Op.getOpposite(Op.getOpposite(Op.str2Op(ctx.comparisonOperator().getText())));
    // deal with sub clause like 100 < key
    if (ctx.expression(0).constant() != null) {
      op = Op.getDirectionOpposite(op);
    }
    return new FilterData(createKeyFilter(op, parseValue(getConstant(ctx)), statement, pos));
  }

  /** An expression with IN and a list, or with LIKE. */
  private FilterData parseExprValueFilter(
      PredicateContext ctx, UnarySelectStatement statement, Pos pos) {
    Expression expression = parseExpression(ctx.expression(0), statement, pos).get(0);
    Filter filter;
    if (ctx.array() == null) {
      String operator = ctx.stringLikeOperator().getText().trim().toLowerCase();
      boolean isNot = ctx.NOT() != null || ctx.EXCLAMATION() != null;
      Op op = Op.str2Op(isNot ? "not " + operator : operator);
      byte[] regex = unescapeStringLiteral(ctx.regex.getText()).getBytes();
      filter = new ExprFilter(expression, op, new ConstantExpression(regex));
    } else {
      InFilter.InOp inOp = InFilter.InOp.str2Op(ctx.inOperator().getText());
      Op op = getValueOp(inOp);
      List<Filter> filters = new ArrayList<>();
      if (ctx.array().constant().isEmpty()) {
        throw new SQLParserException("IN requires at least one value: " + ctx.getText());
      }
      for (ConstantContext constant : ctx.array().constant()) {
        filters.add(new ExprFilter(expression, op, new ConstantExpression(parseValue(constant))));
      }
      filter = inOp.isNotOp() ? new AndFilter(filters) : new OrFilter(filters);
    }
    FilterData filterData = new FilterData(filter);
    filterData.addPaths(getPathsFromExpression(expression, statement));
    return filterData;
  }

  private FilterData parseExprFilter(
      PredicateContext ctx, UnarySelectStatement statement, Pos pos) {
    Op op = Op.str2Op(ctx.comparisonOperator().getText());
    assert ctx.expression().size() == 2;
    Expression expressionA = parseExpression(ctx.expression().get(0), statement, pos).get(0);
    Expression expressionB = parseExpression(ctx.expression().get(1), statement, pos).get(0);

    FilterData filterData = new FilterData(new ExprFilter(expressionA, op, expressionB));
    filterData.addPaths(getPathsFromExpression(expressionA, statement));
    filterData.addPaths(getPathsFromExpression(expressionB, statement));
    return filterData;
  }

  private FilterData parseValueFilter(
      PredicateContext ctx, UnarySelectStatement statement, Pos pos) {
    PathContext pathContext = ctx.expression(0).path();
    if (pathContext == null) {
      pathContext = ctx.expression(1).path();
    }
    String path = parseColumn(pathContext, statement, pos);

    Op op;
    if (ctx.stringLikeOperator() != null) {
      String strOp = ctx.stringLikeOperator().getText().trim().toLowerCase();
      if (ctx.NOT() != null || ctx.EXCLAMATION() != null) {
        strOp = "not " + strOp;
      }
      op = Op.str2Op(strOp);
    } else {
      op = Op.str2Op(ctx.comparisonOperator().getText().trim().toLowerCase());
      // deal with sub clause like 100 < path
      if (ctx.expression(0).constant() != null) {
        op = Op.getDirectionOpposite(op);
      }
    }

    Value value;
    if (KeyClause.isInternal(path) && ctx.regex != null) {
      throw new SQLParserException("LIKE is not supported for the row key: " + ctx.getText());
    }
    if (ctx.regex != null) {
      String regex = ctx.regex.getText();
      value = new Value(unescapeStringLiteral(regex));
    } else {
      value = new Value(parseValue(getConstant(ctx)));
    }

    FilterData filterData = new FilterData(new ValueFilter(path, op, value));
    filterData.addPaths(getPathsFromPredicate(statement, pathContext));

    return filterData;
  }

  private FilterData parsePathFilter(
      PredicateContext ctx, UnarySelectStatement statement, Pos pos) {
    PathContext pathContextA = ctx.expression(0).path();
    PathContext pathContextB = ctx.expression(1).path();
    String pathA = parseColumn(pathContextA, statement, pos);
    String pathB = parseColumn(pathContextB, statement, pos);

    Op op = Op.str2Op(ctx.comparisonOperator().getText().trim().toLowerCase());

    FilterData filterData = new FilterData(new PathFilter(pathA, op, pathB));
    filterData.addPaths(getPathsFromPredicate(statement, pathContextA, pathContextB));
    return filterData;
  }

  private FilterData parseFilterWithSubQuery(
      PredicateWithSubqueryContext ctx, UnarySelectStatement statement, Pos pos) {
    if (ctx.EXISTS() != null) {
      return parseExistsFilter(ctx, statement);
    } else if (ctx.inOperator() != null) {
      return parseInSubqueryFilter(ctx, statement, pos);
    } else if (ctx.quantifier() != null) {
      return parseQuantifierComparisonFilter(ctx, statement, pos);
    } else if (ctx.subquery().size() == 1) {
      return parseScalarSubQueryComparisonFilter(ctx, statement, pos);
    } else {
      return parseTwoScalarSubQueryComparisonFilter(ctx, statement);
    }
  }

  private FilterData parseExistsFilter(
      PredicateWithSubqueryContext ctx, UnarySelectStatement statement) {
    SelectStatement subStatement = buildSubStatement(ctx, statement, 0, -1);

    // 计算子查询的自由变量
    subStatement.initFreeVariables();
    String markColumn = MARK_PREFIX + markJoinCount;
    markJoinCount += 1;

    Filter filter = new BoolFilter(true);

    boolean isAntiJoin = ctx.NOT() != null;
    SubQueryFromPart subQueryPart =
        new SubQueryFromPart(
            subStatement, new JoinCondition(JoinType.MarkJoin, filter, markColumn, isAntiJoin));

    FilterData filterData = new FilterData(new ValueFilter(markColumn, Op.E, new Value(true)));
    filterData.addSubQueryFromPart(subQueryPart);
    return filterData;
  }

  private FilterData parseInSubqueryFilter(
      PredicateWithSubqueryContext ctx, UnarySelectStatement statement, Pos pos) {
    SelectStatement subStatement = buildSubStatement(ctx, statement, 0, 1);
    // 计算子查询的自由变量
    subStatement.initFreeVariables();
    String markColumn = MARK_PREFIX + markJoinCount;
    markJoinCount += 1;
    FilterData filterData = new FilterData(new ValueFilter(markColumn, Op.E, new Value(true)));

    Filter filter;
    String subQueryPath = getSubQueryColumn(subStatement, statement);
    if (ctx.constant() != null) {
      Value value = new Value(parseValue(ctx.constant()));
      filter = new ValueFilter(subQueryPath, Op.E, value);
    } else if (ctx.path() != null) {
      String pathA = parseColumn(ctx.path(), statement, pos);
      filter = new PathFilter(pathA, Op.E, subQueryPath);
      filterData.addPaths(transformPath(pathA, statement));
    } else {
      assert ctx.expression() != null;
      Expression expr = parseExpression(ctx.expression(), statement, pos).get(0);
      filter =
          pos == Pos.HavingClause
              ? new PathFilter(expr.getColumnName(), Op.E, subQueryPath)
              : new ExprFilter(expr, Op.E, new BaseExpression(subQueryPath));
      filterData.addPaths(getPathsFromExpression(expr, statement));
    }

    boolean isAntiJoin = ctx.inOperator().OPERATOR_NOT_IN() != null;
    SubQueryFromPart subQueryPart =
        new SubQueryFromPart(
            subStatement, new JoinCondition(JoinType.MarkJoin, filter, markColumn, isAntiJoin));
    filterData.addSubQueryFromPart(subQueryPart);
    return filterData;
  }

  private FilterData parseQuantifierComparisonFilter(
      PredicateWithSubqueryContext ctx, UnarySelectStatement statement, Pos pos) {
    SelectStatement subStatement = buildSubStatement(ctx, statement, 0, 1);
    // 计算子查询的自由变量
    subStatement.initFreeVariables();
    String markColumn = MARK_PREFIX + markJoinCount;
    markJoinCount += 1;
    FilterData filterData = new FilterData(new ValueFilter(markColumn, Op.E, new Value(true)));

    Filter filter;
    Op op = Op.str2Op(ctx.comparisonOperator().getText().trim().toLowerCase());
    String subQueryPath = getSubQueryColumn(subStatement, statement);
    if (ctx.constant() != null) {
      Value value = new Value(parseValue(ctx.constant()));
      if (ctx.quantifier().all() != null) {
        op = subQueryPath.contains("*") ? Op.getDeMorganOpposite(op) : Op.getOpposite(op);
      }
      filter = new ValueFilter(subQueryPath, op, value);
    } else if (ctx.path() != null) {
      String pathA = parseColumn(ctx.path(), statement, pos);
      if (ctx.quantifier().all() != null) {
        op = Op.getOpposite(op);
      }
      filter = new PathFilter(pathA, op, subQueryPath);
      filterData.addPaths(transformPath(pathA, statement));
    } else {
      assert ctx.expression() != null;
      Expression expr = parseExpression(ctx.expression(), statement, pos).get(0);
      if (ctx.quantifier().all() != null) {
        op = Op.getOpposite(op);
      }
      filter =
          pos == Pos.HavingClause
              ? new PathFilter(expr.getColumnName(), op, subQueryPath)
              : new ExprFilter(expr, op, new BaseExpression(subQueryPath));
      filterData.addPaths(getPathsFromExpression(expr, statement));
    }

    boolean isAntiJoin = ctx.quantifier().all() != null;
    SubQueryFromPart subQueryPart =
        new SubQueryFromPart(
            subStatement, new JoinCondition(JoinType.MarkJoin, filter, markColumn, isAntiJoin));
    filterData.addSubQueryFromPart(subQueryPart);
    return filterData;
  }

  private FilterData parseScalarSubQueryComparisonFilter(
      PredicateWithSubqueryContext ctx, UnarySelectStatement statement, Pos pos) {
    SelectStatement subStatement = buildSubStatement(ctx, statement, 0, 1);
    // 计算子查询的自由变量
    subStatement.initFreeVariables();

    String subQueryPath = getSubQueryColumn(subStatement, statement);

    Filter filter = new BoolFilter(true);

    SubQueryFromPart subQueryPart =
        new SubQueryFromPart(subStatement, new JoinCondition(JoinType.SingleJoin, filter));

    FilterData filterData = new FilterData();
    filterData.addSubQueryFromPart(subQueryPart);

    Op op = Op.str2Op(ctx.comparisonOperator().getText().trim().toLowerCase());
    if (ctx.children.get(0) instanceof SubqueryContext) {
      op = Op.getDirectionOpposite(op);
    }

    if (ctx.constant() != null) {
      Value value = new Value(parseValue(ctx.constant()));
      filterData.setFilter(new ValueFilter(subQueryPath, op, value));
    } else if (ctx.path() != null) {
      String pathA = parseColumn(ctx.path(), statement, pos);
      filterData.setFilter(new PathFilter(pathA, op, subQueryPath));
      filterData.addPaths(transformPath(pathA, statement));
    } else {
      assert ctx.expression() != null;
      Expression expr = parseExpression(ctx.expression(), statement, pos).get(0);
      if (pos == Pos.HavingClause) {
        filterData.setFilter(new PathFilter(expr.getColumnName(), op, subQueryPath));
      } else {
        filterData.setFilter(new ExprFilter(expr, op, new BaseExpression(subQueryPath)));
      }
      filterData.addPaths(getPathsFromExpression(expr, statement));
    }

    return filterData;
  }

  private FilterData parseTwoScalarSubQueryComparisonFilter(
      PredicateWithSubqueryContext ctx, UnarySelectStatement statement) {
    List<String> paths = new ArrayList<>();
    FilterData filterData = new FilterData();
    for (int i = 0; i < 2; i++) {
      SelectStatement subStatement = buildSubStatement(ctx, statement, i, 1);
      // 计算子查询的自由变量
      subStatement.initFreeVariables();
      paths.add(getSubQueryColumn(subStatement, statement));

      Filter filter = new BoolFilter(true);

      SubQueryFromPart subQueryPart =
          new SubQueryFromPart(subStatement, new JoinCondition(JoinType.SingleJoin, filter));
      filterData.addSubQueryFromPart(subQueryPart);
    }

    Op op = Op.str2Op(ctx.comparisonOperator().getText().trim().toLowerCase());

    filterData.setFilter(new PathFilter(paths.get(0), op, paths.get(1)));
    return filterData;
  }

  /** Parse a subquery of a condition or of a selected expression. */
  private SelectStatement parseSubQuery(
      SqlParser.SubqueryContext ctx, UnarySelectStatement statement, String clause) {
    SelectStatement subStatement =
        parseQueryClause(ctx.queryClause(), statement.getCteList(), true);
    if (ctx.orderByClause() != null && ctx.limitClause() != null) {
      parseOrderByClause(ctx.orderByClause(), subStatement);
      parseLimitClause(ctx.limitClause(), subStatement);
    } else if (ctx.orderByClause() != null || ctx.limitClause() != null) {
      throw new SQLParserException(
          String.format(
              "order by and limit should be used at the same time in %s subquery", clause));
    }
    return subStatement;
  }

  /**
   * 根据PredicateWithSubqueryContext构建subStatement
   *
   * @param ctx 子查询的上下文
   * @param statement 外层的statement
   * @param index 子查询的索引
   * @param expressionSize 外层表达式的大小，用于判断子查询的列数是否正确（-1表示不判断）
   * @return 构造好的子查询SelectStatement
   */
  private SelectStatement buildSubStatement(
      PredicateWithSubqueryContext ctx,
      UnarySelectStatement statement,
      int index,
      int expressionSize) {
    SelectStatement subStatement = parseSubQuery(ctx.subquery(index), statement, "where");
    if (expressionSize >= 0 && subStatement.getExpressions().size() != expressionSize) {
      throw new SQLParserException(
          "The number of columns in sub-query doesn't equal to outer row.");
    }
    convertKeys(subStatement, expressionSize < 0);
    return subStatement;
  }

  /** The name of the column that the subquery of a condition returns. */
  private String getSubQueryColumn(SelectStatement subStatement, UnarySelectStatement statement) {
    Expression expression = subStatement.getExpressions().get(0);
    if (subStatement.getSelectType() == SelectStatement.SelectStatementType.UNARY) {
      renameIfUsed(expression, statement);
    }
    return expression.hasAlias() ? expression.getAlias() : expression.getColumnName();
  }

  /** Rename a column of a subquery if the query around it has a column of the same name. */
  private void renameIfUsed(Expression expression, UnarySelectStatement statement) {
    String column = expression.hasAlias() ? expression.getAlias() : expression.getColumnName();
    if (!StringUtils.isPattern(column)
        && !KeyClause.isInternal(column)
        && (!statement.isFreeVariable(column)
            || statement.getTargetTypeFuncExprList(MappingType.SetMapping).stream()
                .anyMatch(function -> column.equals(function.getColumnName())))) {
      rename(expression);
    }
  }

  private void rename(Expression expression) {
    expression.setAlias(MarkJoin.RENAMED_PREFIX + renamedColumnCount++);
  }

  private String parseParamWithEscaped(String text) {
    // 使用统一的字符串转义处理（遵循 MySQL/SQL 标准）
    return unescapeStringLiteral(text);
  }

  private Map<String, String> parseStorageEngineOptions(
      List<SqlParser.StorageEngineOptionContext> optionCtxList) {
    Map<String, String> map = new HashMap<>();
    if (optionCtxList == null || optionCtxList.isEmpty()) {
      return map;
    }
    for (SqlParser.StorageEngineOptionContext opt : optionCtxList) {
      // key 是 storageEngineOptionKey (ID (DOT ID)*)，仅纯标识符，如 dummy.struct
      if (opt.key == null) {
        throw new SQLParserException("Storage engine option key cannot be null");
      }
      String key = parseStorageEngineOptionKey(opt.key);

      String raw = opt.value.getText(); // 例如 'root' 或 "root"

      // 使用统一的字符串转义处理（遵循 MySQL/SQL 标准）
      String value = unescapeStringLiteral(raw);
      map.put(key, value);
    }
    return map;
  }

  /**
   * Parse storage engine option key.
   *
   * <p>Grammar: (ID | keyWords) (DOT (ID | keyWords))* So we can safely take the raw text (it's a
   * dot-joined sequence of plain identifiers/keywords without quotes), e.g. "username", "password",
   * "schema.prefix".
   */
  private String parseStorageEngineOptionKey(SqlParser.StorageEngineOptionKeyContext ctx) {
    return ctx.getText();
  }

  private void parseInsertValuesSpec(InsertValuesSpecContext ctx, InsertStatement insertStatement) {
    List<InsertMultiValueContext> insertMultiValues = ctx.insertMultiValue();

    int size = insertMultiValues.size();
    if (size == 0) {
      throw new SQLParserException("INSERT VALUES requires at least one row.");
    }
    int vSize = insertMultiValues.get(0).constant().size();
    Long[] times = new Long[size];
    Object[][] values = new Object[vSize][size];
    DataType[] types = new DataType[vSize];

    for (int i = 0; i < insertMultiValues.size(); i++) {
      List<ConstantContext> constants = insertMultiValues.get(i).constant();
      // the values that a row lacks compared with the first one are null
      if (constants.size() > vSize) {
        throw new SQLParserException("Insert path size and value size must be equal.");
      }
      TimeValueContext key = insertMultiValues.get(i).timeValue();
      times[i] = parseTime(key);
      if (!InsertStatement.isWritableKey(times[i])) {
        throw new SQLParserException("Insert key outside the writable range: " + key.getText());
      }
      for (int j = 0; j < constants.size(); j++) {
        values[j][i] = parseValue(constants.get(j));
      }
    }

    // tricky implements, values may be NaN or Null
    int count = 0;
    for (int i = 0; i < insertMultiValues.size(); i++) {
      if (count == types.length) {
        break;
      }
      List<ConstantContext> constants = insertMultiValues.get(i).constant();
      for (int j = 0; j < constants.size(); j++) {
        ConstantContext cons = constants.get(j);
        if (cons.NULL() == null && cons.NaN() == null && types[j] == null) {
          types[j] = parseType(cons);
          if (types[j] != null) {
            count++;
          }
        }
      }
    }

    insertStatement.setKeys(new ArrayList<>(Arrays.asList(times)));
    insertStatement.setValues(values);
    insertStatement.setTypes(new ArrayList<>(Arrays.asList(types)));
  }

  public Object parseValue(ConstantContext ctx) {
    if (ctx.booleanClause() != null) {
      return Boolean.parseBoolean(ctx.booleanClause().getText());
    } else if (ctx.dateExpression() != null) {
      return parseDateExpression(ctx.dateExpression());
    } else if (ctx.stringLiteral() != null) {
      // Use unified string literal unescape (following MySQL/SQL standard)
      // Attention!! DataType in thrift interface only! support! binary!
      String str = unescapeStringLiteral(ctx.stringLiteral().getText());
      return str.getBytes();
    } else if (ctx.realLiteral() != null) {
      // maybe contains minus, see Sql.g4 for more details.
      return Double.parseDouble(ctx.getText());
    } else if (ctx.INT() != null) {
      // INT() may NOT IN [-2147483648, 2147483647], see Sql.g4 for more details.
      return parseLongLiteral(ctx.getText());
    } else {
      return null;
    }
  }

  private DataType parseType(ConstantContext ctx) {
    if (ctx.booleanClause() != null) {
      return DataType.BOOLEAN;
    } else if (ctx.dateExpression() != null) {
      // data expression will be auto transform to Long.
      return DataType.LONG;
    } else if (ctx.stringLiteral() != null) {
      return DataType.BINARY;
    } else if (ctx.realLiteral() != null) {
      return DataType.DOUBLE;
    } else if (ctx.INT() != null) {
      // INT() may NOT IN [-2147483648, 2147483647], see Sql.g4 for more details.
      return DataType.LONG;
    } else {
      return null;
    }
  }

  private long parseTime(TimeValueContext time) {
    long timeInNs;
    if (time.INT() != null) {
      timeInNs = parseLongLiteral(time.getText());
    } else if (time.dateExpression() != null) {
      timeInNs = parseDateExpression(time.dateExpression());
    } else if (time.dateFormat() != null) {
      timeInNs = parseTimeFormat(time.dateFormat());
    } else if (time.getText().equalsIgnoreCase(SQLConstant.INF)) {
      timeInNs = Long.MAX_VALUE;
    } else {
      timeInNs = Long.MIN_VALUE;
    }
    return timeInNs;
  }

  private long parseDateExpression(DateExpressionContext ctx) {
    long time = parseTimeFormat(ctx.dateFormat());
    try {
      for (int i = 1; i < ctx.getChildCount(); i += 2) {
        boolean subtract = !SQLConstant.PLUS.equals(ctx.getChild(i).getText());
        time = TimeUtils.applyTimeOffset(time, ctx.getChild(i + 1).getText(), subtract);
      }
      return time;
    } catch (IllegalArgumentException | ArithmeticException | DateTimeException e) {
      throw new SQLParserException("Invalid or out-of-range time expression: " + ctx.getText());
    }
  }

  private long parseTimeFormat(DateFormatContext ctx) throws SQLParserException {
    try {
      if (ctx.NOW() != null) {
        return TimeUtils.toEpochNanos(statementTime);
      }
      if (ctx.TIME_WITH_UNIT() != null) {
        return TimeUtils.convertTimeWithUnitStrToLong(0, ctx.getText());
      }
      return TimeUtils.convertDatetimeStrToLong(ctx.getText());
    } catch (IllegalArgumentException | ArithmeticException | DateTimeException e) {
      throw new SQLParserException("Invalid or out-of-range timestamp: " + ctx.getText());
    }
  }

  private Map<String, String> parseTagList(TagListContext ctx) {
    Map<String, String> tags = new HashMap<>();
    for (TagEquationContext tagCtx : ctx.tagEquation()) {
      String tagKey = parseTagKey(tagCtx.tagKey());
      String tagValue = parseTagValue(tagCtx.tagValue());
      tags.put(tagKey, tagValue);
    }
    return tags;
  }

  /** 如果FROM子句只有一个部分且FROM一个前缀，则path只用写出后缀，在此补全。子查询的filter还可以引用外层查询的列，因此只补全不属于任何一层查询的path */
  private String getFullPath(String path, UnarySelectStatement statement, Pos pos) {
    boolean isSuffix;
    if (statement.isFromSinglePath()) {
      isSuffix =
          !filterPosSet.contains(pos) || !statement.isSubQuery() || isUnknown(path, statement);
    } else {
      isSuffix =
          !statement.hasJoinParts()
              && !statement.getFromParts().isEmpty()
              && statement.getFromPart(0).hasAlias()
              && !path.contains(SQLConstant.DOT)
              && !path.contains("*")
              && isUnknown(path, statement);
    }
    if (isSuffix) {
      return statement.getFromPart(0).getPrefix() + SQLConstant.DOT + path;
    }
    if (statement.hasJoinParts()) {
      if (pos == Pos.HavingClause) {
        for (Expression expression : statement.getExpressions()) {
          if (expression.hasAlias() && path.equals(expression.getAlias())) {
            return expression.getColumnName();
          }
        }
      }
      // A detail sort can still read the pre-merge value. A result sort
      // (including a grouped or DISTINCT query) sees only the output columns.
      boolean detailOrder =
          pos == Pos.OrderByClause
              && !statement.hasGroupBy()
              && !statement.isDistinct()
              && !statement.hasDownsample()
              && statement.getQueryType() != UnarySelectStatement.QueryType.AggregateQuery;
      if ((filterPosSet.contains(pos) || detailOrder)
          && !StringUtils.isPattern(path)
          && needsJoinSourceValue(statement, path)) {
        return JoinLogicalSchema.originalPath(path);
      }
    }
    List<String> aliases = findAliases(path, statement);
    if (aliases.size() > 1) {
      throw new SQLParserException(Header.ambiguousColumnMessage(path));
    }
    return aliases.isEmpty() ? path : aliases.get(0);
  }

  // During ON parsing only earlier joins have been added to the FROM list.
  // NATURAL determines the common columns once both input headers are known.
  private static boolean needsJoinSourceValue(UnarySelectStatement statement, String path) {
    for (int source = 0; source < statement.getFromParts().size(); source++) {
      String prefix = statement.getFromPart(source).getPrefix();
      if (prefix == null || !path.startsWith(prefix + ".")) {
        continue;
      }
      String relative = path.substring(prefix.length() + 1);
      for (int i = Math.max(1, source); i < statement.getFromParts().size(); i++) {
        JoinCondition join = statement.getFromPart(i).getJoinCondition();
        if (JoinType.isNaturalJoin(join.getJoinType())
            || join.getJoinColumns().contains(relative)) {
          return true;
        }
      }
    }
    return false;
  }

  private boolean isUnknown(String path, UnarySelectStatement statement) {
    return statement.isFreeVariable(path)
        && scopes.stream().allMatch(scope -> scope.isFreeVariable(path))
        && findAliases(path, statement).isEmpty();
  }

  /**
   * A subquery without a name shows the alias s of a column of n as s or n.s, and both names can be
   * used. The nearest query that has the path as a column or an alias decides what it means.
   *
   * @return the names of the columns with this alias, empty if the path is none
   */
  private List<String> findAliases(String path, UnarySelectStatement statement) {
    List<UnarySelectStatement> queries = new ArrayList<>();
    queries.add(statement);
    queries.addAll(scopes);
    if (StringUtils.isPattern(path)
        || queries.stream()
            .flatMap(query -> query.getFromParts().stream())
            .noneMatch(part -> part instanceof SubQueryFromPart && !part.hasAlias())) {
      return Collections.emptyList();
    }
    for (UnarySelectStatement query : queries) {
      List<FromPart> sources = new ArrayList<>(query.getFromParts());
      if (joinedSources.containsKey(query)) {
        sources.add(joinedSources.get(query));
      }
      List<String> aliases = UnnamedColumns.find(path, sources);
      if (!aliases.isEmpty() || !query.isFreeVariable(path)) {
        return aliases;
      }
    }
    return Collections.emptyList();
  }

  private List<String> getPathsFromPredicate(
      UnarySelectStatement statement, PathContext... pathContexts) {
    List<String> paths = new ArrayList<>();
    for (PathContext pathContext : pathContexts) {
      if (!KeyNames.isKey(pathContext)) {
        String path = parsePath(pathContext);
        paths.addAll(transformPath(getFullPath(path, statement, Pos.WhereClause), statement));
      }
    }
    return paths;
  }

  private List<String> getPathsFromExpression(Expression expr, UnarySelectStatement statement) {
    List<String> paths = new ArrayList<>();
    List<BaseExpression> baseExpressions =
        ExpressionUtils.getBaseExpressionList(Collections.singletonList(expr), false);
    for (BaseExpression baseExpression : baseExpressions) {
      String path = baseExpression.getPathName();
      paths.addAll(transformPath(path, statement));
    }
    return paths;
  }

  private List<String> transformPath(String path, UnarySelectStatement statement) {
    if (KeyClause.isInternal(path)) {
      return Collections.emptyList();
    }
    String originPath = getOriginPath(path, statement);
    if (originPath != null) {
      return Collections.singletonList(originPath);
    } else {
      return Collections.emptyList();
    }
  }

  private String getOriginPath(String path, UnarySelectStatement statement) {
    if (storedColumns != null
        && !KeyClause.isInternal(path)
        && !path.startsWith(MARK_PREFIX)
        && !requireColumn(path, statement)
        && scopes.stream().noneMatch(scope -> requireColumn(path, scope))) {
      throw new SQLParserException(String.format("Column '%s' does not exist.", path));
    }
    return statement.getOriginPath(path);
  }

  /** Find the stored columns behind a column of the sources, false if they do not have it. */
  private boolean requireColumn(String path, UnarySelectStatement statement) {
    for (FromPart part : statement.getFromParts()) {
      if (part.getPatterns().stream()
          .noneMatch(pattern -> StringUtils.match(path, pattern) || path.contains("*"))) {
        continue;
      }
      if (part.getType() != FromPartType.SubQuery) {
        getStoredColumns(statement).add(statement.getOriginPath(path));
        return true;
      }
      UnarySelectStatement subQuery =
          ((SubQueryFromPart) part).getSubQuery().getFirstUnarySelectStatement();
      for (String name : PathUtils.recoverRenamedPattern(part.getAliasList(), path)) {
        if (name.contains("*") || selects(subQuery, name) || requireColumn(name, subQuery)) {
          return true;
        }
      }
    }
    return false;
  }

  private static boolean selects(UnarySelectStatement statement, String name) {
    return statement.getExpressions().stream()
        .anyMatch(e -> name.equals(e.hasAlias() ? e.getAlias() : e.getColumnName()));
  }

  private Set<String> getStoredColumns(UnarySelectStatement statement) {
    return storedColumns.computeIfAbsent(statement, key -> new LinkedHashSet<>());
  }

  private static class FilterData {
    private Filter filter;
    private final List<String> pathList;

    private final List<SubQueryFromPart> subQueryFromPartList;

    public FilterData() {
      this.filter = null;
      this.pathList = new ArrayList<>();
      this.subQueryFromPartList = new ArrayList<>();
    }

    public FilterData(Filter filter) {
      this.filter = filter;
      this.pathList = new ArrayList<>();
      this.subQueryFromPartList = new ArrayList<>();
    }

    public FilterData(List<FilterData> filterDataList, FilterType filterType) {
      this.pathList = new ArrayList<>();
      this.subQueryFromPartList = new ArrayList<>();
      addAll(filterDataList, filterType);
    }

    public void addAll(List<FilterData> filterDataList, FilterType filterType) {
      List<Filter> filterList =
          filterDataList.stream().map(FilterData::getFilter).collect(Collectors.toList());
      for (FilterData filterData : filterDataList) {
        this.pathList.addAll(filterData.getPathList());
        this.subQueryFromPartList.addAll(filterData.getSubQueryFromPartList());
      }

      if (filterType == FilterType.And) {
        this.filter = new AndFilter(filterList);
      } else if (filterType == FilterType.Or) {
        this.filter = new OrFilter(filterList);
      } else {
        throw new SQLParserException("Filter must be combined by And or Or.");
      }
    }

    public void setFilter(Filter filter) {
      this.filter = filter;
    }

    public void addPath(String path) {
      this.pathList.add(path);
    }

    public void addPaths(List<String> path) {
      this.pathList.addAll(path);
    }

    public void addSubQueryFromPart(SubQueryFromPart subQueryFromPart) {
      this.subQueryFromPartList.add(subQueryFromPart);
    }

    public Filter getFilter() {
      return filter;
    }

    public List<String> getPathList() {
      return pathList;
    }

    public List<SubQueryFromPart> getSubQueryFromPartList() {
      return subQueryFromPartList;
    }
  }

  private enum Pos {
    SelectClause,
    FromClause,
    WhereClause,
    GroupByClause,
    HavingClause,
    OrderByClause,
  }

  // 关联子查询里，仅FROM子句和WHERE子句可以使用来自外查询的变量
  private static final Set<Pos> filterPosSet =
      new HashSet<>(Arrays.asList(Pos.FromClause, Pos.WhereClause));
}
