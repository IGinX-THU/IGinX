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
import static cn.edu.tsinghua.iginx.sql.statement.select.SelectStatement.keyCount;
import static cn.edu.tsinghua.iginx.sql.statement.select.SelectStatement.markJoinCount;
import static cn.edu.tsinghua.iginx.sql.statement.select.SelectStatement.sequenceCount;
import static cn.edu.tsinghua.iginx.sql.utils.StringEscapeUtil.unescapeStringLiteral;

import cn.edu.tsinghua.iginx.engine.key.KeyQuery;
import cn.edu.tsinghua.iginx.engine.logical.utils.LogicalFilterUtils;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.ExprUtils;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.FilterUtils;
import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.data.Value;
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
import cn.edu.tsinghua.iginx.sql.key.KeyBinding;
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
import cn.edu.tsinghua.iginx.sql.utils.ExpressionUtils;
import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.utils.Pair;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import cn.edu.tsinghua.iginx.utils.TimeUtils;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

public class IginXSqlVisitor extends SqlBaseVisitor<Statement> {
  private final Instant statementTime = Instant.now();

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
      boolean bound =
          KeyBinding.requiresBinding(valuesSpecContext)
              || valuesSpecContext.orderByClause() != null
              || valuesSpecContext.limitClause() != null;
      List<CommonTableExpression> cteList = new ArrayList<>();
      if (!bound && ctx.insertValuesSpec().cteClause() != null) {
        parseCteClause(ctx.insertValuesSpec().cteClause(), cteList);
      }
      SelectStatement selectStatement =
          bound
              ? KeyQuery.compile(valuesSpecContext)
              : parseQueryClause(ctx.insertValuesSpec().queryClause(), cteList, false);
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
    boolean bound = KeyBinding.requiresBinding(ctx);
    List<CommonTableExpression> cteList = new ArrayList<>();
    if (!bound && ctx.cteClause() != null) {
      parseCteClause(ctx.cteClause(), cteList);
    }

    SelectStatement selectStatement =
        bound ? KeyQuery.compile(ctx) : parseQueryClause(ctx.queryClause(), cteList, false);
    if (ctx.EXPLAIN() != null) {
      if (ctx.PHYSICAL() != null) {
        selectStatement.setNeedPhysicalExplain(true);
      } else {
        selectStatement.setNeedLogicalExplain(true);
      }
    }
    if (!bound && ctx.orderByClause() != null) {
      parseOrderByClause(ctx.orderByClause(), selectStatement);
    }
    if (!bound && ctx.limitClause() != null) {
      parseLimitClause(ctx.limitClause(), selectStatement);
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

  private void parseCteClause(CteClauseContext ctx, List<CommonTableExpression> cteList) {
    for (CommonTableExprContext cteCtx : ctx.commonTableExpr()) {
      String name = parseIdentifier(cteCtx.cteName().identifier());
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
          columns.add(parseIdentifier(columnCtx.identifier()));
        }
        if (columns.size() != statement.getExpressions().size()) {
          throw new SQLParserException(
              String.format(
                  "CTE %s's renamed columns' size is %s, while selected expressions' size is %s",
                  name, columns.size(), statement.getExpressions().size()));
        }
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
      return selectStatement;
    } else if (ctx.leftQuery != null && ctx.rightQuery != null) {
      SelectStatement leftSelectStatement = parseQueryClause(ctx.leftQuery, cteList, isSubQuery);
      SelectStatement rightSelectStatement = parseQueryClause(ctx.rightQuery, cteList, isSubQuery);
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
      parseSelect(ctx.select(), selectStatement);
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
    // parse select paths
    if (ctx.selectClause() != null) {
      parseSelectPaths(ctx.selectClause(), selectStatement);
    }
    // parse where clause
    if (ctx.whereClause() != null) {
      FilterData filterData = parseOrExpression(ctx.whereClause().orExpression(), selectStatement);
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

    // Step 2. decide the query type according to the information.
    selectStatement.checkQueryType();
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

  public ShowColumnsStatement parseShowColumnsOptions(ShowColumnsOptionsContext ctx) {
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
    // parse first FromPart
    fromParts.add(parseTableReference(ctx.tableReference(), selectStatement.getCteList()));
    // parse joined FromPart
    if (ctx.joinPart() != null && !ctx.joinPart().isEmpty()) {
      selectStatement.setHasJoinParts(true);
      boolean alignedByKey = CommaSources.alignedByKey((SelectContext) ctx.getParent());
      for (JoinPartContext joinPartContext : ctx.joinPart()) {
        FromPart joinPart =
            parseTableReference(joinPartContext.tableReference(), selectStatement.getCteList());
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
        Filter filter = null;
        if (joinPartContext.orExpression() != null) {
          filter =
              parseOrExpression(joinPartContext.orExpression(), selectStatement, Pos.FromClause)
                  .getFilter();
        }
        List<String> columns = new ArrayList<>();
        if (joinPartContext.colList() != null && !joinPartContext.colList().isEmpty()) {
          joinPartContext
              .colList()
              .path()
              .forEach(pathContext -> columns.add(parsePath(pathContext)));
        }
        boolean isJoinByKey = joinPartContext.KEY() != null;
        joinPart.setJoinCondition(new JoinCondition(joinType, filter, columns, isJoinByKey));
        fromParts.add(joinPart);
      }
    }
    checkShowColumnsRename(fromParts);
    selectStatement.setFromParts(fromParts);

    List<String> paths = new ArrayList<>();
    for (FromPart fromPart : fromParts) {
      JoinCondition joinCondition = fromPart.getJoinCondition();
      if (joinCondition != null && joinCondition.getFilter() != null) {
        Filter filter = joinCondition.getFilter();
        List<String> filterPaths = FilterUtils.getAllPathsFromFilter(filter);
        filterPaths.forEach(path -> paths.addAll(transformPath(path, selectStatement)));
      }
    }
    paths.forEach(selectStatement::addFromPath);
  }

  private FromPart parseTableReference(
      TableReferenceContext ctx, List<CommonTableExpression> cteList) {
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
          : new SubQueryFromPart(subStatement);
    } else {
      ShowColumnsStatement statement = parseShowColumnsOptions(ctx.showColumnsOptions());
      return ctx.asClause() != null
          ? new ShowColumnsFromPart(statement, parseIdentifier(ctx.asClause().identifier()))
          : new ShowColumnsFromPart(statement);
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

  public static boolean hasKeyReplacement(SelectClauseContext ctx) {
    boolean found = false;
    for (SelectSublistContext item : ctx.selectSublist()) {
      if (item.asKeyClause() == null) {
        continue;
      }
      if (found) {
        throw new SQLParserException("Only one 'AS KEY' can be used in each select at most.");
      }
      found = true;
    }
    return found;
  }

  private void parseSelectPaths(SelectClauseContext ctx, UnarySelectStatement selectStatement) {
    if (ctx.VALUE2META() != null) {
      parseSelectPathsWithValue2Meta(ctx, selectStatement);
      return;
    }

    if (ctx.DISTINCT() != null) {
      selectStatement.setDistinct(true);
    }

    hasKeyReplacement(ctx);
    for (SelectSublistContext select : ctx.selectSublist()) {
      List<Expression> ret;
      if (select.expression() != null) {
        ret = parseExpression(select.expression(), selectStatement);
        if (select.asClause() == null && select.expression().getText().equals("*")) {
          ret = listBySource(ret, selectStatement);
        }
        if (select.expression().subquery() != null
            && (select.asClause() != null || select.asKeyClause() != null)) {
          throw new SQLParserException("Select Subquery doesn't support AS clause.");
        }
      } else if (select.sequence() != null) {
        ret = parseSequence(select.sequence());
      } else if (select.KEY() != null) {
        String keyName = KeyExpression.KEY_PREFIX + keyCount;
        keyCount++;
        ret = Collections.singletonList(new KeyExpression(keyName));
      } else {
        throw new SQLParserException("Unknown selected item: " + select.getText());
      }
      if (ret.size() == 1) {
        if (select.asClause() != null) {
          ret.get(0).setAlias(parseIdentifier(select.asClause().identifier()));
        } else if (select.asKeyClause() != null) {
          ret.get(0).setAlias(Constants.KEY);
        }
      }
      ret.forEach(selectStatement::addSelectClauseExpression);
    }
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
            .distinct()
            .collect(Collectors.toList());
    for (String pattern : patterns) {
      // Unnamed subqueries may overlap. Never list a column twice.
      if (patterns.stream().filter(other -> StringUtils.match(pattern, other)).count() > 1) {
        return all;
      }
    }
    return patterns.stream().map(BaseExpression::new).collect(Collectors.toList());
  }

  /** The columns of a source as the outer query names them, "*" if only execution knows them. */
  private static List<String> getOutputPatterns(FromPart part) {
    SelectStatement query = null;
    if (part instanceof SubQueryFromPart) {
      query = ((SubQueryFromPart) part).getSubQuery();
    } else if (part instanceof CteFromPart) {
      query = ((CteFromPart) part).getCte().getStatement();
    }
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
        : patterns;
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
    if (ctx.inBracketExpr != null) {
      List<Expression> expressions = parseExpression(ctx.inBracketExpr, selectStatement, pos);
      for (Expression expression : expressions) {
        ret.add(new BracketExpression(expression));
      }
    } else if (ctx.expr != null) {
      List<Expression> expressions = parseExpression(ctx.expr, selectStatement, pos);
      Operator operator = parseOperator(ctx);
      for (Expression expression : expressions) {
        ret.add(new UnaryExpression(operator, expression));
      }
    } else if (ctx.leftExpr != null && ctx.rightExpr != null) {
      List<Expression> leftExpressions = parseExpression(ctx.leftExpr, selectStatement, pos);
      List<Expression> rightExpressions = parseExpression(ctx.rightExpr, selectStatement, pos);
      Operator operator = parseOperator(ctx);
      for (Expression leftExpression : leftExpressions) {
        for (Expression rightExpression : rightExpressions) {
          ret.add(new BinaryExpression(leftExpression, rightExpression, operator));
        }
      }
    } else if (ctx.subquery() != null) {
      SelectStatement subStatement =
          parseQueryClause(ctx.subquery().queryClause(), selectStatement.getCteList(), true);
      if (ctx.subquery().orderByClause() != null) {
        throw new SQLParserException("Not supported for order by used in select subquery.");
      }
      if (ctx.subquery().limitClause() != null) {
        throw new SQLParserException("Not supported for limit used in select subquery.");
      }
      if (subStatement.getSelectType() != SelectStatement.SelectStatementType.UNARY) {
        throw new SQLParserException("Not supported for set operator used in select subquery.");
      }
      UnarySelectStatement subUnaryStatement = (UnarySelectStatement) subStatement;
      // 计算子查询的自由变量
      subUnaryStatement.initFreeVariables();

      Filter filter = new BoolFilter(true);

      selectStatement.addSelectSubQueryPart(
          new SubQueryFromPart(subUnaryStatement, new JoinCondition(JoinType.SingleJoin, filter)));
      subUnaryStatement
          .getExpressions()
          .forEach(
              expression -> {
                String selectedPath =
                    expression.hasAlias() ? expression.getAlias() : expression.getColumnName();
                BaseExpression baseExpression = new BaseExpression(selectedPath);
                ret.add(baseExpression);
              });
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
    for (ExpressionContext exprCtx : funcCtx.expression()) {
      columns.addAll(parseExpression(exprCtx, selectStatement, pos));
    }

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
    return new FuncExpression(funcName, columns, args, kwargs, isDistinct);
  }

  private Expression parseBaseExpression(
      ExpressionContext ctx, UnarySelectStatement selectStatement, Pos pos) {
    String selectedPath = parsePath(ctx.path());

    if (filterPosSet.contains(pos)) {
      // 如果查询语句不是一个子查询，FROM子句只有一个部分且FROM一个前缀，则filter中的path只用写出后缀
      if (selectStatement.isFromSinglePath() && !selectStatement.isSubQuery()) {
        FromPart fromPart = selectStatement.getFromPart(0);
        selectedPath = fromPart.getPrefix() + SQLConstant.DOT + selectedPath;
      }
      return new BaseExpression(selectedPath);
    }

    // 如果查询语句中FROM子句只有一个部分且FROM一个前缀，则path（可能会来自SELECT,GROUP BY,ORDER BY）只用写出后缀
    if (selectStatement.isFromSinglePath()) {
      FromPart fromPart = selectStatement.getFromPart(0);
      selectedPath = fromPart.getPrefix() + SQLConstant.DOT + selectedPath;
    }
    String originPath = selectStatement.getOriginPath(selectedPath);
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
      if (!filterData.getSubQueryFromPartList().isEmpty()) {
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
      selectStatement.setGroupByExpr(groupByExpr);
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
    if (ctx.path() != null) {
      String path = parsePath(ctx.path());
      if (path.contains("*")) {
        throw new SQLParserException(
            String.format("GROUP BY column '%s' has '*', which is not supported.", path));
      }

      String fullPath = path;
      // 如果查询语句的FROM子句只有一个部分且FROM一个前缀，则GROUP BY后的path只用写出后缀
      if (selectStatement.isFromSinglePath()) {
        fullPath = selectStatement.getFromPart(0).getPrefix() + SQLConstant.DOT + path;
      }

      Set<Expression> groupByExprSet = new HashSet<>();
      for (Expression selectExpr : selectStatement.getExpressions()) {
        if (selectExpr.getColumnName().equals(fullPath)) { // 直接匹配select表达式
          groupByExprSet.add(selectExpr);
          continue;
        }
        if (selectExpr.getAlias().equals(path)) { // 根据别名匹配select表达式
          groupByExprSet.add(selectExpr);
        }
      }

      // 匹配到了多个select表达式
      if (groupByExprSet.size() > 1) {
        throw new SQLParserException(String.format("GROUP BY column '%s' is ambiguous.", path));
      }

      String originPath = selectStatement.getOriginPath(fullPath);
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
            String originPath = selectStatement.getOriginPath(baseExpression.getPathName());
            if (originPath != null) {
              selectStatement.addGroupByPath(originPath);
            }
          });
      return expr;
    }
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
      selectStatement.setOrderByExpr(new KeyExpression(SQLConstant.KEY));
      selectStatement.setAscending(ctx.DESC() == null);
    }
    if (ctx.orderItem() != null) {
      for (SqlParser.OrderItemContext itemCtx : ctx.orderItem()) {
        parseOrderItem(itemCtx, selectStatement);
      }
    }
  }

  private void parseOrderItem(OrderItemContext ctx, SelectStatement selectStatement) {
    UnarySelectStatement statement = selectStatement.getFirstUnarySelectStatement();
    if (ctx.path() != null) {
      String path = parsePath(ctx.path());

      Set<Expression> orderByExprSet = new HashSet<>();
      if (path.contains("*")) {
        throw new SQLParserException(
            String.format("ORDER BY column '%s' has '*', which is not supported.", path));
      }

      String fullPath = path;
      // 如果查询语句的FROM子句只有一个部分且FROM一个前缀，则ORDER BY后的path只用写出后缀
      if (statement.isFromSinglePath()) {
        fullPath = statement.getFromPart(0).getPrefix() + SQLConstant.DOT + path;
      }

      for (Expression selectExpr : selectStatement.getExpressions()) {
        if (StringUtils.match(fullPath, selectExpr.getColumnName())) { // 直接匹配select表达式
          orderByExprSet.add(new BaseExpression(fullPath));
          continue;
        }
        if (selectExpr.getAlias().equals(path)) { // 根据别名匹配select表达式
          orderByExprSet.add(selectExpr);
        }
      }

      // 匹配到了多个select表达式
      if (orderByExprSet.size() > 1) {
        throw new SQLParserException(String.format("ORDER BY column '%s' is ambiguous.", path));
      }

      String originPath = selectStatement.getOriginPath(path);
      if (originPath != null) {
        ((UnarySelectStatement) selectStatement).addOrderByPath(originPath);
      }

      // ORDER BY的表达式没有出现在SELECT子句中
      if (orderByExprSet.isEmpty()) {
        selectStatement.setOrderByExpr(new BaseExpression(fullPath));
      } else {
        selectStatement.setOrderByExpr(orderByExprSet.iterator().next());
      }
    } else {
      assert ctx.expression() != null;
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
            String originPath = selectStatement.getOriginPath(baseExpression.getPathName());
            if (originPath != null) {
              ((UnarySelectStatement) selectStatement).addOrderByPath(originPath);
            }
          });
    }

    selectStatement.setAscending(ctx.DESC() == null);
  }

  public long parseAggLen(AggLenContext ctx) {
    try {
      return ctx.TIME_WITH_UNIT() == null
          ? Integer.parseInt(ctx.INT().getText())
          : TimeUtils.convertTimeWithUnitStrToLong(0, ctx.TIME_WITH_UNIT().getText());
    } catch (IllegalArgumentException | ArithmeticException | DateTimeException e) {
      throw new SQLParserException("Invalid or out-of-range window length: " + ctx.getText());
    }
  }

  public Pair<Long, Long> parseTimeInterval(TimeIntervalContext interval) {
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

  public TagFilter parseWithClause(WithClauseContext ctx) {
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
    } else if (ctx.path().isEmpty()
        && ctx.predicateWithSubquery() == null
        && ctx.constant() != null) {
      return parseKeyFilter(ctx);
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
      } else if (ctx.expression().size() == 2) {
        return parseExprFilter(ctx, (UnarySelectStatement) statement, pos);
      } else if (ctx.path().size() == 1 && ctx.array() == null) {
        return parseValueFilter(ctx, (UnarySelectStatement) statement, pos);
      } else if (ctx.array() != null) {
        return parseInFilter(ctx, (UnarySelectStatement) statement, pos);
      } else if (ctx.path().size() == 2) {
        return parsePathFilter(ctx, (UnarySelectStatement) statement, pos);
      } else {
        throw new SQLParserException("Illegal predicate.");
      }
    }
  }

  private FilterData parseInFilter(PredicateContext ctx, UnarySelectStatement statement, Pos pos) {
    String path = parsePath(ctx.path().get(0));
    List<Value> values = new ArrayList<>();

    FromPart fromPart = getFromPartIfNeedPrefix(statement, pos);

    if (fromPart != null) {
      path = fromPart.getPrefix() + SQLConstant.DOT + path;
    }

    // deal with having filter with functions like having avg(a) > 3.
    // we need a instead of avg(a) to combine fragments' raw data.
    if (ctx.functionName() != null) {
      String funcName = ctx.functionName().getText();
      if (FunctionUtils.isSysFunc(funcName)) {
        funcName = funcName.toLowerCase();
      }
      path = funcName + "(" + path + ")";
    }

    for (ConstantContext constantContext : ctx.array().constant()) {
      values.add(new Value(parseValue(constantContext)));
    }
    SqlParser.InOperatorContext inOperatorContext = ctx.inOperator();

    FilterData filterData =
        new FilterData(
            new InFilter(path, InFilter.InOp.str2Op(inOperatorContext.getText()), values));
    filterData.addPaths(getPathsFromPredicate(ctx, statement));
    return filterData;
  }

  private FilterData parseKeyFilter(PredicateContext ctx) {
    Op op = Op.str2Op(ctx.comparisonOperator().getText());
    // deal with sub clause like 100 < key
    if (ctx.children.get(0) instanceof ConstantContext) {
      op = Op.getDirectionOpposite(op);
    }
    long time = (long) parseValue(ctx.constant());
    return new FilterData(new KeyFilter(op, time));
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
    String path = parsePath(ctx.path().get(0));

    FromPart fromPart = getFromPartIfNeedPrefix(statement, pos);
    if (fromPart != null) {
      path = fromPart.getPrefix() + SQLConstant.DOT + path;
    }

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
      if (ctx.children.get(0) instanceof ConstantContext) {
        op = Op.getDirectionOpposite(op);
      }
    }

    Value value;
    if (ctx.regex != null) {
      String regex = ctx.regex.getText();
      value = new Value(unescapeStringLiteral(regex));
    } else {
      value = new Value(parseValue(ctx.constant()));
    }

    FilterData filterData = new FilterData(new ValueFilter(path, op, value));
    filterData.addPaths(getPathsFromPredicate(ctx, statement));

    return filterData;
  }

  private FilterData parsePathFilter(
      PredicateContext ctx, UnarySelectStatement statement, Pos pos) {
    String pathA = parsePath(ctx.path().get(0));
    String pathB = parsePath(ctx.path().get(1));

    Op op = Op.str2Op(ctx.comparisonOperator().getText().trim().toLowerCase());

    FromPart fromPart = getFromPartIfNeedPrefix(statement, pos);
    if (fromPart != null) {
      pathA = fromPart.getPrefix() + SQLConstant.DOT + pathA;
      pathB = fromPart.getPrefix() + SQLConstant.DOT + pathB;
    }

    FilterData filterData = new FilterData(new PathFilter(pathA, op, pathB));
    filterData.addPaths(getPathsFromPredicate(ctx, statement));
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
    Expression subQueryExpr = subStatement.getExpressions().get(0);
    String subQueryPath =
        subQueryExpr.hasAlias() ? subQueryExpr.getAlias() : subQueryExpr.getColumnName();
    if (ctx.constant() != null) {
      Value value = new Value(parseValue(ctx.constant()));
      filter = new ValueFilter(subQueryPath, Op.E, value);
    } else if (ctx.path() != null) {
      String pathA = parsePath(ctx.path());
      if (statement.isFromSinglePath() && !statement.isSubQuery()) {
        pathA = statement.getFromPart(0).getPrefix() + SQLConstant.DOT + pathA;
      }
      filter = new PathFilter(pathA, Op.E, subQueryPath);
      subStatement.addFreeVariable(pathA);
      filterData.addPaths(transformPath(pathA, statement));
    } else {
      assert ctx.expression() != null;
      Expression expr = parseExpression(ctx.expression(), statement, Pos.WhereClause).get(0);
      filter =
          pos == Pos.HavingClause
              ? new PathFilter(expr.getColumnName(), Op.E, subQueryPath)
              : new ExprFilter(expr, Op.E, new BaseExpression(subQueryPath));
      subStatement.addFreeVariable(expr.getColumnName());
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
    Expression subQueryExpr = subStatement.getExpressions().get(0);
    String subQueryPath =
        subQueryExpr.hasAlias() ? subQueryExpr.getAlias() : subQueryExpr.getColumnName();
    if (ctx.constant() != null) {
      Value value = new Value(parseValue(ctx.constant()));
      if (ctx.quantifier().all() != null) {
        op = subQueryPath.contains("*") ? Op.getDeMorganOpposite(op) : Op.getOpposite(op);
      }
      filter = new ValueFilter(subQueryPath, op, value);
    } else if (ctx.path() != null) {
      String pathA = parsePath(ctx.path());
      if (statement.isFromSinglePath() && !statement.isSubQuery()) {
        pathA = statement.getFromPart(0).getPrefix() + SQLConstant.DOT + pathA;
      }
      if (ctx.quantifier().all() != null) {
        op = Op.getOpposite(op);
      }
      filter = new PathFilter(pathA, op, subQueryPath);
      subStatement.addFreeVariable(pathA);
      filterData.addPaths(transformPath(pathA, statement));
    } else {
      assert ctx.expression() != null;
      Expression expr = parseExpression(ctx.expression(), statement, Pos.WhereClause).get(0);
      if (ctx.quantifier().all() != null) {
        op = Op.getOpposite(op);
      }
      filter =
          pos == Pos.HavingClause
              ? new PathFilter(expr.getColumnName(), op, subQueryPath)
              : new ExprFilter(expr, op, new BaseExpression(subQueryPath));
      subStatement.addFreeVariable(expr.getColumnName());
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

    Filter filter = new BoolFilter(true);

    SubQueryFromPart subQueryPart =
        new SubQueryFromPart(subStatement, new JoinCondition(JoinType.SingleJoin, filter));

    FilterData filterData = new FilterData();
    filterData.addSubQueryFromPart(subQueryPart);

    Expression subQueryExpr = subStatement.getExpressions().get(0);
    String subQueryPath =
        subQueryExpr.hasAlias() ? subQueryExpr.getAlias() : subQueryExpr.getColumnName();
    Op op = Op.str2Op(ctx.comparisonOperator().getText().trim().toLowerCase());
    if (ctx.children.get(0) instanceof SubqueryContext) {
      op = Op.getDirectionOpposite(op);
    }

    if (ctx.constant() != null) {
      Value value = new Value(parseValue(ctx.constant()));
      filterData.setFilter(new ValueFilter(subQueryPath, op, value));
    } else if (ctx.path() != null) {
      String pathA = parsePath(ctx.path());
      if (statement.isFromSinglePath() && !statement.isSubQuery()) {
        pathA = statement.getFromPart(0).getPrefix() + SQLConstant.DOT + pathA;
      }
      filterData.setFilter(new PathFilter(pathA, op, subQueryPath));
      filterData.addPaths(transformPath(pathA, statement));
    } else {
      assert ctx.expression() != null;
      Expression expr = parseExpression(ctx.expression(), statement, Pos.WhereClause).get(0);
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
      Expression expression = subStatement.getExpressions().get(0);
      paths.add(expression.hasAlias() ? expression.getAlias() : expression.getColumnName());

      Filter filter = new BoolFilter(true);

      SubQueryFromPart subQueryPart =
          new SubQueryFromPart(subStatement, new JoinCondition(JoinType.SingleJoin, filter));
      filterData.addSubQueryFromPart(subQueryPart);
    }

    Op op = Op.str2Op(ctx.comparisonOperator().getText().trim().toLowerCase());

    filterData.setFilter(new PathFilter(paths.get(0), op, paths.get(1)));
    return filterData;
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
    SelectStatement subStatement =
        parseQueryClause(ctx.subquery().get(index).queryClause(), statement.getCteList(), true);

    if (ctx.subquery().get(0).orderByClause() != null
        && ctx.subquery().get(0).limitClause() != null) {
      parseOrderByClause(ctx.subquery().get(0).orderByClause(), subStatement);
      parseLimitClause(ctx.subquery().get(0).limitClause(), subStatement);
    } else if (ctx.subquery().get(0).orderByClause() != null
        ^ ctx.subquery().get(0).limitClause() != null) {
      throw new SQLParserException(
          "order by and limit should be used at the same time in where subquery");
    }
    if (expressionSize >= 0 && subStatement.getExpressions().size() != expressionSize) {
      throw new SQLParserException(
          "The number of columns in sub-query doesn't equal to outer row.");
    }
    return subStatement;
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
    int vSize = insertStatement.getPaths().size();
    Long[] times = new Long[size];
    Object[][] values = new Object[vSize][size];
    DataType[] types = new DataType[vSize];

    for (int i = 0; i < insertMultiValues.size(); i++) {
      List<ConstantContext> constants = insertMultiValues.get(i).constant();
      if (constants.size() != vSize) {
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

  private FromPart getFromPartIfNeedPrefix(UnarySelectStatement statement, Pos pos) {
    if (filterPosSet.contains(pos)) {
      // 如果查询不是一个子查询，FROM子句只有一个部分且FROM一个前缀，则filter中的path只用写出后缀
      if (statement.isFromSinglePath() && !statement.isSubQuery()) {
        return statement.getFromPart(0);
      }
    } else { // filter来自SELECT子句的场景：case-when
      // 如果FROM子句只有一个部分且FROM一个前缀，则path（可能会来自SELECT,GROUP BY,ORDER BY）只用写出后缀
      if (statement.isFromSinglePath()) {
        return statement.getFromPart(0);
      }
    }
    return null;
  }

  private List<String> getPathsFromPredicate(
      PredicateContext predicateContext, UnarySelectStatement statement) {
    List<String> paths = new ArrayList<>();
    for (int i = 0; i < 2 && i < predicateContext.path().size(); i++) {
      String path = parsePath(predicateContext.path().get(i));
      paths.addAll(transformPath(path, statement));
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
    // 如果查询语句不是一个子查询，FROM子句只有一个部分且FROM一个前缀，则WHERE条件中的path只用写出后缀
    if (statement.isFromSinglePath() && !statement.isSubQuery()) {
      path = statement.getFromPart(0).getPrefix() + SQLConstant.DOT + path;
    }
    String originPath = statement.getOriginPath(path);
    if (originPath != null) {
      return Collections.singletonList(originPath);
    } else {
      return Collections.emptyList();
    }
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
