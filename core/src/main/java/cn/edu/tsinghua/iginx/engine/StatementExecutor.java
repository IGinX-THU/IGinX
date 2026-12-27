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
package cn.edu.tsinghua.iginx.engine;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.CLEAR_DUMMY_DATA_CAUTION;
import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MAX_VAL;
import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MIN_VAL;
import static cn.edu.tsinghua.iginx.constant.GlobalConstant.NO_WRITABLE_FRAGMENT_CAUTION;

import cn.edu.tsinghua.iginx.auth.PathAuthorizer;
import cn.edu.tsinghua.iginx.auth.SessionManager;
import cn.edu.tsinghua.iginx.auth.StatementPermissions;
import cn.edu.tsinghua.iginx.auth.UploadRegistry;
import cn.edu.tsinghua.iginx.conf.Config;
import cn.edu.tsinghua.iginx.conf.ConfigDescriptor;
import cn.edu.tsinghua.iginx.engine.key.KeyQuery;
import cn.edu.tsinghua.iginx.engine.logical.constraint.ConstraintChecker;
import cn.edu.tsinghua.iginx.engine.logical.constraint.ConstraintCheckerManager;
import cn.edu.tsinghua.iginx.engine.logical.generator.*;
import cn.edu.tsinghua.iginx.engine.physical.PhysicalEngine;
import cn.edu.tsinghua.iginx.engine.physical.PhysicalEngineImpl;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream.EmptyRowStream;
import cn.edu.tsinghua.iginx.engine.physical.task.PhysicalTask;
import cn.edu.tsinghua.iginx.engine.physical.task.visitor.TaskInfoVisitor;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.Result;
import cn.edu.tsinghua.iginx.engine.shared.SqlControl;
import cn.edu.tsinghua.iginx.engine.shared.constraint.ConstraintManager;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Field;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Row;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.exception.StatementExecutionException;
import cn.edu.tsinghua.iginx.engine.shared.exception.UncheckedExecutionException;
import cn.edu.tsinghua.iginx.engine.shared.file.FileType;
import cn.edu.tsinghua.iginx.engine.shared.file.read.CsvInsertReader;
import cn.edu.tsinghua.iginx.engine.shared.file.read.ImportCsv;
import cn.edu.tsinghua.iginx.engine.shared.file.read.ImportFile;
import cn.edu.tsinghua.iginx.engine.shared.file.write.ExportByteStream;
import cn.edu.tsinghua.iginx.engine.shared.file.write.ExportCsv;
import cn.edu.tsinghua.iginx.engine.shared.file.write.ExportFile;
import cn.edu.tsinghua.iginx.engine.shared.operator.Operator;
import cn.edu.tsinghua.iginx.engine.shared.operator.tag.TagFilter;
import cn.edu.tsinghua.iginx.engine.shared.operator.visitor.OperatorInfoVisitor;
import cn.edu.tsinghua.iginx.engine.shared.processor.*;
import cn.edu.tsinghua.iginx.exception.StatusCode;
import cn.edu.tsinghua.iginx.metadata.DefaultMetaManager;
import cn.edu.tsinghua.iginx.metadata.IMetaManager;
import cn.edu.tsinghua.iginx.resource.ResourceManager;
import cn.edu.tsinghua.iginx.security.SecurityConfig;
import cn.edu.tsinghua.iginx.sql.DeletePredicate;
import cn.edu.tsinghua.iginx.sql.DeleteReadGuard;
import cn.edu.tsinghua.iginx.sql.exception.SQLParserException;
import cn.edu.tsinghua.iginx.sql.statement.*;
import cn.edu.tsinghua.iginx.sql.statement.select.SelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.UnarySelectStatement;
import cn.edu.tsinghua.iginx.statistics.IStatisticsCollector;
import cn.edu.tsinghua.iginx.thrift.AggregateType;
import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.thrift.Status;
import cn.edu.tsinghua.iginx.utils.*;
import cn.hutool.core.io.CharsetDetector;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.lang.reflect.InvocationTargetException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.*;
import java.util.function.Supplier;
import org.antlr.v4.runtime.misc.ParseCancellationException;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class StatementExecutor {

  private static final Logger LOGGER = LoggerFactory.getLogger(StatementExecutor.class);

  private static final Config config = ConfigDescriptor.getInstance().getConfig();

  private static final StatementBuilder builder = StatementBuilder.getInstance();

  private static final PhysicalEngine engine = PhysicalEngineImpl.getInstance();

  private static final ConstraintChecker checker =
      ConstraintCheckerManager.getInstance().getChecker(config.getConstraintChecker());
  private static final ConstraintManager constraintManager = engine.getConstraintManager();

  private static final ResourceManager resourceManager = ResourceManager.getInstance();

  private static final IMetaManager metaManager = DefaultMetaManager.getInstance();

  private static final Map<StatementType, List<LogicalGenerator>> generatorMap = new HashMap<>();

  private static final List<LogicalGenerator> queryGeneratorList = new ArrayList<>();
  private static final List<LogicalGenerator> deleteGeneratorList = new ArrayList<>();
  private static final List<LogicalGenerator> insertGeneratorList = new ArrayList<>();
  private static final List<LogicalGenerator> showTSGeneratorList = new ArrayList<>();

  private final List<PreParseProcessor> preParseProcessors = new ArrayList<>();
  private final List<PostParseProcessor> postParseProcessors = new ArrayList<>();
  private final List<PreLogicalProcessor> preLogicalProcessors = new ArrayList<>();
  private final List<PostLogicalProcessor> postLogicalProcessors = new ArrayList<>();
  private final List<PrePhysicalProcessor> prePhysicalProcessors = new ArrayList<>();
  private final List<PostPhysicalProcessor> postPhysicalProcessors = new ArrayList<>();
  private final List<PreExecuteProcessor> preExecuteProcessors = new ArrayList<>();
  private final List<PostExecuteProcessor> postExecuteProcessors = new ArrayList<>();

  private static class StatementExecutorHolder {

    private static final StatementExecutor instance = new StatementExecutor();
  }

  static {
    generatorMap.put(StatementType.SELECT, queryGeneratorList);
    generatorMap.put(StatementType.DELETE, deleteGeneratorList);
    generatorMap.put(StatementType.INSERT, insertGeneratorList);
    generatorMap.put(StatementType.SHOW_COLUMNS, showTSGeneratorList);
  }

  private StatementExecutor() {
    registerGenerator(QueryGenerator.getInstance());
    registerGenerator(DeleteGenerator.getInstance());
    registerGenerator(InsertGenerator.getInstance());
    registerGenerator(ShowColumnsGenerator.getInstance());

    try {
      String statisticsCollectorClassName =
          ConfigDescriptor.getInstance().getConfig().getStatisticsCollectorClassName();
      if (statisticsCollectorClassName != null && !statisticsCollectorClassName.equals("")) {
        Class<? extends IStatisticsCollector> statisticsCollectorClass =
            StatementExecutor.class
                .getClassLoader()
                .loadClass(statisticsCollectorClassName)
                .asSubclass(IStatisticsCollector.class);
        IStatisticsCollector statisticsCollector =
            statisticsCollectorClass.getConstructor().newInstance();
        registerPreParseProcessor(statisticsCollector.getPreParseProcessor());
        registerPostParseProcessor(statisticsCollector.getPostParseProcessor());
        registerPreLogicalProcessor(statisticsCollector.getPreLogicalProcessor());
        registerPostLogicalProcessor(statisticsCollector.getPostLogicalProcessor());
        registerPrePhysicalProcessor(statisticsCollector.getPrePhysicalProcessor());
        registerPostPhysicalProcessor(statisticsCollector.getPostPhysicalProcessor());
        registerPreExecuteProcessor(statisticsCollector.getPreExecuteProcessor());
        registerPostExecuteProcessor(statisticsCollector.getPostExecuteProcessor());
        statisticsCollector.startBroadcasting();
      }
    } catch (ClassNotFoundException
        | InstantiationException
        | IllegalAccessException
        | NoSuchMethodException
        | InvocationTargetException e) {
      LOGGER.error("initial statistics collector error: ", e);
    }
  }

  public static StatementExecutor getInstance() {
    return StatementExecutorHolder.instance;
  }

  public void registerGenerator(LogicalGenerator generator) {
    if (generator != null) {
      switch (generator.getType()) {
        case Query:
          queryGeneratorList.add(generator);
          break;
        case Delete:
          deleteGeneratorList.add(generator);
          break;
        case Insert:
          insertGeneratorList.add(generator);
          break;
        case ShowColumns:
          showTSGeneratorList.add(generator);
          break;
        default:
          throw new IllegalArgumentException("unknown generator type");
      }
    }
  }

  public void registerPreParseProcessor(PreParseProcessor processor) {
    if (processor != null) {
      preParseProcessors.add(processor);
    }
  }

  public void registerPostParseProcessor(PostParseProcessor processor) {
    if (processor != null) {
      postParseProcessors.add(processor);
    }
  }

  public void registerPreLogicalProcessor(PreLogicalProcessor processor) {
    if (processor != null) {
      preLogicalProcessors.add(processor);
    }
  }

  public void registerPostLogicalProcessor(PostLogicalProcessor processor) {
    if (processor != null) {
      postLogicalProcessors.add(processor);
    }
  }

  public void registerPrePhysicalProcessor(PrePhysicalProcessor processor) {
    if (processor != null) {
      prePhysicalProcessors.add(processor);
    }
  }

  public void registerPostPhysicalProcessor(PostPhysicalProcessor processor) {
    if (processor != null) {
      postPhysicalProcessors.add(processor);
    }
  }

  public void registerPreExecuteProcessor(PreExecuteProcessor processor) {
    if (processor != null) {
      preExecuteProcessors.add(processor);
    }
  }

  public void registerPostExecuteProcessor(PostExecuteProcessor processor) {
    if (processor != null) {
      postExecuteProcessors.add(processor);
    }
  }

  public void execute(RequestContext ctx) {
    SqlControl control = ctx.getSqlControl();
    if (control == null) {
      executeRequest(ctx);
      return;
    }
    try (SqlControl.Scope ignored = control.enter()) {
      executeRequest(ctx);
      control.check();
    } catch (PhysicalException failure) {
      ctx.setResult(
          new Result(RpcUtils.status(StatusCode.STATEMENT_EXECUTION_ERROR, failure.getMessage())));
    } finally {
      if (ctx.getResult() == null
          || (ctx.getResult().getStatus().code != RpcUtils.SUCCESS.code
              && ctx.getResult().getStatus().code != StatusCode.PARTIAL_SUCCESS.getStatusCode()))
        control.cancel("SQL execution failed.");
      if (!ctx.isInheritedControl()) control.finish();
    }
  }

  private void executeRequest(RequestContext ctx) {
    if (SecurityConfig.getInstance().isEnabled()
        && !ctx.isInternal()
        && !SessionManager.getInstance().isValidSession(ctx.getSessionId())) {
      ctx.setResult(new Result(RpcUtils.ACCESS_DENY));
      return;
    }
    if (config.isEnableMemoryControl() && resourceManager.reject(ctx)) {
      ctx.setResult(new Result(RpcUtils.SERVICE_UNAVAILABLE));
      return;
    }
    before(ctx, preExecuteProcessors);
    if (ctx.isFromSQL()) {
      executeSQL(ctx);
    } else {
      executeStatement(ctx);
    }
    after(ctx, postExecuteProcessors);
  }

  public void executeSQL(RequestContext ctx) {
    try {
      before(ctx, preParseProcessors);
      builder.buildFromSQL(ctx);
      after(ctx, postParseProcessors);
      executeStatement(ctx);
    } catch (SQLParserException | ParseCancellationException e) {
      StatusCode statusCode = StatusCode.STATEMENT_PARSE_ERROR;
      ctx.setResult(new Result(RpcUtils.status(statusCode, e.getMessage())));
    } catch (Exception e) {
      LOGGER.error("unexpected error: ", e);
      StatusCode statusCode = StatusCode.STATEMENT_EXECUTION_ERROR;
      String errMsg =
          "Execute Error: encounter error(s) when executing sql statement, "
              + "see server log for more details.";
      ctx.setResult(new Result(RpcUtils.status(statusCode, errMsg)));
    } finally {
      if (ctx.getResult() != null) {
        ctx.getResult().setSqlType(ctx.getSqlType());
      }
    }
  }

  public void executeStatement(RequestContext ctx) {
    try {
      Statement statement = ctx.getStatement();
      if (SecurityConfig.getInstance().isEnabled()
          && !ctx.isInternal()
          && !StatementPermissions.permits(ctx.getSessionId(), statement.getType())) {
        ctx.setResult(new Result(RpcUtils.ACCESS_DENY));
        return;
      }
      new PathAuthorizer(ctx).check(statement);
      if (statement instanceof DataStatement) {
        StatementType type = statement.getType();
        switch (type) {
          case SELECT:
          case DELETE:
          case INSERT:
          case SHOW_COLUMNS:
            process(ctx);
            return;
          case INSERT_FROM_SELECT:
            processInsertFromSelect(ctx);
            return;
          case COUNT_POINTS:
            processCountPoints(ctx);
            return;
          case DELETE_COLUMNS:
            processDeleteColumns(ctx);
            return;
          case CLEAR_DATA:
            processClearData(ctx);
            return;
          case INSERT_FROM_CSV:
            processInsertFromFile(ctx);
            return;
          case EXPORT_CSV_FROM_SELECT:
          case EXPORT_STREAM_FROM_SELECT:
            processExportFileFromSelect(ctx);
            return;
          default:
            throw new StatementExecutionException(
                String.format("Execute Error: unknown statement type [%s].", type));
        }
      } else {
        ((SystemStatement) statement).execute(ctx);
      }
    } catch (SecurityException e) {
      ctx.setResult(new Result(new Status(RpcUtils.ACCESS_DENY).setMessage(e.getMessage())));
    } catch (SQLParserException e) {
      ctx.setResult(new Result(RpcUtils.status(StatusCode.STATEMENT_PARSE_ERROR, e.getMessage())));
    } catch (StatementExecutionException
        | PhysicalException
        | IOException
        | UncheckedExecutionException e) {
      for (Throwable cause = e; cause != null; cause = cause.getCause()) {
        if (cause instanceof SecurityException) {
          ctx.setResult(
              new Result(new Status(RpcUtils.ACCESS_DENY).setMessage(cause.getMessage())));
          return;
        }
      }
      if (e.getCause() != null) {
        LOGGER.error("Execute Error: ", e);
      }
      StatusCode statusCode = StatusCode.STATEMENT_EXECUTION_ERROR;
      ctx.setResult(new Result(RpcUtils.status(statusCode, e.getMessage())));
    } catch (Exception e) {
      LOGGER.error(
          "unexpected exception during dispatcher memory task, please contact developer to check: ",
          e);
      StatusCode statusCode = StatusCode.SYSTEM_ERROR;
      ctx.setResult(new Result(RpcUtils.status(statusCode, e.getMessage())));
    }
  }

  private void process(RequestContext ctx) throws StatementExecutionException, PhysicalException {
    new PathAuthorizer(ctx).check(ctx.getStatement());
    if (ctx.getStatement() instanceof KeyQuery) {
      KeyQuery query = (KeyQuery) ctx.getStatement();
      if (query.isNeedLogicalExplain() || query.isNeedPhysicalExplain()) {
        explainKeyQuery(ctx, query);
      } else {
        setResult(ctx, query.open(keyScan(ctx)));
      }
      return;
    }
    if (ctx.getStatement() instanceof DeleteStatement) {
      DeleteStatement delete = (DeleteStatement) ctx.getStatement();
      if (delete.getPendingDelete() != null
          && SecurityConfig.getInstance().isEnabled()
          && !ctx.isInternal()
          && !StatementPermissions.permits(ctx.getSessionId(), StatementType.SELECT)) {
        throw new SecurityException("DELETE subquery requires SELECT permission");
      }
      DeletePredicate.resolve(
          delete,
          subquery ->
              DeleteReadGuard.readComplete(
                  warnings -> KeyQuery.readDeleteValues(subquery, keyScan(ctx, warnings))));
    }
    StatementType type = ctx.getStatement().getType();
    List<LogicalGenerator> generatorList = generatorMap.get(type);
    for (LogicalGenerator generator : generatorList) {
      before(ctx, preLogicalProcessors);
      Operator root = new PathAuthorizer(ctx).rewrite(generator.generate(ctx));
      after(ctx, postLogicalProcessors);
      if (root == null && generator instanceof InsertGenerator) {
        // The insert planner has verified coverage; only a batch without any values has no plan.
        ctx.setResult(new Result(RpcUtils.SUCCESS));
        return;
      }
      if (root == null && !metaManager.hasWritableStorageEngines()) {
        ctx.setResult(new Result(RpcUtils.SUCCESS));
        setResult(ctx, new EmptyRowStream());
        return;
      }
      if (constraintManager.check(root) && checker.check(root)) {
        if (type == StatementType.SELECT) {
          SelectStatement selectStatement = (SelectStatement) ctx.getStatement();
          if (selectStatement.isNeedLogicalExplain()) {
            processExplainLogicalStatement(ctx, root);
            return;
          }
        }

        before(ctx, prePhysicalProcessors);
        RowStream stream = engine.execute(ctx, root);
        after(ctx, postPhysicalProcessors);

        if (type == StatementType.SELECT) {
          SelectStatement selectStatement = (SelectStatement) ctx.getStatement();
          if (selectStatement.isNeedPhysicalExplain()) {
            processExplainPhysicalStatement(ctx);
            return;
          }
        }

        setResult(ctx, stream);
        return;
      }
    }
    throw new StatementExecutionException("Execute Error: can not construct a legal logical tree.");
  }

  private KeyQuery.Scan keyScan(RequestContext parent) {
    return keyScan(parent, null);
  }

  private KeyQuery.Scan keyScan(RequestContext parent, List<Supplier<String>> deleteWarnings) {
    return new KeyQuery.Scan() {
      @Override
      public boolean holdsStorageConnections() {
        return config.isUseStreamExecutor();
      }

      @Override
      public RowStream open(String path, TagFilter tags) throws PhysicalException {
        return open(path, tags, KEY_MIN_VAL, KEY_MAX_VAL);
      }

      @Override
      public RowStream open(String path, TagFilter tags, long start, long end)
          throws PhysicalException {
        String pattern = path.equals("*") ? "*" : path + ".*";
        if (parent.getStatement() instanceof KeyQuery
            && ((KeyQuery) parent.getStatement()).isNeedLogicalExplain()) {
          ShowColumnsStatement catalog = new ShowColumnsStatement();
          catalog.setPathRegex(pattern);
          catalog.setTagFilter(tags);
          List<Field> schema = new ArrayList<>();
          try (RowStream columns = metadata(catalog)) {
            while (columns.hasNext()) {
              Row row = columns.next();
              Pair<String, Map<String, String>> name =
                  TagKVUtils.fromFullName(row.getAsValue(0).getAsString());
              DataType type = DataTypeUtils.getDataTypeFromString(row.getAsValue(1).getAsString());
              schema.add(new Field(name.k, type, name.v));
            }
          }
          return new Table(new Header(Field.KEY, schema), Collections.emptyList());
        }
        UnarySelectStatement scan =
            new UnarySelectStatement(Collections.singletonList(pattern), start, end);
        scan.setRetainAllNullColumns(true);
        scan.setTagFilter(tags);
        return read(scan);
      }

      @Override
      public RowStream metadata(ShowColumnsStatement statement) throws PhysicalException {
        return read(statement);
      }

      @Override
      public void authorize(Collection<String> paths) {
        new PathAuthorizer(parent).checkPaths(paths);
      }

      private RowStream read(Statement statement) throws PhysicalException {
        RequestContext child = parent.child(statement, true);
        child.inheritControl(parent);
        try {
          process(child);
        } catch (StatementExecutionException e) {
          throw new PhysicalException(e.getMessage());
        }
        RowStream rows = child.getResult().getResultStream();
        if (deleteWarnings != null) {
          deleteWarnings.add(child::getWarningMsg);
          if (child.getResult().getStatus().code != RpcUtils.SUCCESS.code) {
            if (rows != null) rows.close();
            throw new PhysicalException(
                "Incomplete DELETE source: " + child.getResult().getStatus().message);
          }
        }
        if (child.getWarningMsg() != null) {
          if (parent.getStatement() instanceof DeleteStatement) {
            if (rows != null) rows.close();
            throw new PhysicalException("Incomplete DELETE source: " + child.getWarningMsg());
          }
          parent.setWarningMsg(child.getWarningMsg());
        }
        if (rows == null) throw new PhysicalException("Missing SELECT stream");
        return rows;
      }
    };
  }

  private void explainKeyQuery(RequestContext ctx, KeyQuery query)
      throws PhysicalException, StatementExecutionException {
    boolean physical = query.isNeedPhysicalExplain();
    String[] titles =
        physical
            ? new String[] {
              "Physical Tree", "Execute Time", "Task Type", "Task Info", "Affect Rows"
            }
            : new String[] {"Logical Tree", "Operator Type", "Operator Info"};
    List<Field> fields = new ArrayList<>();
    for (String title : titles) fields.add(new Field(title, DataType.BINARY));
    Header header = new Header(fields);
    List<Row> rows = new ArrayList<>();
    for (String[] stage : query.explain(keyScan(ctx))) {
      String id = Integer.toString(rows.size());
      String[] values =
          physical
              ? new String[] {
                id,
                stage.length > 2 ? stage[2] : "",
                stage[0],
                stage[1],
                stage.length > 3 ? stage[3] : ""
              }
              : new String[] {id, stage[0], stage[1]};
      rows.add(new Row(header, Arrays.stream(values).map(String::getBytes).toArray()));
    }
    setResult(ctx, new Table(header, rows));
  }

  private void processExplainLogicalStatement(RequestContext ctx, Operator root)
      throws PhysicalException, StatementExecutionException {
    List<Field> fields =
        new ArrayList<>(
            Arrays.asList(
                new Field("Logical Tree", DataType.BINARY),
                new Field("Operator Type", DataType.BINARY),
                new Field("Operator Info", DataType.BINARY)));
    Header header = new Header(fields);

    OperatorInfoVisitor visitor = new OperatorInfoVisitor();
    root.accept(visitor);
    formatTree(ctx, header, visitor.getCache(), visitor.getMaxLen());
  }

  private void processExplainPhysicalStatement(RequestContext ctx)
      throws PhysicalException, StatementExecutionException {
    PhysicalTask root = ctx.getPhysicalTree();
    List<Field> fields =
        new ArrayList<>(
            Arrays.asList(
                new Field("Physical Tree", DataType.BINARY),
                new Field("Execute Time", DataType.BINARY),
                new Field("Task Type", DataType.BINARY),
                new Field("Task Info", DataType.BINARY),
                new Field("Affect Rows", DataType.INTEGER)));
    Header header = new Header(fields);

    TaskInfoVisitor visitor = new TaskInfoVisitor();
    root.accept(visitor);
    formatTree(ctx, header, visitor.getCache(), visitor.getMaxLen());
  }

  private void formatTree(RequestContext ctx, Header header, List<Object[]> cache, int maxLen)
      throws PhysicalException, StatementExecutionException {
    List<Row> rows = new ArrayList<>();
    for (Object[] rowValues : cache) {
      StringBuilder str = new StringBuilder(((String) rowValues[0]));
      while (str.length() < maxLen) {
        str.append(" ");
      }
      rowValues[0] = str.toString().getBytes();
      rows.add(new Row(header, rowValues));
    }

    RowStream stream = new Table(header, rows);
    setResult(ctx, stream);
  }

  private void processExportFileFromSelect(RequestContext ctx)
      throws StatementExecutionException, PhysicalException, IOException {
    ExportFileFromSelectStatement statement = (ExportFileFromSelectStatement) ctx.getStatement();

    // step 1: select stage
    SelectStatement selectStatement = statement.getSelectStatement();
    RequestContext selectContext = ctx.child(selectStatement, true);
    selectContext.inheritControl(ctx);
    process(selectContext);
    RowStream stream = selectContext.getResult().getResultStream();

    // step 2: export file
    setResultFromRowStream(ctx, stream);
    ExportFile exportFile = statement.getExportFile();
    switch (exportFile.getType()) {
      case CSV:
        ExportCsv exportCsv = (ExportCsv) exportFile;
        ctx.getResult().setExportCsv(exportCsv);
        break;
      case BYTE_STREAM:
        ExportByteStream exportByteStream = (ExportByteStream) exportFile;
        ctx.getResult().setExportByteStreamDir(exportByteStream.getDir());
        break;
      default:
        throw new RuntimeException("Unknown export file type: " + exportFile.getType());
    }
  }

  private void processInsertFromFile(RequestContext ctx)
      throws StatementExecutionException, PhysicalException, IOException {
    InsertFromCsvStatement statement = (InsertFromCsvStatement) ctx.getStatement();
    ImportFile importFile = statement.getImportFile();
    InsertStatement insertStatement = statement.getSubInsertStatement();

    if (Objects.requireNonNull(importFile.getType()) == FileType.CSV) {
      ImportCsv importCsv = (ImportCsv) importFile;
      if (ctx.getLoadCSVFileName() == null || ctx.getLoadCSVFileName().isEmpty()) {
        ctx.setResult(new Result(RpcUtils.SUCCESS));
        ctx.getResult().setLoadCSVPath(importCsv.getFilepath());
      } else {
        loadValuesSpecFromCsv(
            ctx, importCsv, insertStatement, statement.getKeyBase(), statement.getKeyCol());
      }
    } else {
      throw new RuntimeException("Unknown import file type: " + importFile.getType());
    }
  }

  private void loadValuesSpecFromCsv(
      RequestContext ctx,
      ImportCsv importCsv,
      InsertStatement insertStatement,
      long keyBase,
      String keyCol)
      throws IOException, StatementExecutionException, PhysicalException {
    final int BATCH_SIZE = config.getBatchSizeImportCsv();
    if (BATCH_SIZE <= 0) {
      throw new StatementExecutionException("CSV batch size must be positive.");
    }
    String filepath =
        String.join(File.separator, System.getProperty("java.io.tmpdir"), ctx.getLoadCSVFileName());
    File tmpCSV =
        SecurityConfig.getInstance().isEnabled()
            ? UploadRegistry.getInstance()
                .path(ctx.getSessionId(), ctx.getLoadCSVFileName())
                .toFile()
            : new File(filepath);
    long count = 0;
    long committed = 0;
    LOGGER.info("Begin to load data from csv file: {}", tmpCSV.getCanonicalPath());
    CSVFormat format = importCsv.getInputFormat();
    try (CSVParser parser =
        format.parse(
            new InputStreamReader(
                Files.newInputStream(tmpCSV.toPath()), CharsetDetector.detect(tmpCSV)))) {

      Iterator<CSVRecord> iterator = parser.iterator();
      if (importCsv.isSkippingImportHeader() && iterator.hasNext()) {
        iterator.next();
      }

      PathAuthorizer authorizer = new PathAuthorizer(ctx);
      CSVRecord header = null;
      if (insertStatement.getPaths().isEmpty()) {
        if (!iterator.hasNext()) {
          throw new StatementExecutionException("Missing CSV header.");
        }
        header = iterator.next();
        for (String name : header) {
          authorizer.checkPaths(
              Collections.singletonList(
                  insertStatement.getPrefixPath() + "." + CsvInsertReader.headerName(name)));
        }
      }
      CsvInsertReader reader = new CsvInsertReader(insertStatement, header, keyCol, format);
      authorizer.check(insertStatement);
      List<String> allPaths = insertStatement.getPaths();

      while (iterator.hasNext()) {
        List<CSVRecord> records = new ArrayList<>(BATCH_SIZE);
        for (int n = 0; n < BATCH_SIZE && iterator.hasNext(); n++) {
          records.add(iterator.next());
        }
        try {
          if (!reader.loadBatch(records, count, keyBase)) {
            // No typed columns yet. The file positions still count towards generated keys.
            count += records.size();
            continue;
          }
          LOGGER.info("Inserting {} rows, {} rows completed", records.size(), count);
          RequestContext subInsertContext = ctx.child(insertStatement, false);
          subInsertContext.inheritControl(ctx);
          process(subInsertContext);

          Status status = subInsertContext.getResult().getStatus();
          if (status.code != RpcUtils.SUCCESS.code) {
            ctx.setResult(
                new Result(
                    new Status(status)
                        .setMessage(
                            CsvInsertReader.batchFailure(records, committed, status.message))));
            return;
          }
        } catch (StatementExecutionException
            | PhysicalException
            | SQLParserException
            | UncheckedExecutionException e) {
          throw new StatementExecutionException(
              CsvInsertReader.batchFailure(records, committed, e.getMessage()), e);
        }
        committed += records.size();
        count += records.size();
      }
      ctx.setResult(new Result(RpcUtils.SUCCESS));
      ctx.getResult().setLoadCSVColumns(allPaths);
      ctx.getResult().setLoadCSVRecordNum(count);
    } finally {
      if (SecurityConfig.getInstance().isEnabled()) {
        UploadRegistry.getInstance().release(ctx.getSessionId(), ctx.getLoadCSVFileName());
      }
    }
    if (!SecurityConfig.getInstance().isEnabled()) {
      Files.deleteIfExists(tmpCSV.toPath());
    }
  }

  private void processInsertFromSelect(RequestContext ctx)
      throws StatementExecutionException, PhysicalException {
    InsertFromSelectStatement statement = (InsertFromSelectStatement) ctx.getStatement();

    // step 1: select stage
    SelectStatement selectStatement = statement.getSubSelectStatement();
    RequestContext subSelectContext = ctx.child(selectStatement, true);
    subSelectContext.inheritControl(ctx);
    process(subSelectContext);

    InsertStatement insertStatement = statement.getSubInsertStatement();
    Result source = subSelectContext.getResult();
    try (RowStream rowStream = source.getResultStream()) {
      if (source.getStatus().code != RpcUtils.SUCCESS.code) {
        ctx.setResult(new Result(source.getStatus()));
        return;
      }
      if (rowStream == null) {
        throw new StatementExecutionException("Insert query did not return a result stream.");
      }
      parseInsertValuesSpecFromRowStream(statement.getKeyOffset(), rowStream, insertStatement);
    }

    // Do not route a partial result, or ask the generator for the range of an empty batch.
    if (insertStatement.getKeys().isEmpty()) {
      ctx.setResult(new Result(RpcUtils.SUCCESS));
      return;
    }
    RequestContext subInsertContext = ctx.child(insertStatement, ctx.isUseStream());
    subInsertContext.inheritControl(ctx);
    process(subInsertContext);

    ctx.setResult(subInsertContext.getResult());
  }

  private void processCountPoints(RequestContext ctx)
      throws StatementExecutionException, PhysicalException {
    SelectStatement statement =
        new UnarySelectStatement(Collections.singletonList("*"), AggregateType.COUNT);
    ctx.setStatement(statement);
    process(ctx);

    Result result = ctx.getResult();
    long pointsNum = 0;
    List<ByteBuffer> values = result.getValuesList();
    if (values != null && !values.isEmpty()) {
      Object[] row = ByteUtils.getValuesByDataType(values.get(0), result.getDataTypes());
      pointsNum = Arrays.stream(row).mapToLong(e -> (Long) e).sum();
    }

    ctx.getResult().setPointsNum(pointsNum);
  }

  private void processDeleteColumns(RequestContext ctx)
      throws StatementExecutionException, PhysicalException {
    DeleteColumnsStatement deleteColumnsStatement = (DeleteColumnsStatement) ctx.getStatement();
    DeleteStatement deleteStatement =
        new DeleteStatement(
            deleteColumnsStatement.getPaths(), deleteColumnsStatement.getTagFilter());
    ctx.setStatement(deleteStatement);
    process(ctx);
  }

  private void processClearData(RequestContext ctx)
      throws StatementExecutionException, PhysicalException {
    DeleteStatement deleteStatement = new DeleteStatement(Collections.singletonList("*"));
    ctx.setStatement(deleteStatement);
    process(ctx);
  }

  private void setEmptyQueryResp(RequestContext ctx) {
    Result result = new Result(RpcUtils.SUCCESS);
    if (ctx.isUseStream()) {
      result.setResultStream(new EmptyRowStream(Header.EMPTY_HEADER));
    } else {
      result.setQueryHeader(Header.EMPTY_HEADER);
      result.setValuesList(new ArrayList<>());
      result.setBitmapList(new ArrayList<>());
    }
    ctx.setResult(result);
  }

  private void setResult(RequestContext ctx, RowStream stream)
      throws PhysicalException, StatementExecutionException {
    Statement statement = ctx.getStatement();
    switch (statement.getType()) {
      case INSERT:
        ctx.setResult(new Result(RpcUtils.SUCCESS));
        break;
      case DELETE:
        DeleteStatement deleteStatement = (DeleteStatement) statement;
        if (deleteStatement.isInvolveDummyData()) {
          throw new StatementExecutionException(CLEAR_DUMMY_DATA_CAUTION);
        } else if (deleteStatement.hasNoWritableFragment()) {
          throw new StatementExecutionException(NO_WRITABLE_FRAGMENT_CAUTION);
        } else {
          ctx.setResult(new Result(RpcUtils.SUCCESS));
        }
        break;
      case SELECT:
        setResultFromRowStream(ctx, stream);
        break;
      case SHOW_COLUMNS:
        setShowTSRowStreamResult(ctx, stream);
        break;
      default:
        throw new StatementExecutionException(
            String.format("Execute Error: unknown statement type [%s].", statement.getType()));
    }
  }

  private void setResultFromRowStream(RequestContext ctx, RowStream stream)
      throws PhysicalException {
    if (stream == null) {
      setEmptyQueryResp(ctx);
      return;
    }

    Status status = RpcUtils.SUCCESS;
    if (ctx.getWarningMsg() != null && !ctx.getWarningMsg().isEmpty()) {
      status = new Status(StatusCode.PARTIAL_SUCCESS.getStatusCode());
      status.setMessage(ctx.getWarningMsg());
    }
    Result result = new Result(status);
    if (ctx.isUseStream()) {
      result.setResultStream(stream);
      ctx.setResult(result);
      return;
    }

    try (RowStream rows = stream) {
      Header header = rows.getHeader();
      result.setQueryHeader(header);
      List<Long> keyList = new ArrayList<>();
      List<ByteBuffer> valuesList = new ArrayList<>();
      List<ByteBuffer> bitmapList = new ArrayList<>();
      while (rows.hasNext()) {
        Row row = rows.next();
        if (header.hasKey()) {
          keyList.add(row.getKey());
        }
        // Even a key-only row has one (zero-width) value buffer and bitmap.
        Object[] rowValues = row.getValues();
        valuesList.add(ByteUtils.getRowByteBuffer(rowValues, result.getDataTypes()));
        Bitmap bitmap = new Bitmap(rowValues.length);
        for (int i = 0; i < rowValues.length; i++) {
          if (rowValues[i] != null) {
            bitmap.mark(i);
          }
        }
        bitmapList.add(ByteBuffer.wrap(bitmap.getBytes()));
      }
      if (header.hasKey()) {
        result.setKeys(keyList.toArray(new Long[0]));
      }
      result.setValuesList(valuesList);
      result.setBitmapList(bitmapList);
    }
    ctx.setResult(result);
  }

  private void setShowTSRowStreamResult(RequestContext ctx, RowStream stream)
      throws PhysicalException {
    if (ctx.isUseStream()) {
      Result result = new Result(RpcUtils.SUCCESS);
      result.setResultStream(stream);
      ctx.setResult(result);
      return;
    }
    List<String> paths = new ArrayList<>();
    // todo:need physical layer to support.
    List<Map<String, String>> tagsList = new ArrayList<>();
    List<DataType> types = new ArrayList<>();

    while (stream.hasNext()) {
      Row row = stream.next();
      Object[] rowValues = row.getValues();

      if (rowValues.length == 2) {
        paths.add(new String((byte[]) rowValues[0]));
        DataType type = DataTypeUtils.getDataTypeFromString(new String((byte[]) rowValues[1]));
        if (type == null) {
          LOGGER.warn("unknown data type [{}]", rowValues[1]);
        }
        types.add(type);
      } else {
        LOGGER.warn("show columns result col size = {}", rowValues.length);
      }
    }

    Result result = new Result(RpcUtils.SUCCESS);
    result.setPaths(paths);
    result.setTagsList(tagsList);
    result.setDataTypes(types);
    ctx.setResult(result);
  }

  private void parseInsertValuesSpecFromRowStream(
      long offset, RowStream rowStream, InsertStatement insertStatement)
      throws PhysicalException, StatementExecutionException {
    Header header = rowStream.getHeader();
    // Displayed repetitions of the independent key do not consume ordinary target columns.
    List<String> paths = insertStatement.getPaths();
    if (paths.isEmpty() || paths.size() != header.getFieldSize()) {
      throw new StatementExecutionException(
          "Execute Error: Insert path size and value size must be equal.");
    }

    List<Map<String, String>> tagsList = insertStatement.getTagsList();
    Set<Pair<String, Map<String, String>>> targets = new HashSet<>();
    for (int i = 0; i < paths.size(); i++) {
      Map<String, String> tags = tagsList.get(i);
      Map<String, String> sourceTags = header.getField(i).getTags();
      if (!sourceTags.isEmpty()) {
        tags = tags == null ? new HashMap<>() : new HashMap<>(tags);
        tags.putAll(sourceTags);
        tagsList.set(i, tags);
      }
      if (!targets.add(new Pair<>(paths.get(i), tags))) {
        throw new StatementExecutionException("Duplicate insert target: " + paths.get(i));
      }
    }

    List<Long> keys = new ArrayList<>();
    List<Object[]> rows = new ArrayList<>();
    for (long i = 0; rowStream.hasNext(); i++) {
      Row row = rowStream.next();
      if (row.getValues().length != paths.size()) {
        throw new StatementExecutionException("Insert query row width differs from its header.");
      }
      keys.add(InsertStatement.offsetKey(header.hasKey() ? row.getKey() : i, offset));
      rows.add(row.getValues().clone());
    }

    insertStatement.setKeys(keys);
    insertStatement.setValues(rows.toArray(new Object[0][]));
    insertStatement.setTypes(header.getDataTypes());
    Integer[] columns = insertStatement.sortColumns();
    insertStatement.sortRows(columns, true);
  }

  private void before(RequestContext ctx, List<? extends Processor> list) {
    record(ctx, list);
  }

  private void after(RequestContext ctx, List<? extends Processor> list) {
    record(ctx, list);
  }

  private void record(RequestContext ctx, List<? extends Processor> list) {
    for (Processor processor : list) {
      Status status = processor.process(ctx);
      if (status != null) {
        ctx.setStatus(status);
        return;
      }
    }
  }
}
