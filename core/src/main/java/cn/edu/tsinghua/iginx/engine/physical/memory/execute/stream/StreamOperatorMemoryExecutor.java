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
package cn.edu.tsinghua.iginx.engine.physical.memory.execute.stream;

import cn.edu.tsinghua.iginx.engine.physical.exception.InvalidOperatorParameterException;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.physical.exception.UnexpectedOperatorException;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.OperatorMemoryExecutor;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.naive.NaiveOperatorMemoryExecutor;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.HeaderUtils;
import cn.edu.tsinghua.iginx.engine.physical.memory.execute.utils.RowUtils;
import cn.edu.tsinghua.iginx.engine.shared.Constants;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.engine.shared.data.read.RowStream;
import cn.edu.tsinghua.iginx.engine.shared.operator.AddKeyColumn;
import cn.edu.tsinghua.iginx.engine.shared.operator.AddSchemaPrefix;
import cn.edu.tsinghua.iginx.engine.shared.operator.AddSequence;
import cn.edu.tsinghua.iginx.engine.shared.operator.BinaryOperator;
import cn.edu.tsinghua.iginx.engine.shared.operator.CrossJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Distinct;
import cn.edu.tsinghua.iginx.engine.shared.operator.Downsample;
import cn.edu.tsinghua.iginx.engine.shared.operator.Except;
import cn.edu.tsinghua.iginx.engine.shared.operator.GroupBy;
import cn.edu.tsinghua.iginx.engine.shared.operator.InnerJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Intersect;
import cn.edu.tsinghua.iginx.engine.shared.operator.Join;
import cn.edu.tsinghua.iginx.engine.shared.operator.Limit;
import cn.edu.tsinghua.iginx.engine.shared.operator.MappingTransform;
import cn.edu.tsinghua.iginx.engine.shared.operator.MarkJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.OuterJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.PathUnion;
import cn.edu.tsinghua.iginx.engine.shared.operator.Project;
import cn.edu.tsinghua.iginx.engine.shared.operator.ProjectKey;
import cn.edu.tsinghua.iginx.engine.shared.operator.RemoveNullColumn;
import cn.edu.tsinghua.iginx.engine.shared.operator.Rename;
import cn.edu.tsinghua.iginx.engine.shared.operator.Reorder;
import cn.edu.tsinghua.iginx.engine.shared.operator.RowTransform;
import cn.edu.tsinghua.iginx.engine.shared.operator.Select;
import cn.edu.tsinghua.iginx.engine.shared.operator.SetTransform;
import cn.edu.tsinghua.iginx.engine.shared.operator.SingleJoin;
import cn.edu.tsinghua.iginx.engine.shared.operator.Sort;
import cn.edu.tsinghua.iginx.engine.shared.operator.UnaryOperator;
import cn.edu.tsinghua.iginx.engine.shared.operator.Union;
import cn.edu.tsinghua.iginx.engine.shared.operator.ValueToSelectedPath;
import cn.edu.tsinghua.iginx.engine.shared.source.ConstantSource;
import cn.edu.tsinghua.iginx.engine.shared.source.EmptySource;
import cn.edu.tsinghua.iginx.engine.shared.source.Source;
import java.util.Set;

public class StreamOperatorMemoryExecutor implements OperatorMemoryExecutor {

  private StreamOperatorMemoryExecutor() {}

  public static StreamOperatorMemoryExecutor getInstance() {
    return StreamOperatorMemoryExecutor.StreamOperatorMemoryExecutorHolder.INSTANCE;
  }

  @Override
  public RowStream executeUnaryOperator(
      UnaryOperator operator, RowStream stream, RequestContext context) throws PhysicalException {
    RowStream result = null;
    switch (operator.getType()) {
      case Project:
        result = executeProject((Project) operator, stream, context);
        break;
      case Select:
        result = executeSelect((Select) operator, stream);
        break;
      case Sort:
        result = executeSort((Sort) operator, stream);
        break;
      case Limit:
        result = executeLimit((Limit) operator, stream);
        break;
      case Downsample:
        result = executeDownsample((Downsample) operator, stream);
        break;
      case RowTransform:
        result = executeRowTransform((RowTransform) operator, stream);
        break;
      case Rename:
        result = executeRename((Rename) operator, stream);
        break;
      case Reorder:
        result = executeReorder((Reorder) operator, stream);
        break;
      case AddSchemaPrefix:
        result = executeAddSchemaPrefix((AddSchemaPrefix) operator, stream);
        break;
      case GroupBy:
        result = executeGroupBy((GroupBy) operator, stream);
        break;
      case Distinct:
        result = executeDistinct((Distinct) operator, stream, context);
        break;
      case AddSequence:
        result = executeAddSequence((AddSequence) operator, stream);
        break;
      case AddKeyColumn:
        result = new AddKeyColumnLazyStream((AddKeyColumn) operator, stream);
        break;
      case ProjectKey:
        result = new ProjectKeyLazyStream((ProjectKey) operator, stream);
        break;
      case ValueToSelectedPath:
        result = executeValueToSelectedPath((ValueToSelectedPath) operator, stream);
        break;
      case RemoveNullColumn:
        Set<String> namedColumns = ((RemoveNullColumn) operator).getNamedColumns();
        if (stream.getHeader().getFieldSize() > 0
            && stream.getHeader().getFields().stream()
                .allMatch(field -> namedColumns.contains(field.getName()))) {
          result = stream;
          break;
        }
      case SetTransform:
      case MappingTransform:
        // The output depends on every row. Use the same blocking operator as Naive.
        result =
            NaiveOperatorMemoryExecutor.getInstance()
                .executeUnaryOperator(operator, stream, context);
        break;
      default:
        throw new UnexpectedOperatorException("unknown unary operator: " + operator.getType());
    }
    result.setContext(context);
    return result;
  }

  /** Whether the join needs all rows of its inputs, so that there is nothing to stream. */
  private static boolean isBlockingJoin(BinaryOperator operator) {
    switch (operator.getType()) {
      case InnerJoin:
        return ((InnerJoin) operator).isJoinByKey();
      case OuterJoin:
        return ((OuterJoin) operator).isJoinByKey();
      case SingleJoin:
      case MarkJoin:
        return true;
      default:
        return false;
    }
  }

  @Override
  public RowStream executeBinaryOperator(
      BinaryOperator operator, RowStream streamA, RowStream streamB, RequestContext context)
      throws PhysicalException {
    if (isBlockingJoin(operator)) {
      return NaiveOperatorMemoryExecutor.getInstance()
          .executeBinaryOperator(operator, streamA, streamB, context);
    }
    RowStream result = null;
    switch (operator.getType()) {
      case Join:
        result = executeJoin((Join) operator, streamA, streamB);
        break;
      case CrossJoin:
        result = executeCrossJoin((CrossJoin) operator, streamA, streamB);
        break;
      case InnerJoin:
        result = executeInnerJoin((InnerJoin) operator, streamA, streamB);
        break;
      case OuterJoin:
        result = executeOuterJoin((OuterJoin) operator, streamA, streamB);
        break;
      case PathUnion:
        result = executePathUnion((PathUnion) operator, streamA, streamB);
        break;
      case Union:
        result = executeUnion((Union) operator, streamA, streamB);
        break;
      case Except:
        result = executeExcept((Except) operator, streamA, streamB);
        break;
      case Intersect:
        result = executeIntersect((Intersect) operator, streamA, streamB);
        break;
      default:
        throw new UnexpectedOperatorException("unknown binary operator: " + operator.getType());
    }
    result.setContext(context);
    return result;
  }

  private RowStream executeProject(Project project, RowStream stream, RequestContext context)
      throws PhysicalException {
    Source source = project.getSource();
    switch (source.getType()) {
      case Operator:
      case Empty:
        return ValueRowLazyStream.filter(
            new ProjectLazyStream(
                project, StoredColumnLazyStream.complete(project, stream, context)),
            project.getValueColumns());
      case Constant:
        ConstantSource constantSource = (ConstantSource) source;
        return new Table(RowUtils.buildConstRow(constantSource.getExpressionList()));
      default:
        throw new PhysicalException(
            "Unexpected project source type in memory task: " + source.getType());
    }
  }

  private RowStream executeSelect(Select select, RowStream stream) {
    return new SelectLazyStream(select, stream);
  }

  private RowStream executeSort(Sort sort, RowStream stream) {
    return new SortLazyStream(sort, stream);
  }

  private RowStream executeLimit(Limit limit, RowStream stream) {
    return new LimitLazyStream(limit, stream);
  }

  private RowStream executeDownsample(Downsample downsample, RowStream stream)
      throws PhysicalException {
    if (!stream.getHeader().hasKey()) {
      throw new InvalidOperatorParameterException(
          "downsample operator is not support for row stream without key.");
    }
    return new DownsampleLazyStream(downsample, stream);
  }

  private RowStream executeRowTransform(RowTransform rowTransform, RowStream stream)
      throws PhysicalException {
    return ValueRowLazyStream.filterOthers(
        new RowTransformLazyStream(rowTransform, stream), rowTransform.getAuxiliaryColumns());
  }

  private RowStream executeRename(Rename rename, RowStream stream) {
    return new RenameLazyStream(rename, stream);
  }

  private RowStream executeReorder(Reorder reorder, RowStream stream) {
    return new ReorderLazyStream(reorder, stream);
  }

  private RowStream executeAddSchemaPrefix(AddSchemaPrefix addSchemaPrefix, RowStream stream) {
    return new AddSchemaPrefixLazyStream(addSchemaPrefix, stream);
  }

  private RowStream executeGroupBy(GroupBy groupBy, RowStream stream) throws PhysicalException {
    Header inputHeader = stream.getHeader();
    RowTransform preRowTransform = HeaderUtils.checkGroupByHeader(inputHeader, groupBy);
    if (preRowTransform != null) {
      stream = executeRowTransform(preRowTransform, stream);
    }

    return new GroupByLazyStream(groupBy, stream, inputHeader);
  }

  private RowStream executeDistinct(Distinct distinct, RowStream stream, RequestContext context)
      throws PhysicalException {
    Project project = new Project(EmptySource.EMPTY_SOURCE, distinct.getPatterns(), null);
    stream = executeProject(project, stream, context);
    return new DistinctLazyStream(stream);
  }

  private RowStream executeAddSequence(AddSequence addSequence, RowStream stream)
      throws PhysicalException {
    return new AddSequenceLazyStream(addSequence, stream);
  }

  private RowStream executeValueToSelectedPath(ValueToSelectedPath operator, RowStream stream) {
    return new ValueToSelectedPathLazyStream(operator, stream);
  }

  private RowStream executeJoin(Join join, RowStream streamA, RowStream streamB)
      throws PhysicalException {
    if (!join.getJoinBy().equals(Constants.KEY) && !join.getJoinBy().equals(Constants.ORDINAL)) {
      throw new InvalidOperatorParameterException(
          "join operator is not support for field "
              + join.getJoinBy()
              + " except for "
              + Constants.KEY
              + " and "
              + Constants.ORDINAL);
    }
    return new JoinLazyStream(join, streamA, streamB);
  }

  private RowStream executeCrossJoin(CrossJoin crossJoin, RowStream streamA, RowStream streamB)
      throws PhysicalException {
    return new CrossJoinLazyStream(crossJoin, streamA, streamB);
  }

  private RowStream executeInnerJoin(InnerJoin innerJoin, RowStream streamA, RowStream streamB)
      throws PhysicalException {
    switch (HeaderUtils.checkJoinAlg(innerJoin, streamA.getHeader(), streamB.getHeader())) {
      case NestedLoopJoin:
        return executeNestedLoopInnerJoin(innerJoin, streamA, streamB);
      case HashJoin:
        return executeHashInnerJoin(innerJoin, streamA, streamB);
      case SortedMergeJoin:
        return executeSortedMergeInnerJoin(innerJoin, streamA, streamB);
      default:
        throw new PhysicalException("Unknown join algorithm type: " + innerJoin.getJoinAlgType());
    }
  }

  private RowStream executeNestedLoopInnerJoin(
      InnerJoin innerJoin, RowStream streamA, RowStream streamB) throws PhysicalException {
    return new NestedLoopInnerJoinLazyStream(innerJoin, streamA, streamB);
  }

  private RowStream executeHashInnerJoin(InnerJoin innerJoin, RowStream streamA, RowStream streamB)
      throws PhysicalException {
    return new HashInnerJoinLazyStream(innerJoin, streamA, streamB);
  }

  private RowStream executeSortedMergeInnerJoin(
      InnerJoin innerJoin, RowStream streamA, RowStream streamB) throws PhysicalException {
    return new SortedMergeInnerJoinLazyStream(innerJoin, streamA, streamB);
  }

  private RowStream executeOuterJoin(OuterJoin outerJoin, RowStream streamA, RowStream streamB)
      throws PhysicalException {
    switch (HeaderUtils.checkJoinAlg(outerJoin, streamA.getHeader(), streamB.getHeader())) {
      case NestedLoopJoin:
        return executeNestedLoopOuterJoin(outerJoin, streamA, streamB);
      case HashJoin:
        return executeHashOuterJoin(outerJoin, streamA, streamB);
      case SortedMergeJoin:
        return executeSortedMergeOuterJoin(outerJoin, streamA, streamB);
      default:
        throw new PhysicalException("Unknown join algorithm type: " + outerJoin.getJoinAlgType());
    }
  }

  private RowStream executeNestedLoopOuterJoin(
      OuterJoin outerJoin, RowStream streamA, RowStream streamB) throws PhysicalException {
    return new NestedLoopOuterJoinLazyStream(outerJoin, streamA, streamB);
  }

  private RowStream executeHashOuterJoin(OuterJoin outerJoin, RowStream streamA, RowStream streamB)
      throws PhysicalException {
    return new HashOuterJoinLazyStream(outerJoin, streamA, streamB);
  }

  private RowStream executeSortedMergeOuterJoin(
      OuterJoin outerJoin, RowStream streamA, RowStream streamB) throws PhysicalException {
    return new SortedMergeOuterJoinLazyStream(outerJoin, streamA, streamB);
  }

  private RowStream executePathUnion(PathUnion union, RowStream streamA, RowStream streamB) {
    return new PathUnionLazyStream(union, streamA, streamB);
  }

  private RowStream executeUnion(Union union, RowStream streamA, RowStream streamB) {
    Reorder reorderA = new Reorder(EmptySource.EMPTY_SOURCE, union.getLeftOrder());
    Reorder reorderB = new Reorder(EmptySource.EMPTY_SOURCE, union.getRightOrder());
    streamA = executeReorder(reorderA, streamA);
    streamB = executeReorder(reorderB, streamB);

    if (union.isDistinct()) {
      return new UnionDistinctLazyStream(streamA, streamB);
    } else {
      return new UnionAllLazyStream(streamA, streamB);
    }
  }

  private RowStream executeExcept(Except except, RowStream streamA, RowStream streamB) {
    Reorder reorderA = new Reorder(EmptySource.EMPTY_SOURCE, except.getLeftOrder());
    Reorder reorderB = new Reorder(EmptySource.EMPTY_SOURCE, except.getRightOrder());
    streamA = executeReorder(reorderA, streamA);
    streamB = executeReorder(reorderB, streamB);

    return new ExceptLazyStream(except, streamA, streamB);
  }

  private RowStream executeIntersect(Intersect intersect, RowStream streamA, RowStream streamB) {
    Reorder reorderA = new Reorder(EmptySource.EMPTY_SOURCE, intersect.getLeftOrder());
    Reorder reorderB = new Reorder(EmptySource.EMPTY_SOURCE, intersect.getRightOrder());
    streamA = executeReorder(reorderA, streamA);
    streamB = executeReorder(reorderB, streamB);

    return new IntersectLazyStream(intersect, streamA, streamB);
  }

  private static class StreamOperatorMemoryExecutorHolder {

    private static final StreamOperatorMemoryExecutor INSTANCE = new StreamOperatorMemoryExecutor();

    private StreamOperatorMemoryExecutorHolder() {}
  }
}
