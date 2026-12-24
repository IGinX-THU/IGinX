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
package cn.edu.tsinghua.iginx.rest;

import static cn.edu.tsinghua.iginx.rest.MetricsResource.setHeaders;
import static cn.edu.tsinghua.iginx.rest.SessionPayloads.MAPPER;
import static cn.edu.tsinghua.iginx.rest.SessionPayloads.parse;
import static cn.edu.tsinghua.iginx.rest.SessionPayloads.require;

import cn.edu.tsinghua.iginx.exception.SessionException;
import cn.edu.tsinghua.iginx.exception.StatusCode;
import cn.edu.tsinghua.iginx.thrift.*;
import com.fasterxml.jackson.core.JsonProcessingException;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import javax.ws.rs.*;
import javax.ws.rs.container.ContainerRequestContext;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.StreamingOutput;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The operations of the Java Session that {@link MetricsResource} does not cover. See
 * docs/quickStarts/RestSession.md for the protocol.
 */
@Path("/")
@RestCredentialsRequired
public class SessionResource {

  private static final Logger LOGGER = LoggerFactory.getLogger(SessionResource.class);

  private static final String PREFIX = "api/v1/";
  private static final String NDJSON = "application/x-ndjson";

  private static final Pattern LOAD_CSV =
      Pattern.compile("\\s*LOAD\\s+DATA\\b.*", Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
  private static final Pattern CREATE_FUNCTION =
      Pattern.compile("\\s*CREATE\\s+FUNCTION\\b.*", Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

  @Context private ContainerRequestContext requestContext;

  @FunctionalInterface
  private interface Operation {
    Object run(RestSession session) throws Exception;
  }

  // ---------------------------------------- SQL ----------------------------------------

  @POST
  @Path(PREFIX + "sql")
  public Response executeSql(InputStream body) {
    return handle(
        session -> {
          SessionPayloads.Sql sql = parse(body, SessionPayloads.Sql.class).validate();
          return SessionViews.sql(session.executeSql(sql.statement));
        });
  }

  /** Returns the rows as newline delimited JSON without ever holding all of them in memory. */
  @POST
  @Path(PREFIX + "sql/stream")
  public Response streamSql(InputStream body) {
    return handle(
        session -> {
          SessionPayloads.Sql sql = parse(body, SessionPayloads.Sql.class).validate();
          ExecuteStatementResp first = session.executeStatement(sql.statement, sql.fetchSize);
          try {
            SessionViews.requireServerSide(first.getType());
          } catch (IllegalArgumentException e) {
            session.closeStatement(first.getQueryId());
            throw e;
          }
          session.getRequest().keepOpenWhileStreaming();
          StreamingOutput rows = out -> writeRows(session, first, sql.fetchSize, out);
          return setHeaders(Response.ok(rows, NDJSON)).build();
        });
  }

  /**
   * The status line is long gone when a later batch fails, so the last line tells whether the
   * result is complete: either {"rowCount": n} or {"error": message}.
   */
  private static void writeRows(
      RestSession session, ExecuteStatementResp first, int fetchSize, OutputStream target)
      throws IOException {
    try {
      OutputStream out = new BufferedOutputStream(target, 1 << 16);
      writeLine(out, SessionViews.streamHeader(first));
      long count = 0;
      Object end;
      try {
        QueryDataSetV2 batch = first.getQueryDataSet();
        boolean hasMore = first.isSetColumns();
        while (true) {
          for (List<Object> row : SessionViews.streamRows(batch, first.getDataTypeList())) {
            writeLine(out, row);
            count++;
          }
          if (!hasMore) break;
          FetchResultsResp next = session.fetchResults(first.getQueryId(), fetchSize);
          batch = next.getQueryDataSet();
          hasMore = next.isHasMoreResults();
        }
        end = Collections.singletonMap("rowCount", count);
      } catch (SessionException | RuntimeException e) {
        LOGGER.warn("Streaming a query result failed after {} rows", count, e);
        end = SessionViews.error(messageOf(e, statusOf(e)));
      }
      writeLine(out, end);
      out.flush();
    } finally {
      try {
        session.closeStatement(first.getQueryId());
      } finally {
        session.getRequest().close();
      }
    }
  }

  private static void writeLine(OutputStream out, Object line) throws IOException {
    out.write(MAPPER.writeValueAsBytes(line));
    out.write('\n');
  }

  // ---------------------------------------- data ----------------------------------------

  @GET
  @Path(PREFIX + "columns")
  public Response showColumns() {
    return handle(
        session -> {
          ShowColumnsResp resp = session.listColumns();
          return Collections.singletonMap(
              "columns", SessionViews.columns(resp.getPaths(), resp.getDataTypeList()));
        });
  }

  @POST
  @Path(PREFIX + "columns/delete")
  public Response deleteColumns(InputStream body) {
    return handle(
        session -> {
          SessionPayloads.DeleteColumns request =
              parse(body, SessionPayloads.DeleteColumns.class).validate();
          return SessionViews.done(
              session.deleteColumns(request.paths, request.tags, request.tagFilterType));
        });
  }

  @POST
  @Path(PREFIX + "records")
  public Response insertRecords(InputStream body) {
    return handle(
        session -> {
          SessionPayloads.Records records = parse(body, SessionPayloads.Records.class);
          Object[][] values = records.toValues();
          return SessionViews.done(
              session.insertRecords(
                  records.layout == SessionPayloads.Layout.ROW,
                  records.aligned,
                  records.paths,
                  records.keys,
                  values,
                  records.dataTypes,
                  records.tags,
                  records.timePrecision));
        });
  }

  @POST
  @Path(PREFIX + "query/last")
  public Response queryLast(InputStream body) {
    return handle(
        session -> {
          SessionPayloads.LastQuery query = parse(body, SessionPayloads.LastQuery.class).validate();
          return SessionViews.last(
              session.queryLast(
                  query.paths,
                  query.startKey,
                  query.tags,
                  query.tagFilterType,
                  query.timePrecision));
        });
  }

  @POST
  @Path(PREFIX + "query/curve-match")
  public Response curveMatch(InputStream body) {
    return handle(
        session -> {
          SessionPayloads.CurveMatch query =
              parse(body, SessionPayloads.CurveMatch.class).validate();
          CurveMatchResp resp =
              session.curveMatch(
                  query.paths, query.startKey, query.endKey, query.curveQuery, query.curveUnit);
          boolean matched = !resp.getMatchedPath().isEmpty();
          Map<String, Object> view = new LinkedHashMap<>();
          view.put("matchedPath", matched ? resp.getMatchedPath() : null);
          view.put("matchedKey", matched ? resp.getMatchedKey() : null);
          return view;
        });
  }

  @POST
  @Path(PREFIX + "load/csv")
  public Response loadCsv(@QueryParam("statement") String statement, InputStream csv) {
    return handle(
        session -> {
          require(
              statement != null && LOAD_CSV.matcher(statement).matches(),
              "The query parameter \"statement\" must be a LOAD DATA statement");
          LoadCSVResp resp = session.loadCsv(statement, csv);
          Map<String, Object> view = SessionViews.done(resp.getStatus());
          view.put("columns", resp.getColumns());
          view.put("recordsNum", resp.getRecordsNum());
          return view;
        });
  }

  // ---------------------------------------- cluster ----------------------------------------

  @GET
  @Path(PREFIX + "cluster")
  public Response getClusterInfo() {
    return handle(session -> SessionViews.cluster(session.getClusterInfo()));
  }

  @GET
  @Path(PREFIX + "cluster/replica-num")
  public Response getReplicaNum() {
    return handle(session -> Collections.singletonMap("replicaNum", session.getReplicaNum()));
  }

  @POST
  @Path(PREFIX + "cluster/storage-engines")
  public Response addStorageEngines(InputStream body) {
    return handle(
        session ->
            SessionViews.done(
                session.addStorageEngines(
                    parse(body, SessionPayloads.NewEngines.class).toThrift())));
  }

  @POST
  @Path(PREFIX + "cluster/storage-engines/remove")
  public Response removeStorageEngines(InputStream body) {
    return handle(
        session -> {
          SessionPayloads.RemovedEngines engines =
              parse(body, SessionPayloads.RemovedEngines.class);
          return SessionViews.done(
              session.removeStorageEngines(engines.toThrift(), engines.forAllIginx));
        });
  }

  // ---------------------------------------- users ----------------------------------------

  @POST
  @Path(PREFIX + "users")
  public Response addUser(InputStream body) {
    return handle(
        session -> {
          SessionPayloads.NewUser user = parse(body, SessionPayloads.NewUser.class).validate();
          return SessionViews.done(session.addUser(user.username, user.password, user.auths));
        });
  }

  @PUT
  @Path(PREFIX + "users/{username}")
  public Response updateUser(@PathParam("username") String username, InputStream body) {
    return handle(
        session -> {
          SessionPayloads.UserChange change =
              parse(body, SessionPayloads.UserChange.class).validate();
          return SessionViews.done(session.updateUser(username, change.password, change.auths));
        });
  }

  @DELETE
  @Path(PREFIX + "users/{username}")
  public Response deleteUser(@PathParam("username") String username) {
    return handle(session -> SessionViews.done(session.deleteUser(username)));
  }

  // ---------------------------------------- functions and jobs ----------------------------------

  @POST
  @Path(PREFIX + "functions")
  public Response registerFunction(@QueryParam("statement") String statement, InputStream body) {
    return handle(
        session -> {
          require(
              statement != null && CREATE_FUNCTION.matcher(statement).matches(),
              "The query parameter \"statement\" must be a CREATE FUNCTION statement");
          byte[] module = readAll(body);
          require(
              module.length > 4 && module[0] == 'P' && module[1] == 'K',
              "The body must be a zip archive of the python file or module directory");
          return SessionViews.done(session.loadUdf(statement, module).getStatus());
        });
  }

  private static byte[] readAll(InputStream in) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    byte[] buffer = new byte[8192];
    int length;
    while ((length = in.read(buffer)) != -1) out.write(buffer, 0, length);
    return out.toByteArray();
  }

  @POST
  @Path(PREFIX + "transform/jobs")
  public Response commitTransformJob(InputStream body) {
    return handle(
        session ->
            Collections.singletonMap(
                "jobId",
                String.valueOf(session.commitTransformJob(SessionPayloads.parseJob(body)))));
  }

  @GET
  @Path(PREFIX + "transform/jobs")
  public Response showTransformJobs(@QueryParam("state") String state) {
    return handle(
        session -> {
          JobState jobState = state == null ? null : MAPPER.convertValue(state, JobState.class);
          return Collections.singletonMap(
              "jobs", SessionViews.jobs(session.showEligibleJob(jobState)));
        });
  }

  @GET
  @Path(PREFIX + "transform/jobs/{jobId}")
  public Response queryTransformJob(@PathParam("jobId") long jobId) {
    return handle(
        session -> {
          Map<String, Object> view = new LinkedHashMap<>();
          view.put("jobId", String.valueOf(jobId));
          try {
            view.put("jobState", session.queryTransformJobStatus(jobId));
          } catch (SessionException e) {
            throw new NotFoundException("Transform job " + jobId + " does not exist");
          }
          return view;
        });
  }

  @DELETE
  @Path(PREFIX + "transform/jobs/{jobId}")
  public Response cancelTransformJob(@PathParam("jobId") long jobId) {
    return handle(session -> SessionViews.done(session.cancelTransformJob(jobId)));
  }

  // ---------------------------------------- plumbing ----------------------------------------

  private Response handle(Operation operation) {
    try {
      // The authentication filters have bound the caller's session to this request, and the
      // response filter closes it.
      RestSession session =
          new RestSession((RestRequest) requestContext.getProperty(RestRequest.class.getName()));
      session.openSession();
      Object result = operation.run(session);
      return result instanceof Response ? (Response) result : json(200, result);
    } catch (Exception e) {
      int status = statusOf(e);
      if (status >= 500) LOGGER.error("REST request failed", e);
      else LOGGER.debug("REST request rejected", e);
      return json(status, SessionViews.error(messageOf(e, status)));
    }
  }

  private static Response json(int status, Object entity) {
    try {
      return setHeaders(
              Response.status(status)
                  .entity(MAPPER.writeValueAsBytes(entity))
                  .type(MediaType.APPLICATION_JSON_TYPE))
          .build();
    } catch (JsonProcessingException e) {
      throw new IllegalStateException(e);
    }
  }

  private static int statusOf(Exception error) {
    if (error instanceof WebApplicationException)
      return ((WebApplicationException) error).getResponse().getStatus();
    if (error instanceof SecurityException) return 403;
    if (error instanceof SessionException) {
      int code = ((SessionException) error).getErrorCode();
      if (code == StatusCode.SERVICE_UNAVAILABLE.getStatusCode()) return 503;
      return code == StatusCode.SYSTEM_ERROR.getStatusCode() ? 500 : 400;
    }
    return error instanceof IllegalArgumentException || error instanceof IOException ? 400 : 500;
  }

  private static String messageOf(Exception error, int status) {
    if (error instanceof JsonProcessingException)
      return "Invalid JSON body: " + ((JsonProcessingException) error).getOriginalMessage();
    // Unexpected exceptions may expose internals. The log has the details.
    if (error.getMessage() == null || (status == 500 && !(error instanceof SessionException)))
      return "Internal error, see the server log";
    return error.getMessage();
  }
}
