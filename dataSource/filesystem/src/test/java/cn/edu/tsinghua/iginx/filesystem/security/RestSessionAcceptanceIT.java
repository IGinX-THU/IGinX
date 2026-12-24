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
package cn.edu.tsinghua.iginx.filesystem.security;

import static cn.edu.tsinghua.iginx.filesystem.security.RestSecurityAcceptanceIT.auth;
import static cn.edu.tsinghua.iginx.filesystem.security.SecurityTestEnvironment.*;
import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.filesystem.security.RestSecurityAcceptanceIT.Response;
import cn.edu.tsinghua.iginx.filesystem.security.RestSecurityAcceptanceIT.Route;
import cn.edu.tsinghua.iginx.rest.SessionResource;
import cn.edu.tsinghua.iginx.thrift.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.junit.*;

/** The Java Session operations over REST, on real nodes with and without security mode. */
public class RestSessionAcceptanceIT {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String ROOT = auth("root", "root");
  private static final String V1 = "/api/v1/";

  private static SecurityTestEnvironment secureEnv, legacyEnv;
  private static SecurityTestEnvironment.Node secure, legacy;

  @BeforeClass
  public static void start() throws Exception {
    secureEnv = new SecurityTestEnvironment();
    legacyEnv = new SecurityTestEnvironment();
    secure = secureEnv.node(0, secure("creator", "required"));
    legacy = legacyEnv.node(0, null);
    for (SecurityTestEnvironment.Node node : Arrays.asList(secure, legacy)) {
      node.config.setProperty("enableRestService", "true");
      node.start();
    }
    secure.user("r", AuthType.Read);
    secure.user("w", AuthType.Write);
    secure.user("rw", AuthType.Read, AuthType.Write);
    secure.user("a", AuthType.Admin);
    secure.user("c", AuthType.Cluster);
  }

  @AfterClass
  public static void stop() throws Exception {
    try {
      if (secureEnv != null) secureEnv.close();
    } finally {
      if (legacyEnv != null) legacyEnv.close();
    }
  }

  private static List<SecurityTestEnvironment.Node> nodes() {
    return Arrays.asList(secure, legacy);
  }

  private static Response send(
      SecurityTestEnvironment.Node node, String verb, String path, String auth, byte[] body)
      throws Exception {
    HttpURLConnection c =
        (HttpURLConnection) new URL("http://127.0.0.1:" + node.rest + path).openConnection();
    c.setConnectTimeout(3000);
    c.setReadTimeout(60000);
    c.setRequestMethod(verb);
    if (auth != null) c.setRequestProperty("Authorization", auth);
    if (body != null) {
      c.setDoOutput(true);
      try (OutputStream out = c.getOutputStream()) {
        out.write(body);
      }
    }
    int code = c.getResponseCode();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (InputStream in = code < 400 ? c.getInputStream() : c.getErrorStream()) {
      byte[] buffer = new byte[8192];
      int n;
      while (in != null && (n = in.read(buffer)) != -1) out.write(buffer, 0, n);
    }
    return new Response(code, new String(out.toByteArray(), StandardCharsets.UTF_8));
  }

  private static byte[] bytes(String json) {
    return json == null ? null : json.replace('\'', '"').getBytes(StandardCharsets.UTF_8);
  }

  private static JsonNode expect(
      int code, SecurityTestEnvironment.Node node, String verb, String path, String body)
      throws Exception {
    Response r = send(node, verb, V1 + path, ROOT, bytes(body));
    assertEquals(verb + " " + path + " " + body + " -> " + r.body, code, r.code);
    return MAPPER.readTree(r.body);
  }

  private static JsonNode ok(
      SecurityTestEnvironment.Node node, String verb, String path, String body) throws Exception {
    return expect(200, node, verb, path, body);
  }

  private static JsonNode sql(SecurityTestEnvironment.Node node, String statement)
      throws Exception {
    return ok(
        node,
        "POST",
        "sql",
        MAPPER.writeValueAsString(Collections.singletonMap("statement", statement)));
  }

  private static void assertJson(String expected, JsonNode actual) throws Exception {
    assertEquals(MAPPER.readTree(bytes(expected)), actual);
  }

  private static String query(String statement) throws Exception {
    return "?statement=" + URLEncoder.encode(statement, "UTF-8").replace("+", "%20");
  }

  private static int sessions(SecurityTestEnvironment.Node node) throws Exception {
    return node.admin
        .client
        .showSessionID(new ShowSessionIDReq(node.admin.id))
        .getSessionIDListSize();
  }

  /** Bodies are invalid on purpose where a success would have side effects on other routes. */
  private static List<Route> routes() throws Exception {
    return Arrays.asList(
        new Route("POST", "sql", "{'statement':'SHOW COLUMNS;'}", 200, AuthType.Read),
        new Route("POST", "sql/stream", "{'statement':'SELECT * FROM t;'}", 200, AuthType.Read),
        new Route("GET", "columns", null, 200, AuthType.Read),
        new Route("POST", "columns/delete", "{'paths':['t.none']}", 200, AuthType.Write),
        new Route(
            "POST",
            "records",
            "{'paths':['t.a'],'dataTypes':['LONG'],'keys':[1],'values':[[1]]}",
            200,
            AuthType.Write),
        new Route("POST", "query/last", "{'paths':['t.a'],'startKey':0}", 200, AuthType.Read),
        new Route(
            "POST",
            "query/curve-match",
            "{'paths':['t.a'],'startKey':0,'endKey':9,'curveQuery':[1,2],'curveUnit':1}",
            200,
            AuthType.Read),
        new Route(
            "POST",
            "load/csv" + query("LOAD DATA FROM INFILE \"a.csv\" AS CSV INTO t(key, csv);"),
            "2,2\n",
            200,
            AuthType.Write),
        new Route("GET", "cluster", null, 200, AuthType.Cluster),
        new Route("GET", "cluster/replica-num", null, 200, AuthType.Read),
        new Route(
            "POST",
            "cluster/storage-engines",
            "{'storageEngines':[{'ip':'127.0.0.1','port':1,'type':'filesystem'}]}",
            400,
            AuthType.Cluster),
        new Route(
            "POST",
            "cluster/storage-engines/remove",
            "{'storageEngines':[{'ip':'127.0.0.1','port':1}]}",
            400,
            AuthType.Cluster),
        new Route(
            "POST",
            "users",
            "{'username':'root','password':'x','auths':['Read']}",
            400,
            AuthType.Admin),
        new Route("PUT", "users/missing", "{'password':'x'}", 400, AuthType.Admin),
        new Route("DELETE", "users/missing", null, 400, AuthType.Admin),
        new Route(
            "POST",
            "functions" + query("CREATE FUNCTION TRANSFORM \"f\" FROM \"F\" IN \"f.txt\";"),
            "PK-not-a-real-archive",
            400,
            AuthType.Admin),
        new Route(
            "POST",
            "transform/jobs",
            "{'taskList':[{'taskType':'sql','sqlList':['INSERT INTO t(key,a) VALUES (1,1);']}]}",
            400,
            AuthType.Admin),
        new Route("GET", "transform/jobs", null, 200, AuthType.Read),
        new Route("GET", "transform/jobs/1", null, 404, AuthType.Read),
        new Route("DELETE", "transform/jobs/1", null, 400, AuthType.Admin));
  }

  @Test
  public void everyRouteRequiresCredentialsInBothModes() throws Exception {
    Set<String> declared = new TreeSet<>(), covered = new TreeSet<>();
    for (java.lang.reflect.Method m : SessionResource.class.getDeclaredMethods()) {
      javax.ws.rs.Path path = m.getAnnotation(javax.ws.rs.Path.class);
      if (path == null) continue;
      for (java.lang.annotation.Annotation a : m.getAnnotations()) {
        javax.ws.rs.HttpMethod verb =
            a.annotationType().getAnnotation(javax.ws.rs.HttpMethod.class);
        if (verb != null)
          declared.add(
              verb.value()
                  + " /"
                  + path.value().replace("{username}", "missing").replace("{jobId}", "1"));
      }
    }
    for (Route route : routes()) covered.add(route.verb + " " + V1 + route.path.split("\\?")[0]);
    assertEquals("Every route needs a row in routes()", covered, declared);

    for (SecurityTestEnvironment.Node node : nodes())
      for (Route route : routes())
        for (String header :
            Arrays.asList(
                null,
                auth("missing", "password"),
                auth("root", "wrong"),
                "Bearer ignored",
                "Basic !!!")) {
          Response r = send(node, route.verb, V1 + route.path, header, bytes(route.body));
          assertEquals(route.verb + " " + route.path + " " + header + r.body, 401, r.code);
        }
  }

  @Test
  public void permissionsMatchTheRpcMatrix() throws Exception {
    Map<String, Set<AuthType>> accounts = new LinkedHashMap<>();
    accounts.put("r", EnumSet.of(AuthType.Read));
    accounts.put("w", EnumSet.of(AuthType.Write));
    accounts.put("rw", EnumSet.of(AuthType.Read, AuthType.Write));
    accounts.put("a", EnumSet.of(AuthType.Admin));
    accounts.put("c", EnumSet.of(AuthType.Cluster));
    int sessions = sessions(secure);
    for (Map.Entry<String, Set<AuthType>> user : accounts.entrySet())
      for (Route route : routes()) {
        Response r =
            send(
                secure,
                route.verb,
                V1 + route.path,
                auth(user.getKey(), "password"),
                bytes(route.body));
        boolean permitted = user.getValue().containsAll(route.permissions);
        assertEquals(
            user.getKey() + " " + route.verb + " " + route.path + " " + r.body,
            permitted ? route.success : 403,
            r.code);
      }
    assertEquals("Leaked sessions", sessions, sessions(secure));
    assertEquals(
        403,
        send(
                secure,
                "POST",
                V1 + "sql",
                auth("r", "password"),
                bytes("{'statement':'CLEAR DATA;'}"))
            .code);
  }

  @Test
  public void existingEndpointsAreUnaffected() throws Exception {
    String insert = "[{'name':'old.a','datapoints':[[1,42]],'tags':{}}]";
    assertEquals(200, send(legacy, "POST", "/api/v1/datapoints", null, bytes(insert)).code);
    assertEquals(200, send(legacy, "GET", "/", null, null).code);
    assertEquals(404, send(legacy, "GET", "/api/v1/unknown", null, null).code);
    assertEquals(404, send(legacy, "POST", "/api/v1/unknown", null, bytes("{}")).code);
  }

  @Test
  public void recordsAndSql() throws Exception {
    for (SecurityTestEnvironment.Node node : nodes()) {
      // Neither keys nor paths are sorted.
      String head =
          "{'timePrecision':'NS','paths':['rec.s','rec.d'],'dataTypes':['BINARY','DOUBLE'],";
      ok(node, "POST", "records", head + "'keys':[2,1],'values':[['二',null],['one',1.5]]}");
      ok(
          node,
          "POST",
          "records",
          head + "'layout':'column','keys':[4,3],'values':[['four','three'],[4,null]]}");
      ok(node, "POST", "records", head + "'aligned':true,'keys':[5],'values':[['five',5]]}");
      ok(
          node,
          "POST",
          "records",
          head + "'aligned':true,'layout':'column','keys':[6],'values':[['six'],[6]]}");
      assertJson(
          "{'type':'Query','columns':['key','rec.d','rec.s'],'types':['LONG','DOUBLE','BINARY'],"
              + "'values':[[1,1.5,'one'],[2,null,'二'],[3,null,'three'],[4,4.0,'four'],"
              + "[5,5.0,'five'],[6,6.0,'six']]}",
          sql(node, "SELECT d, s FROM rec;"));

      ok(
          node,
          "POST",
          "records",
          "{'timePrecision':'NS','paths':['tag.a','tag.a'],'dataTypes':['LONG','LONG'],"
              + "'tags':[{'k':'v2'},{'k':'v1'}],'keys':[1],'values':[[2,1]]}");
      JsonNode tagged = sql(node, "SELECT a FROM tag WITH k=v1;");
      assertEquals(tagged.toString(), 1, tagged.get("values").size());
      assertEquals(1, tagged.get("values").get(0).get(1).asInt());

      JsonNode columns = ok(node, "GET", "columns", null).get("columns");
      Map<String, String> types = new HashMap<>();
      for (JsonNode column : columns)
        types.put(column.get("path").asText(), column.get("dataType").asText());
      assertEquals("DOUBLE", types.get("rec.d"));
      assertEquals("BINARY", types.get("rec.s"));

      JsonNode last = ok(node, "POST", "query/last", "{'paths':['rec.d','rec.s'],'startKey':0}");
      assertTrue(last.toString(), last.toString().contains("six"));
      assertJson(
          "{'columns':['key'],'types':['LONG'],'values':[]}",
          ok(node, "POST", "query/last", "{'paths':['no.data'],'startKey':0}"));

      ok(
          node,
          "POST",
          "columns/delete",
          "{'paths':['tag.a'],'tags':[{'k':['v1']}],'tagFilterType':'Precise'}");
      JsonNode left = sql(node, "SHOW COLUMNS tag.*;").get("columns");
      assertEquals(left.toString(), 1, left.size());
      assertTrue(left.toString(), left.toString().contains("v2"));

      assertEquals(1, sql(node, "SHOW REPLICA NUMBER;").get("replicaNum").asInt());
      assertEquals(1, ok(node, "GET", "cluster/replica-num", null).get("replicaNum").asInt());
      assertTrue(sql(node, "COUNT POINTS;").get("pointsNum").asLong() > 0);
      assertTrue(sql(node, "SHOW USER;").toString().contains("Administrator"));
      for (String statement :
          Arrays.asList(
              "SHOW CONFIG;",
              "SHOW RULES;",
              "SHOW SESSIONID;",
              "SHOW FUNCTIONS;",
              "SHOW TRANSFORM JOBS;",
              "SHOW CLUSTER INFO;")) assertTrue(statement, sql(node, statement).size() > 1);
    }
  }

  @Test
  public void invalidRequestsAreExplained() throws Exception {
    for (SecurityTestEnvironment.Node node : nodes()) {
      for (String[] c :
          new String[][] {
            {"sql", "{'statement':'SELEC 1;'}", "Parse Error"},
            {"sql", "{", "Invalid JSON"},
            {"sql", "{}", "statement"},
            {"sql", "{'statement':'COMMIT TRANSFORM JOB \\'a.yaml\\';'}", "transform/jobs"},
            {
              "sql",
              "{'statement':'LOAD DATA FROM INFILE \\'a.csv\\' AS CSV INTO t(key,a);'}",
              "load/csv"
            },
            {
              "sql",
              "{'statement':'CREATE FUNCTION UDSF \\'f\\' FROM \\'F\\' IN \\'f.py\\';'}",
              "/api/v1/functions"
            },
            {"sql/stream", "{'statement':'SELEC 1;'}", "Parse Error"},
            {"sql/stream", "{'statement':'SHOW COLUMNS;','fetchSize':0}", "fetchSize"},
            {"load/csv" + query("CLEAR DATA;"), "1,1", "LOAD DATA"},
            {
              "load/csv" + query("LOAD DATA FROM INFILE \"a.csv\" AS CSV INTO t(key, a);"),
              "",
              "empty"
            },
            {"functions" + query("CLEAR DATA;"), "PK", "CREATE FUNCTION"},
            {"users", "{'username':'x','password':'x','auths':['None']}", "Invalid JSON"},
          }) {
        String message = expect(400, node, "POST", c[0], c[1]).get("error").asText();
        assertTrue(c[0] + " " + c[1] + " -> " + message, message.contains(c[2]));
      }
      expect(400, node, "GET", "transform/jobs?state=none", null);
    }
  }

  @Test
  public void streamsLargeResultsAndReleasesTheSession() throws Exception {
    StringBuilder insert = new StringBuilder("INSERT INTO big (key,a) VALUES ");
    for (int i = 0; i < 5000; i++) insert.append(i == 0 ? "" : ",").append("(" + i + "," + i + ")");
    for (SecurityTestEnvironment.Node node : nodes()) {
      node.admin.execute(insert + ";");
      int sessions = sessions(node);
      for (int fetchSize : new int[] {7, 1000, 5000, 100000}) {
        Response r =
            send(
                node,
                "POST",
                V1 + "sql/stream",
                ROOT,
                bytes("{'statement':'SELECT a FROM big;','fetchSize':" + fetchSize + "}"));
        assertEquals(r.body, 200, r.code);
        String[] lines = r.body.split("\n");
        assertEquals(5002, lines.length);
        assertJson(
            "{'type':'Query','columns':['key','big.a'],'types':['LONG','LONG']}",
            MAPPER.readTree(lines[0]));
        for (int i = 0; i < 5000; i++) assertEquals("[" + i + "," + i + "]", lines[i + 1]);
        assertJson("{'rowCount':5000}", MAPPER.readTree(lines[5001]));
      }
      Response empty =
          send(
              node,
              "POST",
              V1 + "sql/stream",
              ROOT,
              bytes("{'statement':'INSERT INTO big (key,a) VALUES (0,0);'}"));
      assertTrue(empty.body, empty.body.endsWith("{\"rowCount\":0}\n"));

      // A client that goes away in the middle must not leave its session behind.
      try (Socket socket = new Socket("127.0.0.1", node.rest)) {
        byte[] body = bytes("{'statement':'SELECT a FROM big;','fetchSize':1}");
        socket
            .getOutputStream()
            .write(
                ("POST /api/v1/sql/stream HTTP/1.1\r\nHost: localhost\r\nAuthorization: "
                        + ROOT
                        + "\r\nContent-Length: "
                        + body.length
                        + "\r\n\r\n")
                    .getBytes(StandardCharsets.US_ASCII));
        socket.getOutputStream().write(body);
        assertTrue(socket.getInputStream().read() != -1);
        socket.setSoLinger(true, 0);
      }
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
      while (sessions(node) != sessions && System.nanoTime() < deadline) Thread.sleep(50);
      assertEquals("Leaked sessions", sessions, sessions(node));
    }
  }

  @Test
  public void loadsCsv() throws Exception {
    Path tmp = java.nio.file.Paths.get(System.getProperty("java.io.tmpdir"));
    StringBuilder csv = new StringBuilder("key,a,b\n");
    for (int i = 0; i < 100000; i++) csv.append(i).append(',').append(i * 2).append(",\"x,y\"\n");
    assertTrue("Must span several chunks", csv.length() > 1 << 20);
    for (SecurityTestEnvironment.Node node : nodes()) {
      JsonNode loaded =
          MAPPER.readTree(
              send(
                      node,
                      "POST",
                      V1
                          + "load/csv"
                          + query(
                              "LOAD DATA FROM INFILE \"any.csv\" AS CSV SKIPPING HEADER INTO csv(key, a, b);"),
                      ROOT,
                      csv.toString().getBytes(StandardCharsets.UTF_8))
                  .body);
      assertJson("{'columns':['csv.a','csv.b'],'recordsNum':100000}", loaded);
      assertJson(
          "[[100000,199998.0]]", sql(node, "SELECT COUNT(a), MAX(a) FROM csv;").get("values"));
      JsonNode mismatch =
          expect(
              500, // the server reports malformed files as system errors
              node,
              "POST",
              "load/csv" + query("LOAD DATA FROM INFILE \"any.csv\" AS CSV INTO csv(key, a, b);"),
              "1\n");
      assertTrue(mismatch.toString(), mismatch.get("error").asText().contains("at line: 1"));
      try (java.nio.file.DirectoryStream<Path> left = Files.newDirectoryStream(tmp, "rest-*.csv")) {
        assertFalse("Uploaded files are left in " + tmp, left.iterator().hasNext());
      }
    }
  }

  @Test
  public void matchesCurves() throws Exception {
    for (SecurityTestEnvironment.Node node : nodes()) {
      node.admin.execute(
          "INSERT INTO curve (key,a) VALUES (0,0),(1,0),(2,0),(3,5),(4,9),(5,5),(6,0),(7,0),(8,0);");
      JsonNode match =
          ok(
              node,
              "POST",
              "query/curve-match",
              "{'paths':['curve.a'],'startKey':0,'endKey':100,'curveQuery':[0,5,9,5,0],'curveUnit':1}");
      assertJson("{'matchedPath':'curve.a','matchedKey':2}", match);
      // Too few points, and no points at all.
      for (String path : Arrays.asList("curve.a", "no.data"))
        assertJson(
            "{'matchedPath':null,'matchedKey':null}",
            ok(
                node,
                "POST",
                "query/curve-match",
                "{'paths':['"
                    + path
                    + "'],'startKey':0,'endKey':2,'curveQuery':[0,5,9,5,0],'curveUnit':1}"));
    }
  }

  @Test
  public void managesUsers() throws Exception {
    for (SecurityTestEnvironment.Node node : nodes()) {
      ok(node, "POST", "users", "{'username':'rest','password':'p1','auths':['read']}");
      assertEquals(200, send(node, "GET", V1 + "columns", auth("rest", "p1"), null).code);
      ok(node, "PUT", "users/rest", "{'password':'p2'}");
      assertEquals(401, send(node, "GET", V1 + "columns", auth("rest", "p1"), null).code);
      assertEquals(200, send(node, "GET", V1 + "columns", auth("rest", "p2"), null).code);
      ok(node, "PUT", "users/rest", "{'auths':['Write','Admin']}");
      for (JsonNode user : sql(node, "SHOW USER rest;").get("users")) {
        Set<String> auths = new HashSet<>();
        user.get("auths").forEach(auth -> auths.add(auth.asText()));
        assertEquals(new HashSet<>(Arrays.asList("Write", "Admin")), auths);
      }
      expect(400, node, "PUT", "users/rest", "{}");
      ok(node, "DELETE", "users/rest", null);
      assertEquals(401, send(node, "GET", V1 + "columns", auth("rest", "p2"), null).code);
      expect(400, node, "DELETE", "users/root", null);
    }
  }

  @Test
  public void managesStorageEngines() throws Exception {
    for (SecurityTestEnvironment.Node node : nodes()) {
      Path data = Files.createDirectories(node.home.resolve("history").resolve("lake"));
      Files.write(data.resolve("a.txt"), "hello\n".getBytes(StandardCharsets.UTF_8));
      int port = port(), before = ok(node, "GET", "cluster", null).get("storageEngines").size();
      String engine =
          "{'ip':'127.0.0.1','port':"
              + port
              + ",'type':'filesystem','extraParams':{'iginx_port':"
              + node.rpc
              + ",'has_data':true,'is_read_only':true,'schema_prefix':'hist','dummy_dir':'"
              + data.toString().replace('\\', '/')
              + "'}}";
      ok(node, "POST", "cluster/storage-engines", "{'storageEngines':[" + engine + "]}");
      JsonNode cluster = ok(node, "GET", "cluster", null);
      assertEquals(before + 1, cluster.get("storageEngines").size());
      assertEquals("self", cluster.get("iginxs").get(0).get("connectable").asText());
      assertEquals("zookeeper", cluster.get("metaStorages").get(0).get("type").asText());
      JsonNode added = null;
      for (JsonNode info : cluster.get("storageEngines"))
        if (info.get("port").asInt() == port) added = info;
      assertNotNull(added);
      assertEquals("hist", added.get("schemaPrefix").asText());

      Map<String, Object> removed = new HashMap<>();
      removed.put("ip", "127.0.0.1");
      removed.put("port", port);
      removed.put("schemaPrefix", "hist");
      if (!added.get("dataPrefix").isNull())
        removed.put("dataPrefix", added.get("dataPrefix").asText());
      ok(
          node,
          "POST",
          "cluster/storage-engines/remove",
          MAPPER.writeValueAsString(
              Collections.singletonMap("storageEngines", Collections.singletonList(removed))));
      // The metadata watcher drops the engine from the list some time after the response.
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      int left;
      while ((left = ok(node, "GET", "cluster", null).get("storageEngines").size()) != before
          && System.nanoTime() < deadline) Thread.sleep(100);
      assertEquals(before, left);
    }
  }

  @Test
  public void runsTransformJobs() throws Exception {
    for (SecurityTestEnvironment.Node node : nodes()) {
      node.admin.execute("INSERT INTO job (key,a) VALUES (1,4242);");
      String task = "'taskList':[{'taskType':'sql','sqlList':['SELECT * FROM job;']}]";
      Path output = node.home.resolve("rest-job.txt");
      String job =
          ok(
                  node,
                  "POST",
                  "transform/jobs",
                  "{"
                      + task
                      + ",'exportType':'file','exportFile':'"
                      + output.toString().replace('\\', '/')
                      + "'}")
              .get("jobId")
              .asText();
      awaitState(node, job, "JOB_FINISHED");
      assertTrue(new String(Files.readAllBytes(output), StandardCharsets.UTF_8).contains("4242"));

      String scheduled =
          ok(node, "POST", "transform/jobs", "{" + task + ",'schedule':'after 1 day'}")
              .get("jobId")
              .asText();
      awaitState(node, scheduled, "JOB_IDLE");
      assertJson(
          "{'jobs':{'JOB_IDLE':['" + scheduled + "']}}",
          ok(node, "GET", "transform/jobs?state=job_idle", null));
      assertTrue(ok(node, "GET", "transform/jobs", null).get("jobs").has("JOB_IDLE"));
      ok(node, "DELETE", "transform/jobs/" + scheduled, null);
      assertFalse(ok(node, "GET", "transform/jobs", null).get("jobs").has("JOB_IDLE"));
      expect(404, node, "GET", "transform/jobs/1", null);
    }
  }

  private static void awaitState(SecurityTestEnvironment.Node node, String job, String state)
      throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    String actual;
    do {
      actual = ok(node, "GET", "transform/jobs/" + job, null).get("jobState").asText();
      if (actual.equals(state)) return;
      Thread.sleep(50);
    } while (System.nanoTime() < deadline);
    fail("Job is " + actual + " instead of " + state + "\n" + node.logs());
  }

  @Test
  public void registersFunctions() throws Exception {
    for (SecurityTestEnvironment.Node node : nodes()) {
      CodeTestFixture fixture = new CodeTestFixture(node);
      // The module only exists on the client: the path in the statement merely names the file.
      String statement =
          "CREATE FUNCTION TRANSFORM \"rest_f\" FROM \"Identity\" IN \"identity.py\";";
      Response r = send(node, "POST", V1 + "functions" + query(statement), ROOT, fixture.archive);
      assertEquals(r.body + node.logs(), 200, r.code);
      assertTrue(Files.exists(node.home.resolve("udf/python_scripts/identity.py")));
      JsonNode functions = sql(node, "SHOW FUNCTIONS;").get("functions");
      assertEquals(functions.toString(), 1, functions.size());
      assertEquals("rest_f", functions.get(0).get("name").asText());
      assertEquals("TRANSFORM", functions.get(0).get("type").asText());
      sql(node, "DROP FUNCTION \"rest_f\";");
      assertEquals(0, sql(node, "SHOW FUNCTIONS;").get("functions").size());
    }
  }
}
