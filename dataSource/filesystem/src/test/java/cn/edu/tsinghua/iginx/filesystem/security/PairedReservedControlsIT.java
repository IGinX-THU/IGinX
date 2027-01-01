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

import static cn.edu.tsinghua.iginx.filesystem.security.SecurityTestEnvironment.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.thrift.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.apache.thrift.TBase;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

public class PairedReservedControlsIT {
  @Test
  @Timeout(value = 300, threadMode = SEPARATE_THREAD)
  @SuppressWarnings({"rawtypes", "unchecked"})
  public void explicitWildcardCompositeAndCsvOperations() throws Exception {
    try (SecurityTestEnvironment env = new SecurityTestEnvironment();
        PairedControlReport report = new PairedControlReport("reserved")) {
      SecurityTestEnvironment.Node node = env.node(0, secure("creator", "required"));
      node.start();
      node.user("ordinary", AuthType.Read, AuthType.Write);
      node.user("indagent_data_t1", AuthType.Read, AuthType.Write);
      Connection service = node.connect("indagent_data_t1", "password");
      Connection ordinary = node.connect("ordinary", "password");
      ReservedPrefixAcceptanceIT.service = service;
      for (String prefix : Arrays.asList("indagent.t", "bigfile.t", "sys.blob")) {
        List<String> statements =
            Arrays.asList(
                "SELECT * FROM " + prefix + ";",
                "INSERT INTO " + prefix + " (key,b) VALUES (2,9);",
                "DELETE FROM " + prefix + " WHERE key<10;",
                "DELETE COLUMNS " + prefix + ".a;",
                "SHOW COLUMNS " + prefix + ".*;",
                "SELECT * FROM " + prefix + ".*;",
                "INSERT INTO " + prefix + " (key,a) VALUES (SELECT c0 FROM a);",
                "INSERT INTO output (key,a) VALUES (SELECT a FROM " + prefix + ");",
                "SELECT * FROM (SELECT * FROM " + prefix + ");",
                "WITH protected(a) AS (SELECT a FROM " + prefix + ") SELECT a FROM protected;",
                "SELECT * FROM " + prefix + " INTO OUTFILE \"paired.csv\" AS CSV;");
        for (Connection c : Arrays.asList(ordinary, node.admin)) {
          String role = c == ordinary ? "ordinary" : "root";
          for (int i = 0; i < statements.size(); i++) {
            seed(service, prefix);
            String before = service.execute("SELECT * FROM *;").toString();
            report.check(
                "RESERVED/SQL/" + role + "/" + prefix + "/" + i,
                c.sql(statements.get(i)).status.code,
                101,
                before.equals(service.execute("SELECT * FROM *;").toString()));
          }
          for (int operation = 0; operation < 8; operation++) {
            seed(service, prefix);
            List<String> paths = Arrays.asList(prefix + ".a");
            String before = service.execute("SELECT * FROM *;").toString();
            Status status;
            switch (operation) {
              case 0:
                status = c.client.queryData(new QueryDataReq(c.id, paths, 0, 10)).status;
                break;
              case 1:
                status =
                    c.client.aggregateQuery(
                            new AggregateQueryReq(c.id, paths, 0, 10, AggregateType.COUNT))
                        .status;
                break;
              case 2:
                status =
                    c.client.downsampleQuery(
                            new DownsampleQueryReq(c.id, paths, 0, 10, AggregateType.COUNT, 5))
                        .status;
                break;
              case 3:
                status = c.client.lastQuery(new LastQueryReq(c.id, paths, 0)).status;
                break;
              case 4:
                status =
                    c.client.deleteColumns(
                        new DeleteColumnsReq(c.id, Arrays.asList("a.c0", prefix + ".a")));
                break;
              case 5:
                status =
                    c.client.deleteDataInColumns(new DeleteDataInColumnsReq(c.id, paths, 0, 10));
                break;
              case 6:
                String name = "paired-" + UUID.randomUUID() + ".csv";
                // Infer LONG, matching the seeded column; a type conflict is not access denial.
                SqlSecurityAcceptanceIT.upload(
                    c, name, "key,a\n9,4294967296\n".getBytes(StandardCharsets.UTF_8));
                status =
                    c.client.loadCSV(
                            new LoadCSVReq(
                                c.id,
                                "LOAD DATA FROM INFILE \"source.csv\" AS CSV INTO " + prefix + ";",
                                name))
                        .status;
                break;
              default:
                Path csv = node.home.resolve("paired-local.csv");
                Files.write(csv, "key,a\n9,99\n".getBytes(StandardCharsets.UTF_8));
                status =
                    c.sql(
                            "LOAD DATA FROM INFILE \""
                                + csv.toString().replace('\\', '/')
                                + "\" AS CSV INTO "
                                + prefix
                                + ";")
                        .status;
            }
            report.check(
                "RESERVED/RPC/" + role + "/" + prefix + "/" + operation,
                status.code,
                101,
                before.equals(service.execute("SELECT * FROM *;").toString()));
          }
          for (String method :
              Arrays.asList(
                  "insertColumnRecords",
                  "insertNonAlignedColumnRecords",
                  "insertRowRecords",
                  "insertNonAlignedRowRecords")) {
            seed(service, prefix);
            java.lang.reflect.Method rpc =
                Arrays.stream(IService.Iface.class.getDeclaredMethods())
                    .filter(m -> m.getName().equals(method))
                    .findFirst()
                    .get();
            TBase req =
                new PermissionMatrixIT()
                    .insert((Class<? extends TBase>) rpc.getParameterTypes()[0], c.id);
            req.setFieldValue(req.fieldForId(2), Arrays.asList("ordinary.mixed", prefix + ".rpc"));
            boolean rows = method.contains("Row");
            req.setFieldValue(
                req.fieldForId(4),
                rows
                    ? Arrays.asList(ByteBuffer.allocate(16).putLong(0, 91).putLong(8, 92))
                    : Arrays.asList(
                        ByteBuffer.allocate(8).putLong(0, 91),
                        ByteBuffer.allocate(8).putLong(0, 92)));
            req.setFieldValue(
                req.fieldForId(5),
                rows
                    ? Arrays.asList(ByteBuffer.wrap(new byte[] {3}))
                    : Arrays.asList(
                        ByteBuffer.wrap(new byte[] {1}), ByteBuffer.wrap(new byte[] {1})));
            req.setFieldValue(req.fieldForId(6), Arrays.asList(DataType.LONG, DataType.LONG));
            String before = service.execute("SELECT * FROM *;").toString();
            report.check(
                "RESERVED/mixed/" + role + "/" + prefix + "/" + method,
                ((Status) rpc.invoke(c.client, req)).code,
                101,
                before.equals(service.execute("SELECT * FROM *;").toString()));
          }
        }
      }
      service.execute("CLEAR DATA;");
      ReservedPrefixAcceptanceIT.ninety();
      String[] queries = {
        "SELECT * FROM *;",
        "SHOW COLUMNS;",
        "SHOW COLUMNS LIMIT 10 OFFSET 25;",
        "SHOW COLUMNS LIMIT 10 OFFSET 32;",
        "SELECT count(*) FROM *;",
        "SELECT * FROM sys.*;",
        "SELECT c0 FROM *;"
      };
      int[] visible = {32, 32, 7, 0, 32, 2, 1};
      for (int i = 0; i < queries.length; i++)
        report.check(
            "RESERVED/wildcard/SQL/" + i,
            ordinary.execute(queries[i]).getPathsSize(),
            visible[i],
            true);
      report.check(
          "RESERVED/wildcard/count", ordinary.execute("COUNT POINTS;").pointsNum, 32, true);
      for (String pattern : Arrays.asList("*", "in*", "*.c0")) {
        int expected = pattern.equals("*") ? 32 : pattern.equals("in*") ? 0 : 1;
        QueryDataResp query =
            ordinary.client.queryData(new QueryDataReq(ordinary.id, Arrays.asList(pattern), 0, 10));
        ok(query.status);
        report.check(
            "RESERVED/wildcard/queryData/" + pattern, query.getPathsSize(), expected, true);
        AggregateQueryResp agg =
            ordinary.client.aggregateQuery(
                new AggregateQueryReq(
                    ordinary.id, Arrays.asList(pattern), 0, 10, AggregateType.COUNT));
        ok(agg.status);
        report.check(
            "RESERVED/wildcard/aggregateQuery/" + pattern, agg.getPathsSize(), expected, true);
      }
      for (Connection c : Arrays.asList(ordinary, node.admin))
        for (int operation = 0; operation < 7; operation++) {
          service.execute("CLEAR DATA;");
          ReservedPrefixAcceptanceIT.ninety();
          String before = ReservedPrefixAcceptanceIT.reserved();
          switch (operation) {
            case 0:
              c.execute("DELETE FROM * WHERE key<10;");
              break;
            case 1:
              c.execute("DELETE COLUMNS *.c0;");
              break;
            case 2:
              c.execute("DELETE COLUMNS *;");
              break;
            case 3:
              c.execute("CLEAR DATA;");
              break;
            case 4:
              ok(c.client.deleteColumns(new DeleteColumnsReq(c.id, Arrays.asList("in*"))));
              break;
            case 5:
              ok(c.client.deleteColumns(new DeleteColumnsReq(c.id, Arrays.asList("*"))));
              break;
            default:
              ok(
                  c.client.deleteDataInColumns(
                      new DeleteDataInColumnsReq(c.id, Arrays.asList("*"), 0, 10)));
          }
          boolean preserved = before.equals(ReservedPrefixAcceptanceIT.reserved());
          report.check(
              "RESERVED/wildcard/delete/" + (c == ordinary ? "ordinary" : "root") + "/" + operation,
              preserved,
              true,
              preserved);
        }
      seed(service, "sys.blob");
      String file = "header-" + UUID.randomUUID() + ".csv";
      SqlSecurityAcceptanceIT.upload(
          ordinary, file, "key,other.c,blob.c\n2,11,22\n".getBytes(StandardCharsets.UTF_8));
      String before = service.execute("SELECT * FROM *;").toString();
      report.check(
          "RESERVED/csv-header",
          ordinary.client.loadCSV(
                  new LoadCSVReq(
                      ordinary.id, "LOAD DATA FROM INFILE \"source.csv\" AS CSV INTO sys;", file))
              .status
              .code,
          101,
          before.equals(service.execute("SELECT * FROM *;").toString()));
      seed(service, "indagent.t");
      service.execute("INSERT INTO a.t (key,a) VALUES (1,5);");
      service.execute("INSERT INTO dyn (key,p) VALUES (1,\"indagent.t.a\");");
      report.check(
          "RESERVED/value2meta",
          ordinary.sql("SELECT VALUE2META(SELECT p FROM dyn) FROM a, b;").status.code,
          101,
          true);
    }
  }

  static void seed(Connection service, String prefix) throws Exception {
    service.execute("CLEAR DATA;");
    service.execute("INSERT INTO a (key,c0,c1) VALUES (1,11,12);");
    service.execute("INSERT INTO " + prefix + " (key,a) VALUES (1,42);");
  }
}
