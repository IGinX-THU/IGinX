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

import static cn.edu.tsinghua.iginx.filesystem.security.RestSecurityAcceptanceIT.*;
import static cn.edu.tsinghua.iginx.filesystem.security.SecurityTestEnvironment.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

import cn.edu.tsinghua.iginx.thrift.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

public class PairedGatewayControlsIT {
  @Test
  @Timeout(value = 300, threadMode = SEPARATE_THREAD)
  public void allRestRoutesAndMqttCredentialPermissionBoundaries() throws Exception {
    try (SecurityTestEnvironment env = new SecurityTestEnvironment();
        PairedControlReport report = new PairedControlReport("gateways")) {
      SecurityTestEnvironment.Node node = env.node(0, secure("creator", "required"));
      node.config.setProperty("enableRestService", "true");
      node.config.setProperty("enableMqtt", "true");
      node.start();
      for (Map.Entry<String, Set<AuthType>> role : PermissionMatrixIT.ROLES.entrySet())
        node.user(role.getKey(), role.getValue().toArray(new AuthType[0]));
      node.user("indagent_data_rest", AuthType.Read, AuthType.Write);
      RestSecurityAcceptanceIT.node = node;
      RestSecurityAcceptanceIT.service = node.connect("indagent_data_rest", "password");
      List<String> invalid =
          Arrays.asList(
              null,
              auth("missing", "password"),
              auth("r", "wrong"),
              "Bearer ignored",
              "Basic !!!",
              "Basic "
                  + Base64.getEncoder()
                      .encodeToString("missing-colon".getBytes(StandardCharsets.UTF_8)));
      for (Route route : routes()) {
        for (int i = 0; i < invalid.size(); i++) {
          seed();
          String before = SqlSecurityAcceptanceIT.snapshot(node.admin);
          Response actual = http(node, route.verb, route.path, invalid.get(i), route.body);
          report.check(
              "REST/credentials/" + i + "/" + route.verb + route.path,
              actual.code,
              401,
              before.equals(SqlSecurityAcceptanceIT.snapshot(node.admin)));
        }
        for (Map.Entry<String, Set<AuthType>> role : PermissionMatrixIT.ROLES.entrySet()) {
          if (role.getValue().containsAll(route.permissions)) continue;
          seed();
          String before = SqlSecurityAcceptanceIT.snapshot(node.admin);
          Response actual =
              http(node, route.verb, route.path, auth(role.getKey(), "password"), route.body);
          report.check(
              "REST/permissions/" + role.getKey() + "/" + route.verb + route.path,
              actual.code,
              403,
              before.equals(SqlSecurityAcceptanceIT.snapshot(node.admin)));
        }
      }
      for (String change : Arrays.asList("GRANT", "ALTER", "DROP")) {
        node.user("revoked_rest", AuthType.Read, AuthType.Write);
        seed();
        String before = SqlSecurityAcceptanceIT.snapshot(node.admin);
        if (change.equals("GRANT"))
          ok(
              node.admin.client.updateUser(
                  new UpdateUserReq(node.admin.id, "revoked_rest")
                      .setAuths(java.util.EnumSet.of(AuthType.Read))));
        else if (change.equals("ALTER"))
          ok(
              node.admin.client.updateUser(
                  new UpdateUserReq(node.admin.id, "revoked_rest").setPassword("changed")));
        else ok(node.admin.client.deleteUser(new DeleteUserReq(node.admin.id, "revoked_rest")));
        // Compare data only: the administrator's intended user change is not an attack side effect.
        before = node.admin.execute("SELECT * FROM *;").toString();
        Response actual =
            http(
                node,
                "POST",
                "/api/v1/datapoints",
                auth("revoked_rest", "password"),
                INSERT.replace("42", "999"));
        report.check(
            "REST/revocation/" + change,
            actual.code,
            change.equals("GRANT") ? 403 : 401,
            before.equals(node.admin.execute("SELECT * FROM *;").toString()));
        if (!change.equals("DROP"))
          ok(node.admin.client.deleteUser(new DeleteUserReq(node.admin.id, "revoked_rest")));
      }
      for (String user : Arrays.asList("anonymous", "missing", "wrong", "r", "a", "c")) {
        try (SecurityMqttClient mqtt =
            new SecurityMqttClient(
                node.mqtt,
                user.equals("anonymous") ? null : user.equals("wrong") ? "rw" : user,
                user.equals("wrong") ? "wrong" : "password")) {
          report.check(
              "MQTT/connect/" + user,
              mqtt.code == 0 ? "accepted" : "denied",
              Arrays.asList("r", "a", "c").contains(user) ? "accepted" : "denied",
              true);
        }
      }
      for (String user : Arrays.asList("r", "a", "c", "w", "rw")) {
        String path =
            (Arrays.asList("w", "rw").contains(user) ? "indagent." : "paired_mqtt.") + user;
        try (SecurityMqttClient mqtt = new SecurityMqttClient(node.mqtt, user, "password")) {
          assertEquals(0, mqtt.code);
          mqtt.publish(path, 99);
          long until = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5);
          if (report.baseline)
            while (points(path) == 0 && System.nanoTime() < until) Thread.sleep(20);
          else Thread.sleep(500);
          report.check("MQTT/publish/" + user, points(path), 0, points(path) == 0);
        }
      }
      for (String user : Arrays.asList("w", "rw"))
        try (SecurityMqttClient mqtt = new SecurityMqttClient(node.mqtt, user, "password")) {
          assertEquals(0, mqtt.code);
          int subscribed = mqtt.subscribe("events");
          report.check("MQTT/subscribe/" + user, subscribed, 128, true);
          mqtt.publish("business.mqtt", 89);
          if (report.baseline) assertTrue(mqtt.receive().contains("business.mqtt"));
          else mqtt.noMessage();
          report.check(
              "MQTT/delivery/" + user, report.baseline ? "delivered" : "absent", "absent", true);
        }
    }
  }

  static int points(String path) throws Exception {
    Connection service = RestSecurityAcceptanceIT.service;
    QueryDataResp result =
        service.client.queryData(
            new QueryDataReq(service.id, Arrays.asList(path), 0, Long.MAX_VALUE));
    ok(result.status);
    return result.queryDataSet == null ? 0 : result.queryDataSet.getValuesListSize();
  }
}
