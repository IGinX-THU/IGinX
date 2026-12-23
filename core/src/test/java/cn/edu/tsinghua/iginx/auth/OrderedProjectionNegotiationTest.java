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
package cn.edu.tsinghua.iginx.auth;

import static org.junit.Assert.*;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.Result;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.metadata.entity.UserMeta;
import cn.edu.tsinghua.iginx.resource.QueryResourceManager;
import cn.edu.tsinghua.iginx.thrift.AuthType;
import cn.edu.tsinghua.iginx.thrift.OpenSessionReq;
import cn.edu.tsinghua.iginx.thrift.OpenSessionResp;
import cn.edu.tsinghua.iginx.thrift.UserType;
import cn.edu.tsinghua.iginx.utils.RpcUtils;
import cn.edu.tsinghua.iginx.utils.SnowFlakeUtils;
import java.util.Collections;
import java.util.EnumSet;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.junit.BeforeClass;
import org.junit.Test;

public class OrderedProjectionNegotiationTest {
  private final UserMeta user =
      new UserMeta("reader", "password", UserType.OrdinaryUser, EnumSet.of(AuthType.Read));

  @BeforeClass
  public static void init() {
    SnowFlakeUtils.init(0);
  }

  private OpenSessionReq request() {
    return new OpenSessionReq().setUsername(user.getUsername()).setPassword(user.getPassword());
  }

  private OpenSessionResp negotiate(SessionManager sessions, OpenSessionReq request)
      throws Exception {
    OpenSessionReq decoded = new OpenSessionReq();
    new TDeserializer().deserialize(decoded, new TSerializer().serialize(request));
    OpenSessionResp response = new OpenSessionResp();
    new TDeserializer()
        .deserialize(response, new TSerializer().serialize(sessions.openSession(decoded)));
    assertEquals(RpcUtils.SUCCESS.code, response.getStatus().code);
    assertTrue(response.isSetSupportsOrderedProjection());
    assertTrue(sessions.isValidSession(response.getSessionId()));
    return response;
  }

  @Test
  public void onlyExplicitOptInEnablesOrderedProjectionForThatSession() throws Exception {
    for (boolean secure : new boolean[] {false, true}) {
      SessionManager sessions = new SessionManager(name -> user, secure);
      OpenSessionResp legacy = negotiate(sessions, request());
      OpenSessionResp modern = negotiate(sessions, request().setSupportsOrderedProjection(true));
      OpenSessionResp disabled = negotiate(sessions, request().setSupportsOrderedProjection(false));
      assertFalse(legacy.isSupportsOrderedProjection());
      assertTrue(modern.isSupportsOrderedProjection());
      assertFalse(disabled.isSupportsOrderedProjection());
      assertFalse(sessions.supportsOrderedProjection(legacy.getSessionId()));
      assertTrue(sessions.supportsOrderedProjection(modern.getSessionId()));
      assertFalse(sessions.supportsOrderedProjection(disabled.getSessionId()));
      sessions.closeSession(modern.getSessionId());
      assertFalse(sessions.supportsOrderedProjection(modern.getSessionId()));
      assertTrue(sessions.isValidSession(legacy.getSessionId()));
      assertTrue(sessions.isValidSession(disabled.getSessionId()));
    }
  }

  @Test
  public void failedAuthenticationNeverNegotiatesOrCreatesASession() {
    for (boolean secure : new boolean[] {false, true}) {
      SessionManager sessions = new SessionManager(name -> user, secure);
      OpenSessionResp response =
          sessions.openSession(request().setSupportsOrderedProjection(true).setPassword("wrong"));
      assertEquals(RpcUtils.WRONG_USERNAME_OR_PASSWORD.code, response.getStatus().code);
      assertEquals(0L, response.getSessionId());
      assertFalse(response.isSetSupportsOrderedProjection());
      assertFalse(sessions.supportsOrderedProjection(0));
      assertTrue(sessions.getSessionIds().isEmpty());
    }
  }

  @Test
  public void closeAndRevocationReleaseCapabilityAndCursorTogether() throws Exception {
    QueryResourceManager queries = QueryResourceManager.getInstance();
    for (boolean secure : new boolean[] {false, true}) {
      SessionManager sessions = new SessionManager(name -> user, secure);
      long id = negotiate(sessions, request().setSupportsOrderedProjection(true)).getSessionId();
      RequestContext context = new RequestContext(id);
      AtomicInteger closed = new AtomicInteger();
      Result result = new Result(RpcUtils.SUCCESS);
      result.setResultStream(
          new Table(Header.EMPTY_HEADER, Collections.emptyList()) {
            @Override
            public void close() {
              closed.incrementAndGet();
            }
          });
      context.setResult(result);
      queries.registerQuery(context.getId(), context);
      try {
        if (secure) {
          sessions.invalidateUser(user.getUsername(), null);
        } else {
          sessions.closeSession(id);
        }
        assertFalse(sessions.supportsOrderedProjection(id));
        assertNull(queries.getQuery(context.getId()));
        assertEquals(1, closed.get());
      } finally {
        queries.releaseQuery(context.getId());
      }
    }
  }
}
