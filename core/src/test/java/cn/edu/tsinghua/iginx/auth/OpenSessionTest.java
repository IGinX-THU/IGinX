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

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.engine.physical.memory.execute.Table;
import cn.edu.tsinghua.iginx.engine.shared.RequestContext;
import cn.edu.tsinghua.iginx.engine.shared.Result;
import cn.edu.tsinghua.iginx.engine.shared.data.read.Header;
import cn.edu.tsinghua.iginx.metadata.entity.UserMeta;
import cn.edu.tsinghua.iginx.resource.QueryResourceManager;
import cn.edu.tsinghua.iginx.thrift.AuthType;
import cn.edu.tsinghua.iginx.thrift.IService;
import cn.edu.tsinghua.iginx.thrift.OpenSessionReq;
import cn.edu.tsinghua.iginx.thrift.OpenSessionResp;
import cn.edu.tsinghua.iginx.thrift.UserType;
import cn.edu.tsinghua.iginx.thrift.rpcConstants;
import cn.edu.tsinghua.iginx.utils.RpcUtils;
import cn.edu.tsinghua.iginx.utils.SnowFlakeUtils;
import java.lang.reflect.Proxy;
import java.util.Collections;
import java.util.EnumSet;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.thrift.TApplicationException;
import org.apache.thrift.TException;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.transport.TMemoryBuffer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class OpenSessionTest {
  private final UserMeta user =
      new UserMeta("reader", "password", UserType.OrdinaryUser, EnumSet.of(AuthType.Read));

  @BeforeAll
  public static void init() {
    SnowFlakeUtils.init(0);
  }

  private OpenSessionReq request() {
    return new OpenSessionReq().setUsername(user.getUsername()).setPassword(user.getPassword());
  }

  /** Sends one login through the real protocol. The server never gets past the version check. */
  private static void open(OpenSessionReq request) throws TException {
    TMemoryBuffer sent = new TMemoryBuffer(256);
    TMemoryBuffer received = new TMemoryBuffer(256);
    IService.Client client =
        new IService.Client(new TBinaryProtocol(received), new TBinaryProtocol(sent));
    client.send_openSession(request);
    IService.Iface server =
        (IService.Iface)
            Proxy.newProxyInstance(
                IService.class.getClassLoader(),
                new Class<?>[] {IService.Iface.class},
                (proxy, method, args) -> {
                  assertEquals("openSession", method.getName());
                  SessionManager.checkProtocolVersion((OpenSessionReq) args[0]);
                  return new OpenSessionResp(RpcUtils.SUCCESS);
                });
    new IService.Processor<>(server)
        .process(new TBinaryProtocol(sent), new TBinaryProtocol(received));
    client.recv_openSession();
  }

  @Test
  public void clientOfAnotherVersionIsRefusedWithAReasonItCanShow() throws Exception {
    open(request().setProtocolVersion(rpcConstants.PROTOCOL_VERSION));
    // The first is what every client released so far sends.
    for (OpenSessionReq other :
        new OpenSessionReq[] {
          request(), request().setProtocolVersion(rpcConstants.PROTOCOL_VERSION + 1)
        }) {
      TApplicationException refused = assertThrows(TApplicationException.class, () -> open(other));
      assertTrue(refused.getMessage().contains("Client version mismatch"), refused.getMessage());
    }
  }

  @Test
  public void failedAuthenticationNeverCreatesASession() {
    for (boolean secure : new boolean[] {false, true}) {
      SessionManager sessions = new SessionManager(name -> user, secure);
      OpenSessionResp response = sessions.openSession(request().setPassword("wrong"));
      assertEquals(RpcUtils.WRONG_USERNAME_OR_PASSWORD.code, response.getStatus().code);
      assertEquals(0L, response.getSessionId());
      assertTrue(sessions.getSessionIds().isEmpty());
    }
  }

  @Test
  public void closeAndRevocationReleaseTheCursor() {
    QueryResourceManager queries = QueryResourceManager.getInstance();
    for (boolean secure : new boolean[] {false, true}) {
      SessionManager sessions = new SessionManager(name -> user, secure);
      long id = sessions.openSession(request()).getSessionId();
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
        assertFalse(sessions.isValidSession(id));
        assertNull(queries.getQuery(context.getId()));
        assertEquals(1, closed.get());
      } finally {
        queries.releaseQuery(context.getId());
      }
    }
  }
}
