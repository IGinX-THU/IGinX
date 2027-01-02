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
package cn.edu.tsinghua.iginx.metadata;

import cn.edu.tsinghua.iginx.metadata.entity.IginxMeta;
import cn.edu.tsinghua.iginx.thrift.GetReplicaNumReq;
import cn.edu.tsinghua.iginx.thrift.IService;
import cn.edu.tsinghua.iginx.thrift.OpenSessionReq;
import cn.edu.tsinghua.iginx.thrift.OpenSessionResp;
import cn.edu.tsinghua.iginx.thrift.rpcConstants;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.transport.TSocket;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Asks the other nodes whether they answer, over one connection per node that stays open.
 *
 * <p>The server of a node starts a thread for every connection it accepts, and keeps the first
 * {@code minThriftWorkerThreadNum} of them for good. A round that opened a session with every peer
 * and closed it again cost each peer one such thread per round and asking node until that number
 * was reached, and a login each time. So the connection of the first round is kept, and a round
 * sends one small request over it. A connection that fails is closed and opened anew in the same
 * round: the peer may have been restarted.
 *
 * <p>Whatever the peer replies counts, a refusal as well: the question is whether its server gets
 * to this node's requests, not what this node may do there. A peer that takes longer than the given
 * time for a reply has not answered.
 */
final class PeerProbe implements Predicate<IginxMeta> {

  private static final Logger LOGGER = LoggerFactory.getLogger(PeerProbe.class);

  /** An open connection to a peer. */
  interface Link {
    /** Returns once the peer has replied to one request. */
    void ask() throws Exception;

    void close();
  }

  interface Opener {
    /** Connects to the peer; returns once it has replied to the first request. */
    Link open(IginxMeta peer) throws Exception;
  }

  private static final class Held {
    final String address;
    final Link link;

    Held(String address, Link link) {
      this.address = address;
      this.link = link;
    }
  }

  private final Opener opener;
  private final Map<Long, Held> links = new ConcurrentHashMap<>();

  /** @param answerMillis how long a peer may take to accept the connection and for each reply */
  PeerProbe(int answerMillis) {
    this(peer -> new SessionLink(peer, answerMillis));
  }

  PeerProbe(Opener opener) {
    this.opener = opener;
  }

  private static String addressOf(IginxMeta peer) {
    return peer.getIp() + ":" + peer.getPort();
  }

  /** Whether the peer answers. One caller at a time for each peer. */
  @Override
  public boolean test(IginxMeta peer) {
    Held held = links.get(peer.getId());
    if (held != null) {
      if (held.address.equals(addressOf(peer))) {
        try {
          held.link.ask();
          return true;
        } catch (Exception e) {
          LOGGER.info("iginx {} did not answer over the open connection: {}", peer.getId(), e + "");
        }
      }
      if (links.remove(peer.getId(), held)) {
        held.link.close();
      }
    }
    try {
      Link link = opener.open(peer);
      Held last = links.put(peer.getId(), new Held(addressOf(peer), link));
      if (last != null) {
        last.link.close();
      }
      return true;
    } catch (Exception e) {
      LOGGER.info(
          "open session of iginx(id = {} ,ip = {} , port = {}) failed, because: ",
          peer.getId(),
          peer.getIp(),
          peer.getPort(),
          e);
      return false;
    }
  }

  /** The peer left the cluster: its connection is of no more use. */
  void forget(long id) {
    Held held = links.remove(id);
    if (held != null) {
      held.link.close();
    }
  }

  /** How many connections are open now. */
  int open() {
    return links.size();
  }

  /**
   * A session with the peer, opened the way a client opens one. The requests go straight to the
   * service, not through {@code Session}: that one has no time limit, follows redirections to other
   * nodes, and turns a refusal into the same exception as a broken connection.
   */
  private static final class SessionLink implements Link {

    private final TSocket socket;
    private final IService.Client client;
    private final long sessionId;

    SessionLink(IginxMeta peer, int answerMillis) throws Exception {
      socket = new TSocket(peer.getIp(), peer.getPort(), answerMillis);
      try {
        socket.open();
        client = new IService.Client(new TBinaryProtocol(socket));
        OpenSessionReq req = new OpenSessionReq();
        req.setUsername(peer.iginxMetaInfo().getUser());
        req.setPassword(peer.iginxMetaInfo().getPassword());
        // a server refuses a client that does not name the version of the protocol
        req.setProtocolVersion(rpcConstants.PROTOCOL_VERSION);
        OpenSessionResp resp = client.openSession(req);
        sessionId = resp.getSessionId();
      } catch (Exception | Error e) {
        socket.close();
        throw e;
      }
    }

    @Override
    public void ask() throws Exception {
      client.getReplicaNum(new GetReplicaNumReq(sessionId));
    }

    @Override
    public void close() {
      // Without a word to the peer: the connection may be broken, and this may be called
      // while a request waits for its reply, which the closed socket ends. The peer keeps the
      // session in its list: one entry for each connection that was given up.
      socket.close();
    }
  }
}
