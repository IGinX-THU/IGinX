#
# IGinX - the polystore system with high performance
# Copyright (C) Tsinghua University
# TSIGinX@gmail.com
#
# This program is free software; you can redistribute it and/or
# modify it under the terms of the GNU Lesser General Public
# License as published by the Free Software Foundation; either
# version 3 of the License, or (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
# Lesser General Public License for more details.
#
# You should have received a copy of the GNU Lesser General Public
# License along with this program; if not, write to the Free Software
# Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301, USA.
#
"""Observe diagnostic restart recovery without retrying the failed assertion."""

import json
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path("session_py/iginx").resolve()))
from iginx_pyclient.thrift.rpc.IService import Client
from iginx_pyclient.thrift.rpc.ttypes import GetClusterInfoReq, OpenSessionReq, CloseSessionReq
from thrift.protocol.TBinaryProtocol import TBinaryProtocol
from thrift.transport.TSocket import TSocket

started = time.monotonic()
while time.monotonic() - started < 150:
    for port in (6888, 6889):
        transport = TSocket("127.0.0.1", port)
        transport.setTimeout(3000)
        try:
            transport.open()
            client = Client(TBinaryProtocol(transport))
            session = client.openSession(OpenSessionReq("root", "root"))
            info = client.getClusterInfo(GetClusterInfoReq(session.sessionId))
            print(json.dumps({"elapsed": time.monotonic() - started, "port": port,
                              "storages": [{"id": s.id, "port": s.port,
                                            "connectable": s.connectable}
                                           for s in info.storageEngineInfos]}), flush=True)
            client.closeSession(CloseSessionReq(session.sessionId))
        except Exception as error:
            print(json.dumps({"elapsed": time.monotonic() - started,
                              "port": port, "error": str(error)}), flush=True)
        finally:
            transport.close()
    time.sleep(5)
