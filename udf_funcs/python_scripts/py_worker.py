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
# You should have received a copy of the GNU Lesser General Public License
# along with this program; if not, write to the Free Software Foundation,
# Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301, USA.
#

import os
import socket
import sys
import threading
import pyarrow as pa
from concurrent.futures.thread import ThreadPoolExecutor

from class_loader import load_class
from constant import Status

# BatchData/ArrowReader use this schema marker; pandas does not propagate Arrow metadata.
ROW_KEY_INDEX = b"iginx.row_key_index"


def main(argv):
    if len(argv) != 4:
        print("arguments len must be 4.")
        exit()
    worker = Worker(argv[1], argv[2], int(argv[3]))
    worker.send_auth_msg()
    worker.run()
    pass


class Worker(threading.Thread):
    def __init__(self, file_name, clazz_name, sender_port, host="127.0.0.1",
                 link_size=5, read_size=1024 * 1024, encoding='utf-8'):
        threading.Thread.__init__(self)
        self._status = Status.SUCCESS
        self._file_name = file_name
        self._clazz_name = clazz_name
        self._sender_port = sender_port
        self._host = host
        self._link_size = link_size
        self._read_size = read_size
        self._encoding = encoding
        self._pid = os.getpid()
        try:
            self._receiver = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        except socket.error as e:
            self._status = Status.FAIL_TO_CREATE_SOCKET
            print("Failed to create socket. Error: %s" % e)
        try:
            self._receiver.bind((host, 0))
        except socket.error as e:
            self._status = Status.FAIL_TO_BIND_ADDR
            print("Failed to bind address. Error: %s" % e)

        self._receive_port = self._receiver.getsockname()[1]
        self._receiver.listen(5)
        self._pool = ThreadPoolExecutor(max_workers=self._link_size)

        # load class by name
        self._clazz, success = load_class(file_name, clazz_name)
        if not success:
            self._status = Status.FAIL_TO_LOAD_CLASS
        pass

    def run(self):
        while True:
            # 获取一个客户端连接
            client, addr = self._receiver.accept()
            print("socket address:%s" % str(addr))
            try:
                self._pool.submit(self.process_msg, client)
            except Exception as e:
                print("Failed to submit a new task: %s" % e)
        pass

    def send_auth_msg(self):
        """
        send the auth info like listen port and pid to the JVM
        """
        sender = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sender.connect((self._host, self._sender_port))
        conn_file = sender.makefile(mode="wb")

        # get the pid and py port
        print("python worker pid is", self._pid)
        print("python worker port is", self._receive_port)
        print("python worker status is", self._status)
        data = [pa.array([self._pid]), pa.array([self._receive_port]), pa.array([int(self._status)])]
        batch = pa.record_batch(data, names=["pid", "port", "status"])

        try:
            with pa.ipc.new_stream(conn_file, batch.schema) as writer:
                writer.write_batch(batch)
            sender.close()
        except Exception as e:
            print("Failed to send auth msg: %s" % e)
        pass

    def process_msg(self, client):
        conn_file = client.makefile(mode="rb")
        reader = pa.ipc.RecordBatchStreamReader(conn_file)
        table = reader.read_all()

        key_index = (table.schema.metadata or {}).get(ROW_KEY_INDEX)
        # Arrow's pandas adapter can reject duplicate field names. Convert by ordinal.
        df = table.rename_columns([str(i) for i in range(table.num_columns)]).to_pandas()
        df.columns = table.column_names
        conn_file.close()
        client.close()

        # user define logic
        ret = self._clazz.transform(df)

        self.send_msg(ret, key_index)
        pass

    def send_msg(self, df, key_index):
        sender = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sender.connect((self._host, self._sender_port))
        conn_file = sender.makefile(mode="wb")

        names = df.columns.values.tolist()
        batch = pa.record_batch([pa.array(df.iloc[:, i]) for i in range(len(names))], names=names)
        if key_index is not None:
            # Only an input key can survive; ordinary aliases were escaped before crossing IPC.
            keep_key = key_index == b"0" and names and names[0] == "key"
            batch = batch.replace_schema_metadata({ROW_KEY_INDEX: b"0" if keep_key else b"-1"})
        try:
            with pa.ipc.new_stream(conn_file, batch.schema) as writer:
                writer.write_batch(batch)
            sender.close()
        except Exception as e:
            print("Failed to send msg: %s" % e)
        pass


if __name__ == "__main__":
    main(sys.argv)
