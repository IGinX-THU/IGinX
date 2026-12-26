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

"""
Tests of the session that need no IGinX: requests are sent to a thrift server in this process that records them.
Run with: python -m unittest discover -s session_py/tests
"""

import io
import os
import sys
import tempfile
import threading
import unittest
import zipfile
from pathlib import Path
from unittest import mock

from thrift.protocol import TBinaryProtocol
from thrift.server import TServer
from thrift.transport import TSocket, TTransport

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "session_py" / "iginx"))

from iginx_pyclient.session import Session
from iginx_pyclient.thrift.rpc import IService
from iginx_pyclient.thrift.rpc.ttypes import *
from iginx_pyclient.utils.bitmap import Bitmap
from iginx_pyclient.utils.byte_utils import BytesParser, get_long_array, row_values_to_bytes, timestamps_to_bytes
from iginx_pyclient.utils.transform_yaml import load_transform_job

OK = Status(code=200)
TRANSFORM_YAML_DIR = REPO_ROOT / "test" / "src" / "test" / "resources" / "transform"


class FakeIginx(object):
    """Answers each RPC with the response, or the function of the request, that a test set for it."""

    def __init__(self):
        self.requests = []
        self.responses = {
            "openSession": OpenSessionResp(status=OK, sessionId=id(self)),
            "closeSession": OK,
        }
        transport = TSocket.TServerSocket("127.0.0.1", 0)
        transport.listen()
        self.port = transport.handle.getsockname()[1]
        transport.listen = lambda: None
        self.transport = transport
        server = TServer.TThreadedServer(IService.Processor(self), transport, TTransport.TTransportFactoryBase(),
                                         TBinaryProtocol.TBinaryProtocolFactory(), daemon=True)
        threading.Thread(target=server.serve, daemon=True).start()

    def __getattr__(self, rpc):
        def handle(req):
            self.requests.append((rpc, req))
            resp = self.responses[rpc]
            return resp(req) if callable(resp) else resp

        return handle

    def get_requests(self, rpc):
        return [req for name, req in self.requests if name == rpc]


class SessionTest(unittest.TestCase):

    def setUp(self):
        self.iginx = FakeIginx()
        self.session = Session("127.0.0.1", self.iginx.port)
        self.session.open()
        self.addCleanup(self.session.close)

    def request(self, rpc):
        requests = self.iginx.get_requests(rpc)
        self.assertEqual(1, len(requests))
        return requests[0]


class ConnectionTest(SessionTest):

    def redirect_to(self, iginx):
        return Status(code=300, message=f"127.0.0.1:{iginx.port}")

    def test_getters(self):
        self.assertEqual("127.0.0.1", self.session.get_host())
        self.assertEqual(self.iginx.port, self.session.get_port())
        self.assertEqual("root", self.session.get_username())
        self.assertEqual("root", self.session.get_password())
        self.assertEqual(id(self.iginx), self.session.get_session_id())
        self.assertFalse(self.session.is_closed())
        self.session.close()
        self.assertTrue(self.session.is_closed())

    def test_failed_open_leaves_session_closed(self):
        self.iginx.responses["openSession"] = OpenSessionResp(status=Status(code=100, message="wrong password"))
        session = Session("127.0.0.1", self.iginx.port)
        with self.assertLogs("IginX", "ERROR"):
            session.open()
        self.assertTrue(session.is_closed())

    def test_redirect_when_opening(self):
        entry = FakeIginx()
        entry.responses["openSession"] = OpenSessionResp(status=self.redirect_to(self.iginx))
        session = Session("127.0.0.1", entry.port)
        session.open()
        self.addCleanup(session.close)
        self.assertEqual(self.iginx.port, session.get_port())
        self.assertEqual(id(self.iginx), session.get_session_id())

    def test_redirect_request(self):
        target = FakeIginx()
        self.iginx.responses["getReplicaNum"] = GetReplicaNumResp(status=self.redirect_to(target))
        target.responses["getReplicaNum"] = GetReplicaNumResp(status=OK, replicaNum=2)

        self.assertEqual(2, self.session.get_replica_num())
        self.assertEqual(target.port, self.session.get_port())
        self.assertEqual(1, len(self.iginx.get_requests("closeSession")))
        # the request must be sent in the session of the new IGinX
        self.assertEqual(id(target), target.get_requests("getReplicaNum")[0].sessionId)

    def test_endless_redirect(self):
        self.iginx.responses["getReplicaNum"] = GetReplicaNumResp(status=self.redirect_to(self.iginx))
        with self.assertRaisesRegex(RuntimeError, "too many redirects"):
            self.session.get_replica_num()

    def test_invalid_redirect(self):
        self.iginx.responses["getReplicaNum"] = GetReplicaNumResp(status=Status(code=300, message="nowhere"))
        with self.assertRaisesRegex(RuntimeError, "unexpected redirect address nowhere"):
            self.session.get_replica_num()

    def test_share_session_between_threads(self):
        def query(req):
            keys = timestamps_to_bytes([req.startKey])
            return QueryDataResp(status=OK, paths=["a.a"], dataTypeList=[DataType.LONG], queryDataSet=QueryDataSet(
                keys, [row_values_to_bytes([req.startKey], [DataType.LONG])], [b"\x01"]))

        self.iginx.responses["queryData"] = query
        errors = []

        def run(offset):
            try:
                for key in range(offset, offset + 50):
                    self.assertEqual([[key]], self.session.query(["a.a"], key, key + 1).get_values())
            except BaseException as e:
                errors.append(e)

        threads = [threading.Thread(target=run, args=(i * 1000,)) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual([], errors)


class DataTest(SessionTest):
    PARTIAL_SUCCESS = Status(code=204, message="The query results contain overlapped keys.")

    def test_partially_successful_query_has_result(self):
        self.iginx.responses["queryData"] = QueryDataResp(
            status=self.PARTIAL_SUCCESS, paths=["a.a"], dataTypeList=[DataType.LONG],
            queryDataSet=QueryDataSet(timestamps_to_bytes([1]), [row_values_to_bytes([2], [DataType.LONG])], [b"\x01"]))
        with self.assertLogs("IginX", "WARNING") as logs:
            dataset = self.session.query(["a.a"], 0, 10)
        self.assertEqual([[2]], dataset.get_values())
        self.assertIn("overlapped keys", logs.output[0])

    def test_warning_of_statement(self):
        self.iginx.responses["executeStatement"] = ExecuteStatementResp(
            status=self.PARTIAL_SUCCESS, type=SqlType.Query, queryId=1, columns=[], dataTypeList=[],
            queryDataSet=QueryDataSetV2([], []), warningMsg=self.PARTIAL_SUCCESS.message)
        with self.assertLogs("IginX", "WARNING"):
            dataset = self.session.execute_statement("select * from a;")
        self.assertEqual(self.PARTIAL_SUCCESS.message, dataset.get_warning_msg())

    def test_partially_failed_command_is_an_error(self):
        self.iginx.responses["removeStorageEngine"] = self.PARTIAL_SUCCESS
        with self.assertRaises(RuntimeError):
            self.session.remove_storage_engine("127.0.0.1", 6670)

    def test_insert_columns(self):
        inserts = {
            "insertColumnRecords": self.session.insert_column_records,
            "insertNonAlignedColumnRecords": self.session.insert_non_aligned_column_records,
        }
        # both orders are cycles of length 3, for which a permutation differs from its inverse
        paths = ["a.c", "a.a", "a.b"]
        values_list = [[30, 10, None], [b"\xff3", "1", None], [3.5, 1.5, 2.5]]
        types = [DataType.LONG, DataType.BINARY, DataType.DOUBLE]
        tags_list = [{"k": "c"}, {"k": "a"}, {"k": "b"}]
        expected = {"a.a": [b"1", None, b"\xff3"], "a.b": [1.5, 2.5, 3.5], "a.c": [10, None, 30]}

        for rpc, insert in inserts.items():
            with self.subTest(rpc):
                self.iginx.responses[rpc] = OK
                insert(paths, [3, 1, 2], values_list, types, tags_list, TimePrecision.MS)

                req = self.request(rpc)
                self.assertEqual(["a.a", "a.b", "a.c"], req.paths)
                self.assertEqual([{"k": "a"}, {"k": "b"}, {"k": "c"}], req.tagsList)
                self.assertEqual([1, 2, 3], get_long_array(req.keys))
                self.assertEqual(TimePrecision.MS, req.timePrecision)
                actual = {}
                for path, type, values, bits in zip(req.paths, req.dataTypeList, req.valuesList, req.bitmapList):
                    parser, bitmap = BytesParser(values), Bitmap(3, bits)
                    actual[path] = [parser.next(type) if bitmap.get(i) else None for i in range(3)]
                self.assertEqual(expected, actual)
                # the arguments of the caller must stay usable
                self.assertEqual([[30, 10, None], [b"\xff3", "1", None], [3.5, 1.5, 2.5]], values_list)

    def test_insert_rows_with_time_precision(self):
        inserts = {
            "insertRowRecords": self.session.insert_row_records,
            "insertNonAlignedRowRecords": self.session.insert_non_aligned_row_records,
        }
        for rpc, insert in inserts.items():
            with self.subTest(rpc):
                self.iginx.responses[rpc] = OK
                insert(["a.a"], [1], [[1]], [DataType.LONG], timePrecision=TimePrecision.S)
                self.assertEqual(TimePrecision.S, self.request(rpc).timePrecision)

    def test_tags(self):
        dataset = {"status": OK, "paths": [], "dataTypeList": [], "queryDataSet": QueryDataSet(b"", [], [])}
        self.iginx.responses.update({
            "queryData": QueryDataResp(**dataset),
            "lastQuery": LastQueryResp(**dataset),
            "downsampleQuery": DownsampleQueryResp(**dataset),
            "aggregateQuery": AggregateQueryResp(status=OK, paths=[], dataTypeList=[], valuesList=b""),
            "deleteColumns": OK,
            "deleteDataInColumns": OK,
        })
        s = self.session
        count = AggregateType.COUNT
        calls = {
            "queryData": lambda **kw: s.query(["a.*"], 0, 10, **kw),
            "lastQuery": lambda **kw: s.last_query(["a.*"], 0, **kw),
            "downsampleQuery": lambda **kw: s.downsample_query_no_interval(["a.*"], count, 5, **kw),
            "aggregateQuery": lambda **kw: s.aggregate_query(["a.*"], 0, 10, count, **kw),
            "deleteColumns": lambda **kw: s.batch_delete_time_series(["a.*"], **kw),
            "deleteDataInColumns": lambda **kw: s.batch_delete_data(["a.*"], 0, 10, **kw),
        }
        tags_list = [{"k1": ["v1", "v2"]}, {"k2": ["v3"]}]
        for rpc, call in calls.items():
            with self.subTest(rpc):
                call()
                call(tags_list=[])
                call(tags_list=tags_list)
                self.assertEqual([None, None, tags_list], [req.tagsList for req in self.iginx.get_requests(rpc)])
                if rpc.startswith("delete"):
                    call(tags_list=tags_list, tag_filter_type=TagFilterType.Precise)
                    self.assertEqual(TagFilterType.Precise, self.iginx.get_requests(rpc)[-1].filterType)

    def test_load_csv(self):
        uploaded = {}

        def upload(req):
            chunk = req.fileChunk
            uploaded.setdefault(chunk.fileName, bytearray())[chunk.offset:] = chunk.data
            return OK

        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "a.csv")
            content = os.urandom(1024 * 1024 + 7)
            Path(path).write_bytes(content)
            self.iginx.responses.update({
                "executeSql": ExecuteSqlResp(status=OK, type=SqlType.LoadCsv, loadCsvPath=path),
                "uploadFileChunk": upload,
                "loadCSV": LoadCSVResp(status=OK, columns=["a.a"], recordsNum=3),
            })
            resp = self.session.load_csv("LOAD DATA ...;")
        self.assertEqual(3, resp.recordsNum)
        self.assertEqual({self.request("loadCSV").csvFileName: content}, uploaded)

    def test_remove_storage_engine(self):
        self.iginx.responses["removeStorageEngine"] = OK
        self.session.remove_storage_engine("127.0.0.1", 6670, "schema", "data", for_all_iginx=True)
        req = self.request("removeStorageEngine")
        self.assertEqual([RemovedStorageEngineInfo("127.0.0.1", 6670, "schema", "data")],
                         req.removedStorageEngineInfoList)
        self.assertTrue(req.forAllIginx)

    def test_curve_match(self):
        self.iginx.responses["curveMatch"] = CurveMatchResp(status=OK, matchedKey=7, matchedPath="a.a")
        result = self.session.curve_match(["a.*"], 0, 10, [1, 2.5], 2)
        self.assertEqual((7, "a.a"), (result.get_matched_timestamp(), result.get_matched_path()))
        self.assertEqual("CurveMatchResult(matched_timestamp=7, matched_path='a.a')", str(result))
        req = self.request("curveMatch")
        self.assertEqual((["a.*"], 0, 10, [1, 2.5], 2),
                         (req.paths, req.startKey, req.endKey, req.curveQuery, req.curveUnit))


class RegisterTaskTest(SessionTest):
    STATEMENT = 'CREATE FUNCTION UDAF "%s" FROM "%s" IN "%s";'

    def setUp(self):
        super().setUp()
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(directory.name)
        self.directory = Path(os.getcwd())
        self.iginx.responses["loadUDF"] = LoadUDFResp(status=OK)

    def expect_path(self, path):
        self.iginx.responses["executeSql"] = ExecuteSqlResp(status=OK, type=SqlType.RegisterTask, UDFModulePath=path)

    def absolute(self, path):
        return (self.directory / path).as_posix()

    def test_local_relative_path(self):
        # the path also occurs in the name, which must be left alone
        Path("f.py").write_text("x = 1")
        self.expect_path("f.py")
        self.session.execute_register_task(self.STATEMENT % ("f.py", "F", "f.py"))
        self.assertFalse(self.request("executeSql").remoteSession)
        req = self.request("loadUDF")
        self.assertEqual(self.STATEMENT % ("f.py", "F", self.absolute("f.py")), req.statement)
        self.assertFalse(req.isRemote)
        self.assertEqual(b"", req.udfFile)

    def test_local_absolute_path(self):
        path = self.absolute("f.py")
        self.expect_path(path)
        self.assertEqual(path, self.session.execute_register_task(self.STATEMENT % ("f", "F", path)).UDFModulePath)
        self.assertEqual([], self.iginx.get_requests("loadUDF"))

    def unzip(self):
        req = self.request("loadUDF")
        self.assertTrue(req.isRemote)
        with zipfile.ZipFile(io.BytesIO(req.udfFile)) as z:
            return {name: z.read(name) for name in z.namelist()}

    def test_remote_file(self):
        Path("f.py").write_bytes(b"x = 1")
        self.expect_path("f.py")
        with mock.patch("iginx_pyclient.session.is_local_host", return_value=False):
            self.session.execute_register_task(self.STATEMENT % ("f", "F", "f.py"))
        self.assertTrue(self.request("executeSql").remoteSession)
        self.assertEqual({"f.py": b"x = 1"}, self.unzip())

    def test_remote_module(self):
        os.makedirs("module/sub")
        Path("module/__init__.py").write_bytes(b"")
        Path("module/sub/f.py").write_bytes(b"x = 1")
        path = str(self.directory / "module")
        self.expect_path(path)
        self.session.execute_register_task(self.STATEMENT % ("f", "sub.f.F", path), is_remote=True)
        self.assertEqual({"module/": b"", "module/__init__.py": b"", "module/sub/": b"", "module/sub/f.py": b"x = 1"},
                         self.unzip())
        self.assertIn(f'IN "{self.absolute("module")}"', self.request("loadUDF").statement)

    def test_invalid_statements(self):
        self.expect_path("missing.py")
        with self.assertRaises(FileNotFoundError):
            self.session.execute_register_task(self.STATEMENT % ("f", "F", "missing.py"))
        self.iginx.responses["executeSql"] = ExecuteSqlResp(status=OK, type=SqlType.Query)
        with self.assertRaisesRegex(ValueError, "not a CREATE FUNCTION statement"):
            self.session.execute_register_task("select 1;")

    def test_execute_sql(self):
        self.iginx.responses["executeSql"] = lambda req: ExecuteSqlResp(
            status=OK, type=SqlType.RegisterTask, UDFModulePath=req.statement.split('"')[-2])
        self.session.execute_sql(self.STATEMENT % ("f", "F", "f.py"))
        self.session.execute_sql(self.STATEMENT % ("f", "F", self.absolute("f.py")))
        absolute = self.STATEMENT % ("f", "F", self.absolute("f.py"))
        self.assertEqual([self.STATEMENT % ("f", "F", "f.py"), absolute, absolute],
                         [req.statement for req in self.iginx.get_requests("executeSql")])


class TransformJobTest(SessionTest):

    def setUp(self):
        super().setUp()
        self.iginx.responses["commitTransformJob"] = CommitTransformJobResp(status=OK, jobId=5)

    def load(self, content):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "job.yaml")
            Path(path).write_text(content, encoding="utf-8")
            return load_transform_job(path)

    def test_commit_tasks(self):
        tasks = [TaskInfo(TaskType.SQL, DataFlowType.STREAM, sqlList=["select * from a;"])]
        self.assertEqual(5, self.session.commit_transform_job(tasks, ExportType.FILE, "out.txt", "every 3 second",
                                                              stop_on_failure=False))
        self.assertEqual(
            CommitTransformJobReq(id(self.iginx), tasks, ExportType.FILE, "out.txt", "every 3 second", False),
            self.request("commitTransformJob"))

    def test_commit_statement(self):
        path = str(TRANSFORM_YAML_DIR / "TransformScheduledEvery10s.yaml")
        self.iginx.responses["executeSql"] = ExecuteSqlResp(status=OK, type=SqlType.CommitTransformJob,
                                                            jobYamlPath=path)
        self.assertEqual(5, self.session.commit_transform_job_by_statement(f'COMMIT TRANSFORM JOB "{path}";'))
        self.assertEqual(CommitTransformJobReq(
            id(self.iginx), [TaskInfo(TaskType.SQL, DataFlowType.STREAM, 10000000, ["show columns;"])], ExportType.FILE,
            "test/src/test/resources/transform/export_file_every_10_s.txt", "every 10 second", True, Notification()),
            self.request("commitTransformJob"))

        self.iginx.responses["executeSql"] = ExecuteSqlResp(status=OK, type=SqlType.Query)
        with self.assertRaisesRegex(ValueError, "not a COMMIT TRANSFORM JOB statement"):
            self.session.commit_transform_job_by_statement("select 1;")

    def test_manage_jobs(self):
        self.iginx.responses.update({
            "queryTransformJobStatus": QueryTransformJobStatusResp(status=OK, jobState=JobState.JOB_RUNNING),
            "showEligibleJob": ShowEligibleJobResp(status=OK, jobStateMap={JobState.JOB_RUNNING: [5]}),
            "cancelTransformJob": OK,
        })
        self.assertEqual(JobState.JOB_RUNNING, self.session.query_transform_job_status(5))
        self.assertEqual({JobState.JOB_RUNNING: [5]}, self.session.show_eligible_job())
        self.assertEqual({JobState.JOB_RUNNING: [5]}, self.session.show_eligible_job(JobState.JOB_RUNNING))
        self.assertEqual([None, JobState.JOB_RUNNING],
                         [req.jobState for req in self.iginx.get_requests("showEligibleJob")])
        self.session.cancel_transform_job(5)
        self.assertEqual(5, self.request("cancelTransformJob").jobId)

    def test_yaml_files_of_java_tests(self):
        paths = sorted(TRANSFORM_YAML_DIR.glob("*.yaml"))
        self.assertTrue(paths)
        for path in paths:
            with self.subTest(path.name):
                self.assertTrue(load_transform_job(path).taskList)

    def test_yaml_python_task_and_email(self):
        job = self.load("""
tasklist:
- TASKTYPE: Python
  dataflowtype: batch
  pyTaskName: T
  outputPrefix: p
exportType: none
exportFile:
schedule: 2026-01-01 00:00:00
stopOnFailure: false
notification:
  email: {hostName: h, smtpPort: 25, userName: u, password: 007, from: f, to: [t1, t2]}
""")
        self.assertEqual(CommitTransformJobReq(
            None, [TaskInfo(TaskType.PYTHON, DataFlowType.BATCH, 0, None, "T", "p")], ExportType.LOG, None,
            "2026-01-01 00:00:00", False, Notification(Email("h", "25", "u", "007", "f", ["t1", "t2"]))), job)

    def test_invalid_yaml(self):
        task = "taskList: [{taskType: sql, sqlList: [show columns;]}]\n"
        for message, content in {
            "transform job must be a mapping": "",
            "taskList of transform job is required": "exportType: log",
            "exportType of transform job is required": task,
            "invalid exportType: csv": task + "exportType: csv",
            "invalid stopOnFailure: 1": task + "exportType: log\nstopOnFailure: 1",
            "unknown key 'stopFailure' in transform job": task + "exportType: log\nstopFailure: false",
            "sqlList of SQL task is required": "taskList: [{taskType: sql}]\nexportType: log",
            "dataFlowType of Python task is required": "taskList: [{taskType: python}]\nexportType: log",
        }.items():
            with self.subTest(message):
                with self.assertRaisesRegex(ValueError, message):
                    self.load(content)


if __name__ == "__main__":
    unittest.main()
