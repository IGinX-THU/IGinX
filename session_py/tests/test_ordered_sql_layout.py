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

import csv
import struct
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock

import pandas as pd

from iginx_pyclient.dataset import QueryDataSet, StatementExecuteDataSet, column_dataset_from_df
from iginx_pyclient.session import Session
from iginx_pyclient.thrift.rpc import ttypes as rpc


class OrderedSqlLayoutTest(unittest.TestCase):
    def test_keyless_join_keeps_real_key_columns_and_null_rows(self):
        names = ["a.key", "a.KEY", "KeY", "b.v"]
        types = [rpc.DataType.LONG] * 4
        roles = [rpc.ColumnRole.VALUE] * 4
        values = [struct.pack(">qqqq", 2**63 - 2, -1, 0, 10), b""]
        bitmaps = [b"\x0f", b"\x00"]
        resp = rpc.ExecuteSqlResp(type=rpc.SqlType.Query, paths=names, dataTypeList=types, hasRowKey=False,
                                  columnRoles=roles, retainAllNullRows=True,
                                  queryDataSet=rpc.QueryDataSet(b"", values, bitmaps))
        data = QueryDataSet.from_sql_response(resp)
        self.assertFalse(data.has_row_key())
        self.assertEqual(data.columns(), names)
        self.assertEqual(list(data.rows()), [[2**63 - 2, -1, 0, 10], [None] * 4])
        self.assertEqual(data.to_df().iloc[0, 0], 2**63 - 2)
        client = Mock()
        client._fetch.return_value = False, rpc.QueryDataSetV2(values[1:], bitmaps[1:])
        stream = StatementExecuteDataSet(client, 1, names, types, 1, values[:1], bitmaps[:1],
                                         column_roles=roles, has_row_key=False, retain_all_null_rows=True)
        self.assertEqual(stream.columns(), names)
        self.assertEqual(stream.next(), [2**63 - 2, -1, 0, 10])
        self.assertEqual(stream.next(), [None] * 4)
        self.assertFalse(stream.has_more())

    def test_signed_last_query_defaults_and_explicit_precision(self):
        session = Session("localhost", 0)
        client = Mock()
        session._Session__client = client
        client.lastQuery.return_value = rpc.LastQueryResp(
            status=rpc.Status(200), paths=["t.v"], dataTypeList=[rpc.DataType.INTEGER],
            queryDataSet=rpc.QueryDataSet(struct.pack(">q", -1), [struct.pack(">i", 3)], [b"\x01"]))
        for args, start, unit in [
                ((), -(2**63) + 1, rpc.TimePrecision.NS),
                ((0,), 0, None),
                ((-1, "ms"), -1, rpc.TimePrecision.MS),
                ((-1, rpc.TimePrecision.NS), -1, rpc.TimePrecision.NS)]:
            self.assertEqual(session.last_query(["t.v"], *args).get_timestamps(), [-1])
            req = client.lastQuery.call_args[0][0]
            self.assertEqual((req.startKey, req.timePrecision), (start, unit))

    def test_signed_insert_keeps_units_order_and_limits(self):
        session = Session("localhost", 0)
        client = Mock()
        session._Session__client = client
        client.insertColumnRecords.return_value = client.insertRowRecords.return_value = rpc.Status(200)
        frame = pd.DataFrame({"t.key": [3, 2, 1], "KeY": [0, -1, -(2**63) + 1]})
        session.insert_df(frame)
        self.assertIsNone(client.insertColumnRecords.call_args[0][0].timePrecision)
        session.insert_df(frame, timePrecision=rpc.TimePrecision.NS)
        req = client.insertColumnRecords.call_args[0][0]
        self.assertEqual(req.paths, ["t.key"])
        self.assertEqual(req.timePrecision, rpc.TimePrecision.NS)
        self.assertEqual(req.keys, struct.pack(">qqq", -(2**63) + 1, -1, 0))
        self.assertEqual(req.valuesList, [struct.pack(">qqq", 1, 2, 3)])
        for unit in (None, rpc.TimePrecision.MS, rpc.TimePrecision.NS):
            session.insert_row_records(["t.v"], [-1], [[2**63 - 1]], [rpc.DataType.LONG], timePrecision=unit)
            req = client.insertRowRecords.call_args[0][0]
            self.assertEqual((req.keys, req.timePrecision), (struct.pack(">q", -1), unit))
        for key in (-(2**63), 2**63 - 1, 2**63):
            with self.assertRaises(ValueError):
                session.insert_row_records(["t.v"], [key], [[1]], [rpc.DataType.LONG])
        self.assertEqual(client.insertRowRecords.call_count, 3)

    def test_column_retry_applies_row_and_path_orders_once(self):
        session = Session("localhost", 0)
        client = Mock()
        session._Session__client = client
        paths = ["t.key", "t.KEY", "t.KeY"]
        keys = [0, 1, -1]
        types = [rpc.DataType.INTEGER, rpc.DataType.LONG, rpc.DataType.DOUBLE]
        tags = [{"host": "a"}, {"host": "b"}, {"host": "c"}]
        for insert, send in [(session.insert_column_records, client.insertColumnRecords),
                             (session.insert_non_aligned_column_records, client.insertNonAlignedColumnRecords)]:
            send.return_value = rpc.Status(200)
            values = [[10, 11, 9], [None, 21, 19], [30, None, 29]]
            for _ in range(2):
                insert(paths, keys, values, types, tags, rpc.TimePrecision.NS)
                req = send.call_args[0][0]
                self.assertEqual(req.keys, struct.pack(">qqq", -1, 0, 1))
                self.assertEqual(req.timePrecision, rpc.TimePrecision.NS)
                self.assertEqual(req.paths, ["t.KEY", "t.KeY", "t.key"])
                self.assertEqual(req.dataTypeList, [rpc.DataType.LONG, rpc.DataType.DOUBLE, rpc.DataType.INTEGER])
                self.assertEqual(req.tagsList, [tags[1], tags[2], tags[0]])
                self.assertEqual(req.valuesList, [struct.pack(">qq", 19, 21), struct.pack(">dd", 29, 30),
                                                  struct.pack(">iii", 9, 10, 11)])
                self.assertEqual(req.bitmapList, [b"\x05", b"\x03", b"\x07"])
                self.assertEqual(keys, [0, 1, -1])
                self.assertEqual(values, [[10, 11, 9], [None, 21, 19], [30, None, 29]])

    def test_delete_preserves_server_default_and_explicit_units(self):
        session = Session("localhost", 0)
        client = Mock()
        session._Session__client = client
        client.deleteDataInColumns.return_value = rpc.Status(200)
        for args, unit in [((), None), (("ms",), rpc.TimePrecision.MS), ((rpc.TimePrecision.NS,), rpc.TimePrecision.NS)]:
            session.delete_data("t.key", -1, 1, *args)
            req = client.deleteDataInColumns.call_args[0][0]
            self.assertEqual((req.startKey, req.endKey, req.timePrecision), (-1, 1, unit))

    def test_split_keys_and_empty_metadata(self):
        roles = [rpc.ColumnRole.VALUE, rpc.ColumnRole.ROW_KEY] * 2
        resp = rpc.ExecuteSqlResp(type=rpc.SqlType.Query, paths=["n.key"] * 2,
                                  dataTypeList=[rpc.DataType.INTEGER] * 2,
                                  hasRowKey=True, columnRoles=roles,
                                  queryDataSet=rpc.QueryDataSet(b"", [], []))
        empty = QueryDataSet.from_sql_response(resp).to_df()
        self.assertEqual(empty.columns.tolist(), ["n.key", "key"] * 2)
        self.assertTrue(empty.empty)
        resp.queryDataSet = rpc.QueryDataSet(struct.pack(">q", 42), [struct.pack(">ii", 1, 7)], [b"\x03"])
        frame = QueryDataSet.from_sql_response(resp).to_df()
        self.assertEqual(frame.iloc[0].tolist(), [1, 42, 7, 42])

    def test_paged_bytes_only_remove_independent_keys(self):
        client = Mock()
        client._fetch.side_effect = [
            (True, rpc.QueryDataSetV2([], [])),
            (False, rpc.QueryDataSetV2([struct.pack(">qqq", 9, 12, 9)], [b"\x07"])),
        ]
        data = StatementExecuteDataSet(
            client, 4, ["key"] * 3, [rpc.DataType.LONG] * 3, 1,
            [struct.pack(">qq", 7, 7)], [b"\x05"],
            column_roles=[rpc.ColumnRole.ROW_KEY, rpc.ColumnRole.SOURCE_KEY, rpc.ColumnRole.ROW_KEY])
        self.assertEqual(data.next_row_as_bytes(True), [b""])
        self.assertEqual(data.next_row_as_bytes(True), [struct.pack(">q", 12)])
        self.assertFalse(data.has_more())

    def test_display_export_and_reloadable_csv_preserve_column_roles(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "out.csv"
            session = Session("localhost", 0)
            for options, expected in [({}, [datetime.fromtimestamp(0).strftime("%Y-%m-%d %H:%M:%S"), "0", "None"]),
                                      ({"lossless": True}, ["0", "0", "null"])]:
                data = Mock()
                data.get_export_stream_dir.return_value = None
                data.get_export_csv.return_value = rpc.ExportCSV(str(path), True, ",", False, 0, 0, "\n")
                data.columns.return_value = ["key", "a.key", "a.x"]
                data.column_roles.return_value = [rpc.ColumnRole.ROW_KEY, rpc.ColumnRole.VALUE, rpc.ColumnRole.VALUE]
                data.has_more.side_effect = [True, False]
                data.next.return_value = [0, 0, None]
                session.execute_statement = Mock(return_value=data)
                session.export_to_file("select * from a into outfile ...", **options)
                self.assertEqual(path.read_text().splitlines(), ["key,a.key,a.x", ",".join(expected)])
                data.close.assert_called_once()

    def test_keyless_csv_and_indexed_import(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "out.csv"
            client = Mock()
            client._fetch.return_value = False, None
            data = StatementExecuteDataSet(
                client, 1, ["Key"], [rpc.DataType.BINARY], 1, [b"\x00\x00\x00\x04NULL"], [b"\x01"],
                exportCSV=rpc.ExportCSV(str(path), True, ",", True, ord('"'), ord("\\"), "\n"),
                column_roles=[rpc.ColumnRole.VALUE], has_row_key=False)
            Session("localhost", 0).export_csv(data)
            with path.open(newline="") as file:
                self.assertEqual(list(csv.reader(file)), [["`Key`"], ["NULL"]])

        frame = pd.DataFrame([[3, 1, 8]], columns=["key", "key", "`KEY`"])
        paths, keys, values, _ = column_dataset_from_df(frame, "t").get_insert_args()
        self.assertEqual((paths, keys, values), (["t.key", "t.KEY"], [3], [[1], [8]]))
        paths, keys, values, _ = column_dataset_from_df(frame, "t", key_index=1).get_insert_args()
        self.assertEqual((paths, keys, values), (["t.key", "t.KEY"], [1], [[3], [8]]))
        for duplicate in (["key", "key", "key"], ["key", "KEY", "`KEY`"], ["key", "v", "v"]):
            with self.assertRaisesRegex(ValueError, "Duplicate column"):
                column_dataset_from_df(pd.DataFrame([[3, 1, 8]], columns=duplicate), "t")
