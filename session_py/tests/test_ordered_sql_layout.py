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
from pathlib import Path
from unittest.mock import Mock

import pandas as pd

from iginx_pyclient.dataset import QueryDataSet, StatementExecuteDataSet, column_dataset_from_df
from iginx_pyclient.session import Session
from iginx_pyclient.thrift.rpc import ttypes as rpc


class OrderedSqlLayoutTest(unittest.TestCase):
    def test_split_keys_and_empty_metadata(self):
        roles = [rpc.ColumnRole.VALUE, rpc.ColumnRole.ROW_KEY] * 2
        resp = rpc.ExecuteSqlResp(type=rpc.SqlType.Query, paths=["`key`"] * 2,
                                  dataTypeList=[rpc.DataType.INTEGER] * 2,
                                  hasRowKey=True, columnRoles=roles,
                                  queryDataSet=rpc.QueryDataSet(b"", [], []))
        empty = QueryDataSet.from_sql_response(resp).to_df()
        self.assertEqual(empty.columns.tolist(), ["`key`", "key"] * 2)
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

    def test_keyless_csv_and_indexed_import(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "out.csv"
            client = Mock()
            client._fetch.return_value = False, None
            data = StatementExecuteDataSet(
                client, 1, ["`key`"], [rpc.DataType.BINARY], 1, [b"\x00\x00\x00\x04NULL"], [b"\x01"],
                exportCSV=rpc.ExportCSV(str(path), True, ",", True, ord('"'), ord("\\"), "\n"),
                column_roles=[rpc.ColumnRole.VALUE], has_row_key=False)
            Session("localhost", 0).export_csv(data)
            with path.open(newline="") as file:
                self.assertEqual(list(csv.reader(file)), [["`key`"], ["NULL"]])

        frame = pd.DataFrame([[3, 1, 8]], columns=["key", "key", "`KEY`"])
        with self.assertRaises(ValueError):
            column_dataset_from_df(frame, "t")
        paths, keys, values, _ = column_dataset_from_df(frame, "t", key_index=1).get_insert_args()
        self.assertEqual((paths, keys, values), (["t.key", "t.KEY"], [1], [[3], [8]]))
