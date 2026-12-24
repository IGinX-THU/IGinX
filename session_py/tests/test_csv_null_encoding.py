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
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from iginx_pyclient.session import Session
from iginx_pyclient.thrift.rpc.ttypes import ColumnRole, ExportCSV


class CsvNullEncodingTest(unittest.TestCase):
    def test_csv_preserves_raw_signed_keys_in_projection_order(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "out.csv"
            data = Mock()
            data.get_export_csv.return_value = ExportCSV(str(path), True, ",", False, 0, ord("\\"), "\n")
            data.columns.return_value = ["a.key", "key", "src.key", "key", "`key`", "v"]
            data.column_roles.return_value = [
                ColumnRole.VALUE, ColumnRole.ROW_KEY, ColumnRole.SOURCE_KEY,
                ColumnRole.ROW_KEY, ColumnRole.VALUE, ColumnRole.VALUE,
            ]
            keys = [-(2**63) + 1, -1, 0, 1, 2**63 - 2]
            data.has_more.side_effect = [True] * len(keys) + [False]
            data.next.side_effect = [[0, k, 2, k, b"key", None] for k in keys]
            Session("localhost", 0).export_csv(data)
            self.assertEqual(path.read_text(encoding="utf-8").splitlines(), [
                "a.key,key,src.key,key,`key`,v",
                *[f"0,{k},2,{k},key,null" for k in keys],
            ])

    def test_literal_null_and_long_keys_in_both_dialects(self):
        for quote in (0, ord('"')):
            with self.subTest(quote=quote), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "out.csv"
                data = Mock()
                data.get_export_csv.return_value = ExportCSV(str(path), False, ",", True, quote, ord("\\"), "\n")
                data.column_roles.return_value = [ColumnRole.VALUE] * 7 + [ColumnRole.ROW_KEY]
                data.has_more.side_effect = [True, False]
                key = 2**63 - 2
                data.next.return_value = [None, b"NULL", key, b"null", b"NuLl", b"", b"~iginx~NULL", key]
                Session("localhost", 0).export_csv(data)
                with path.open(encoding="utf-8", newline="") as stream:
                    self.assertEqual(list(csv.reader(stream)), [[
                        "null", "NULL" if quote else "~iginx~NULL", str(key), "~iginx~null",
                        "~iginx~NuLl", "~iginx~", "~iginx~~iginx~NULL", str(key)
                    ]])
