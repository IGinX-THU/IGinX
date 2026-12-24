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

from enum import Enum

import pandas as pd

from .thrift.rpc.ttypes import SqlType, AggregateType, ExecuteSqlResp, ColumnRole, DataType
from .utils.bitmap import Bitmap
from .utils.byte_utils import get_long_array, get_values_by_data_type, BytesParser

def map_dtype(dtype):
    if pd.api.types.is_bool_dtype(dtype):
        return DataType.BOOLEAN
    elif pd.api.types.is_integer_dtype(dtype):
        if dtype == 'int32':
            return DataType.INTEGER
        else:
            return DataType.LONG
    elif pd.api.types.is_float_dtype(dtype):
        if dtype == 'float32':
            return DataType.FLOAT
        else:
            return DataType.DOUBLE
    elif pd.api.types.is_numeric_dtype(dtype):
        return DataType.DOUBLE
    else:
        return DataType.BINARY  # all other types are treated as BINARY


def _display_label(label, role):
    if role == ColumnRole.ROW_KEY:
        return "key"
    if role != ColumnRole.VALUE:
        return label
    name, sep, tags = label.partition("{")
    prefix, dot, node = name.rpartition(".")
    if dot and node.lower() == "`key`":
        name = prefix + dot + node[1:-1]
    elif name.lower() == "key":
        name = f"`{name}`"
    return name + sep + tags


def _sql_frame(rows, columns, types):
    # Build by position: a dict keyed by the label loses repeated projections. Nullable
    # LONGs (including outer-join source keys) must not be coerced to imprecise floats.
    rows = list(rows)
    if not rows or not columns:
        return pd.DataFrame(rows, columns=columns)
    series = []
    for i, (name, dtype) in enumerate(zip(columns, types)):
        values = [row[i] for row in rows]
        nullable_long = dtype == DataType.LONG and None in values
        series.append(pd.Series(values, name=name, dtype="Int64" if nullable_long else None))
    return pd.concat(series, axis=1)


def column_dataset_from_df(df: pd.DataFrame, prefix: str = "", key_index="auto"):
    """A zero-based key_index selects one column, even with duplicate labels.

    None generates keys; 'auto' preserves the legacy unique 'key' convention.
    """
    if key_index == "auto":
        candidates = [i for i, name in enumerate(df.columns) if str(name).lower() == "key"]
        if len(candidates) > 1:
            raise ValueError("Ambiguous key columns: specify key_index")
        key_index = candidates[0] if candidates else None
    if key_index is None:
        key_list = list(range(len(df)))
    else:
        if type(key_index) is not int or not 0 <= key_index < len(df.columns):
            raise ValueError("key_index must be a valid zero-based column index")
        key = df.iloc[:, key_index]
        if not pd.api.types.is_integer_dtype(key.dtype) or key.isna().any():
            raise RuntimeError("The key column must contain non-null integers")
        key_list = key.tolist()

    column_list, mapped_types, values_list = [], [], []
    for i, name in enumerate(df.columns):
        if i == key_index:
            continue
        path, dot, node = str(name).rpartition(".")
        if node.lower() == "`key`":
            node = node[1:-1]
        if not prefix and not dot:
            raise RuntimeError("The paths in data must contain '.' or prefix must be set")
        column_list.append((prefix + "." if prefix else "") + path + dot + node)
        column = df.iloc[:, i]
        mapped_types.append(map_dtype(column.dtype))
        values_list.append(column.astype(object).where(column.notna(), None).tolist())
    return ColumnDataSet(column_list, mapped_types, key_list, values_list)


class ColumnDataSet(object):
    def __init__(self, paths, types, keys, values_list):
        self.__paths = paths
        self.__types = types
        self.__keys = keys
        self.__values_list = values_list

    def get_insert_args(self):
        return self.__paths, self.__keys, self.__values_list, self.__types

    def __str__(self):
        column_names = ['key'] + self.__paths
        num_rows = len(self.__keys)
        columns = [self.__keys] + self.__values_list
        output = []

        output.append('\t'.join(column_names))

        for i in range(num_rows):
            row = [str(columns[j][i]) for j in range(len(columns))]
            output.append('\t'.join(row))

        return '\n'.join(output)


class Point(object):

    def __init__(self, path, type, timestamp, value):
        self.__path = path
        self.__type = type
        self.__timestamp = timestamp
        self.__value = value

    def get_path(self):
        return self.__path

    def get_type(self):
        return self.__type

    def get_timestamp(self):
        return self.__timestamp

    def get_value(self):
        return self.__value

    def to_df(self):
        df = pd.DataFrame([BytesParser(self.__timestamp).next_long(), BytesParser(self.__value).next(self.__type)],
                          columns=["key", str(self.__path)])
        return df


class QueryDataSet(object):

    @classmethod
    def from_sql_response(cls, resp: ExecuteSqlResp):
        if resp.type != SqlType.Query:
            raise ValueError("Expected a SQL query result")
        data = resp.queryDataSet
        keys = resp.keys
        if keys is None and data is not None and (
                resp.hasRowKey or ColumnRole.ROW_KEY in (resp.columnRoles or [])):
            keys = data.keys
        return cls(resp.paths, resp.dataTypeList, keys, data.valuesList if data else [],
                   data.bitmapList if data else [], resp.columnRoles,
                   keys is not None if resp.hasRowKey is None and resp.columnRoles is None else resp.hasRowKey,
                   resp.retainAllNullRows, resp.tagsList)

    def __init__(self, paths, types, timestamps, values_list, bitmap_list,
                 column_roles=None, has_row_key=None, retain_all_null_rows=None, tags_list=None):
        self.__paths = paths or []
        self.__types = types or [None] * len(self.__paths)
        self.__tags = tags_list if tags_list is not None else [{} for _ in self.__paths]
        self.__path_api = column_roles is None and has_row_key is None
        ordered = column_roles is not None
        if column_roles is None:
            keyed = timestamps is not None if has_row_key is None else has_row_key
            column_roles = ([ColumnRole.ROW_KEY] if keyed else []) + [ColumnRole.VALUE] * len(self.__paths)
        self.__roles = list(column_roles)
        self.__retain_all_null_rows = retain_all_null_rows
        if (len(self.__roles) - self.__roles.count(ColumnRole.ROW_KEY) != len(self.__paths)
                or len(self.__paths) != len(self.__types)
                or len(self.__tags) != len(self.__paths)
                or (has_row_key is not None and self.has_row_key() != has_row_key)):
            raise ValueError("Inconsistent SQL column layout")
        if ordered:
            roles = (role for role in self.__roles if role != ColumnRole.ROW_KEY)
            self.__paths = [_display_label(path, role) for path, role in zip(self.__paths, roles)]

        if timestamps is None:
            self.__timestamps = []
        else:
            self.__timestamps = get_long_array(timestamps)

        self.__values = []
        if values_list is not None:
            for i in range(len(values_list)):
                values = []
                bitmap = Bitmap(len(self.__types), bitmap_list[i])
                value_parser = BytesParser(values_list[i])
                for j in range(len(self.__types)):
                    if bitmap.get(j):
                        values.append(value_parser.next(self.__types[j]))
                    else:
                        values.append(None)
                self.__values.append(values)
        if self.has_row_key() and len(self.__timestamps) != len(self.__values):
            raise ValueError("SQL row key and value counts differ")

    def get_paths(self):
        return self.__paths

    def get_timestamps(self):
        return self.__timestamps

    def get_values(self):
        return self.__values

    def column_roles(self):
        return list(self.__roles)

    def has_row_key(self):
        return ColumnRole.ROW_KEY in self.__roles

    def retain_all_null_rows(self):
        return self.__retain_all_null_rows

    def _display(self, fields, key):
        fields = iter(fields)
        return [key if role == ColumnRole.ROW_KEY else next(fields) for role in self.__roles]

    def columns(self):
        return self._display(self.__paths, "key")

    def types(self):
        return self._display(self.__types, DataType.LONG)

    def tags(self):
        return self._display(self.__tags, {})

    def rows(self):
        keyed = self.has_row_key()
        for i, row in enumerate(self.__values):
            yield self._display(row, self.__timestamps[i] if keyed else None)

    def __str__(self):
        header = self._display(self.__paths, "Time" if self.__path_api else "key")
        suffix = "\t" if self.__path_api else ""
        lines = ["\t".join(header) + suffix]
        lines.extend("\t".join("null" if v is None else str(v) for v in row) + suffix for row in self.rows())
        return "\n".join(lines) + "\n"

    def to_df(self):
        if self.__path_api:
            return pd.DataFrame(list(self.rows()), columns=self.columns())
        return _sql_frame(self.rows(), self.columns(), self.types())


class AggregateQueryDataSet(object):

    def __init__(self, resp, type):
        self.__type = type
        self.__paths = resp.paths
        self.__timestamps = None
        if resp.keys is not None:
            self.__timestamps = get_long_array(resp.keys)
        self.__values = get_values_by_data_type(resp.valuesList, resp.dataTypeList)

    def get_type(self):
        return self.__type

    def get_paths(self):
        return self.__paths

    def get_timestamps(self):
        return self.__timestamps

    def get_values(self):
        return self.__values

    def __str__(self):
        value = ""
        if self.__timestamps:
            for i in range(len(self.__timestamps)):
                value += "Time\t" + AggregateType._VALUES_TO_NAMES[self.__type] + "(" + self.__paths[i] + ")\n"
                value += str(self.__timestamps[i]) + "\t" + str(self.__values[i]) + "\n"
        else:
            for path in self.__paths:
                value += AggregateType._VALUES_TO_NAMES[self.__type] + "(" + path + ")\t"
            value += "\n"
            for v in self.__values:
                value += str(v) + "\t"
            value += "\n"
        return value

    def to_df(self):
        columns = []
        values = []
        # multiple row with different keys, each path, and it's value will be turned into a dataframe
        if self.__timestamps:
            df_list = []
            for i in range(len(self.__timestamps)):
                columns = ["key", AggregateType._VALUES_TO_NAMES[self.__type] + "(" + self.__paths[i] + ")"]
                values = [self.__timestamps[i], self.__values[i]]
                df_list.append(pd.DataFrame(data=[values], columns=columns))
            return df_list
        # no timestamp specified, only need to match paths and its value
        else:
            for path in self.__paths:
                columns.append(AggregateType._VALUES_TO_NAMES[self.__type] + "(" + path + ")")
            for v in self.__values:
                values.append(v)
            return [pd.DataFrame(data=[values], columns=columns)]


class StatementExecuteDataSet(object):
    class State(Enum):
        HAS_MORE = 1,
        NO_MORE = 2,
        UNKNOWN = 3

    def __init__(self, session, query_id, columns, types, fetch_size, values_list, bitmap_list, exportStreamDir=None,
                 exportCSV=None, column_roles=None, has_row_key=None, retain_all_null_rows=None, tags_list=None):
        self.__session = session
        self.__query_id = query_id
        self.__columns = columns or []
        self.__types = types or []
        self.__tags = tags_list if tags_list is not None else [{} for _ in self.__columns]
        ordered = column_roles is not None
        if column_roles is None:
            column_roles = [ColumnRole.VALUE] * len(self.__columns)
            if has_row_key is None:
                has_row_key = self.__columns[:1] == ["key"]
            if has_row_key and column_roles:
                column_roles[0] = ColumnRole.ROW_KEY
        self.__roles = list(column_roles)
        self.__retain_all_null_rows = retain_all_null_rows
        if (len(self.__roles) != len(self.__columns) or len(self.__columns) != len(self.__types)
                or len(self.__tags) != len(self.__columns)
                or (has_row_key is not None and self.has_row_key() != has_row_key)):
            raise ValueError("Inconsistent streaming SQL column layout")
        if ordered:
            self.__columns = [_display_label(name, role) for name, role in zip(self.__columns, self.__roles)]
        self.__fetch_size = fetch_size
        self.__values_list = values_list
        self.__bitmap_list = bitmap_list
        self.__state = self.State.UNKNOWN if values_list is not None else self.State.NO_MORE
        self.__exportStreamDir = exportStreamDir
        self.__exportCSV = exportCSV
        self.__index = 0

    def fetch(self):
        if self.__values_list and self.__index < len(self.__values_list):
            return

        self.__bitmap_list = None
        self.__values_list = None
        self.__index = 0

        tp = self.__session._fetch(self.__query_id, self.__fetch_size)

        if tp[0]:
            self.__state = StatementExecuteDataSet.State.HAS_MORE
        else:
            self.__state = StatementExecuteDataSet.State.NO_MORE

        if tp[1]:
            self.__bitmap_list = tp[1].bitmapList
            self.__values_list = tp[1].valuesList

    def has_more(self):
        while not self.__values_list or self.__index >= len(self.__values_list):
            if self.__state == self.State.NO_MORE:
                return False
            self.fetch()
        return True

    def next(self):
        if not self.has_more():
            return None

        values_buffer = self.__values_list[self.__index]
        bitmap_buffer = self.__bitmap_list[self.__index]
        self.__index += 1

        bitmap = Bitmap(len(self.__types), bitmap_buffer)
        value_parser = BytesParser(values_buffer)
        values = []
        for i in range(len(self.__types)):
            if bitmap.get(i):
                values.append(value_parser.next(self.__types[i]))
            else:
                values.append(None)
        return values

    def next_row_as_bytes(self, remove_key):
        if not self.has_more():
            return None

        values_buffer = self.__values_list[self.__index]
        bitmap_buffer = self.__bitmap_list[self.__index]
        self.__index += 1

        bitmap = Bitmap(len(self.__types), bitmap_buffer)
        bytes_list = BytesParser(values_buffer).get_bytes_from_types(self.__types, bitmap)
        if remove_key:
            bytes_list = [value for role, value in zip(self.__roles, bytes_list) if role != ColumnRole.ROW_KEY]
        return bytes_list

    def close(self):
        self.__session._close_statement(query_id=self.__query_id)

    def columns(self):
        return self.__columns

    def types(self):
        return self.__types

    def column_roles(self):
        return list(self.__roles)

    def has_row_key(self):
        return ColumnRole.ROW_KEY in self.__roles

    def retain_all_null_rows(self):
        return self.__retain_all_null_rows

    def tags(self):
        return self.__tags

    def to_df(self):
        return _sql_frame(iter(self.next, None), self.__columns, self.__types)

    def get_export_stream_dir(self):
        return self.__exportStreamDir

    def get_export_csv(self):
        return self.__exportCSV
