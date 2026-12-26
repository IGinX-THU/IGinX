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
import logging
import os.path
import threading
import time
from datetime import datetime

import pandas as pd
from thrift.protocol import TBinaryProtocol
from thrift.transport import TSocket, TTransport
from pathlib import Path

from .cluster_info import ClusterInfo
from .dataset import (
    column_dataset_from_df,
    AggregateQueryDataSet,
    CurveMatchResult,
    QueryDataSet,
    StatementExecuteDataSet,
)
from .thrift.rpc.IService import Client
from .thrift.rpc.ttypes import (
    OpenSessionReq,
    CloseSessionReq,
    AddUserReq,
    UpdateUserReq,
    DeleteUserReq,
    GetClusterInfoReq,
    GetReplicaNumReq,
    LastQueryReq,
    ShowColumnsReq,
    AddStorageEnginesReq,
    DeleteColumnsReq,
    QueryDataReq,
    DeleteDataInColumnsReq,
    DownsampleQueryReq,
    AggregateQueryReq,
    InsertRowRecordsReq,
    InsertNonAlignedRowRecordsReq,
    InsertColumnRecordsReq,
    InsertNonAlignedColumnRecordsReq,
    ExecuteSqlReq,
    ExecuteStatementReq,
    FetchResultsReq,
    CloseStatementReq,
    DebugInfoReq,
    LoadCSVReq,
    LoadUDFReq,
    LoadUDFResp,
    CommitTransformJobReq,
    QueryTransformJobStatusReq,
    ShowEligibleJobReq,
    CancelTransformJobReq,
    CurveMatchReq,
    RemoveStorageEngineReq,
    RemovedStorageEngineInfo,

    StorageEngine, DataType, FileChunk, SqlType, UploadFileReq,
)
from .time_series import TimeSeries
from .utils.bitmap import Bitmap
from .utils.byte_utils import timestamps_to_bytes, row_values_to_bytes, column_values_to_bytes, bitmap_to_bytes
from .utils.transform_yaml import load_transform_job
from .utils.udf_utils import is_local_host, replace_module_path, zip_module

logger = logging.getLogger("IginX")

# key value boundary for IGinX(defined in shared.GlobalConstant)
MAX_KEY = 9223372036854775807
MIN_KEY = -9223372036854775807


class Session(object):
    SUCCESS_CODE = 200
    PARTIAL_SUCCESS_CODE = 204
    REDIRECT_CODE = 300
    MAX_REDIRECT_TIMES = 3
    DEFAULT_USER = "root"
    DEFAULT_PASSWORD = "root"

    def __init__(self, host, port, user=DEFAULT_USER, password=DEFAULT_PASSWORD):
        self.__host = host
        self.__port = port
        self.__user = user
        self.__password = password

        self.__is_close = True
        self.__transport = None
        self.__client = None
        self.__session_id = None
        # a thrift client can only process one request at a time
        self.__lock = threading.RLock()

    def get_host(self):
        return self.__host

    def get_port(self):
        return self.__port

    def get_username(self):
        return self.__user

    def get_password(self):
        return self.__password

    def get_session_id(self):
        return self.__session_id

    def is_closed(self):
        return self.__is_close

    def open(self):
        with self.__lock:
            if not self.__is_close:
                return

            try:
                self.__connect()
            except Exception as e:
                logger.exception("session closed because: ", exc_info=e)

    def close(self):
        with self.__lock:
            if self.__is_close:
                return

            self.__is_close = True
            try:
                self.__client.closeSession(CloseSessionReq(self.__session_id))
            except TTransport.TException as e:
                logger.exception(
                    "Error occurs when closing session. Error message: ",
                    exc_info=e,
                )
            finally:
                self.__transport.close()

    def __connect(self):
        """Open a session, on another IGinX if the current one redirects to it."""
        for _ in range(Session.MAX_REDIRECT_TIMES + 1):
            self.__transport = TSocket.TSocket(self.__host, self.__port)
            try:
                self.__transport.open()
                self.__client = Client(TBinaryProtocol.TBinaryProtocol(self.__transport))
                resp = self.__client.openSession(OpenSessionReq(self.__user, self.__password))
                if resp.status.code != Session.REDIRECT_CODE:
                    Session.verify_status(resp.status)
                    self.__session_id = resp.sessionId
                    self.__is_close = False
                    return
            except Exception:
                self.__transport.close()
                raise
            self.__transport.close()
            self.__set_redirect_address(resp.status)
        raise RuntimeError("Error occurs: too many redirects")

    def __set_redirect_address(self, status):
        host, _, port = (status.message or "").rpartition(":")
        if not host or not port.isdigit():
            raise RuntimeError(f"Error occurs: unexpected redirect address {status.message}")
        logger.info("redirected to %s", status.message)
        self.__host, self.__port = host, int(port)

    def __execute(self, rpc, req):
        """
        Send a request, again to another IGinX if the current one redirects to it, and raise an error if it fails.
        A query that succeeds partially still has a result, so it only logs a warning.
        """
        with self.__lock:
            for _ in range(Session.MAX_REDIRECT_TIMES + 1):
                resp = getattr(self.__client, rpc)(req)
                status = getattr(resp, "status", resp)
                if status.code != Session.REDIRECT_CODE:
                    break
                self.close()
                self.__set_redirect_address(status)
                self.__connect()
                req.sessionId = self.__session_id
            else:
                raise RuntimeError("Error occurs: too many redirects")

        if resp is not status and status.code == Session.PARTIAL_SUCCESS_CODE:
            logger.warning("%s succeeded partially: %s", rpc, status.message)
        else:
            Session.verify_status(status)
        return resp

    def list_time_series(self):
        req = ShowColumnsReq(sessionId=self.__session_id)
        resp = self.__execute("showColumns", req)

        time_series_list = []
        for i in range(len(resp.paths)):
            time_series_list.append(TimeSeries(resp.paths[i], resp.dataTypeList[i]))

        return time_series_list

    def add_storage_engine(self, ip, port, type, extra_params=None):
        self.batch_add_storage_engine([StorageEngine(ip, port, type, extraParams=extra_params)])

    def batch_add_storage_engine(self, storage_engines):
        req = AddStorageEnginesReq(sessionId=self.__session_id, storageEngines=storage_engines)
        self.__execute("addStorageEngines", req)

    def remove_storage_engine(self, ip, port, schema_prefix="", data_prefix="", for_all_iginx=False):
        self.batch_remove_storage_engine([RemovedStorageEngineInfo(ip, port, schema_prefix, data_prefix)],
                                         for_all_iginx)

    def batch_remove_storage_engine(self, removed_storage_engines, for_all_iginx=False):
        """
        :param removed_storage_engines: list of RemovedStorageEngineInfo, which must be read-only storage engines
        :param for_all_iginx: whether to remove them from the whole cluster or only from the connected IGinX
        """
        req = RemoveStorageEngineReq(sessionId=self.__session_id, removedStorageEngineInfoList=removed_storage_engines,
                                     forAllIginx=for_all_iginx)
        self.__execute("removeStorageEngine", req)

    def delete_time_series(self, path):
        self.batch_delete_time_series([path])

    def batch_delete_time_series(self, paths, tags_list=None, tag_filter_type=None):
        """
        :param tags_list: (optional) only delete time series with these tags, a list of {tag key: [tag values]}
        :param tag_filter_type: (optional) TagFilterType that tells how tags_list is matched, Or by default
        """
        req = DeleteColumnsReq(sessionId=self.__session_id, paths=paths)
        if tags_list:
            req.tagsList = tags_list
            req.filterType = tag_filter_type
        self.__execute("deleteColumns", req)

    def get_replica_num(self):
        req = GetReplicaNumReq(sessionId=self.__session_id)
        resp = self.__execute("getReplicaNum", req)
        return resp.replicaNum

    def insert_row_records(self, paths, timestamps, values_list, data_type_list, tags_list=None, timePrecision=None):
        if len(paths) == 0 or len(timestamps) == 0 or len(values_list) == 0 or len(data_type_list) == 0:
            raise RuntimeError("invalid insert request")
        if len(paths) != len(data_type_list):
            raise RuntimeError("the sizes of paths and data_type_list should be equal")
        if len(timestamps) != len(values_list):
            raise RuntimeError("the sizes of timestamps and values_list should be equal")
        if tags_list is not None and len(tags_list) != len(paths):
            raise RuntimeError("the sizes of paths, values_list, tags_list and data_type_list should be equal")

        # 保证时间戳递增
        index = [x for x in range(len(timestamps))]
        index = sorted(index, key=lambda x: timestamps[x])
        timestamps = sorted(timestamps)
        sorted_values_list = []
        for i in range(len(values_list)):
            sorted_values_list.append(values_list[index[i]])

        # 保证序列递增
        index = [x for x in range(len(paths))]
        index = sorted(index, key=lambda x: paths[x])
        paths = sorted(paths)
        # 重排数据类型
        sorted_data_type_list = []
        sorted_tags_list = []
        for i in index:
            sorted_data_type_list.append(data_type_list[i])

        if tags_list is not None:
            for i in index:
                sorted_tags_list.append(tags_list[i])

        # 重排数据
        for i in range(len(sorted_values_list)):
            values = []
            for j in range(len(paths)):
                values.append(sorted_values_list[i][index[j]])
            sorted_values_list[i] = values

        values_buffer_list = []
        bitmap_buffer_list = []
        for i in range(len(timestamps)):
            values = sorted_values_list[i]
            values_buffer_list.append(row_values_to_bytes(values, sorted_data_type_list))
            bitmap = Bitmap(len(values))
            for j in range(len(values)):
                if values[j] is not None:
                    bitmap.set(j)
            bitmap_buffer_list.append(bitmap_to_bytes(bitmap.get_bytes()))

        req = InsertRowRecordsReq(sessionId=self.__session_id, paths=paths, keys=timestamps_to_bytes(timestamps),
                                  valuesList=values_buffer_list,
                                  bitmapList=bitmap_buffer_list, dataTypeList=sorted_data_type_list,
                                  tagsList=sorted_tags_list, timePrecision=timePrecision)
        self.__execute("insertRowRecords", req)

    def insert_non_aligned_row_records(self, paths, timestamps, values_list, data_type_list, tags_list=None,
                                       timePrecision=None):
        if len(paths) == 0 or len(timestamps) == 0 or len(values_list) == 0 or len(data_type_list) == 0:
            raise RuntimeError("invalid insert request")
        if len(paths) != len(data_type_list):
            raise RuntimeError("the sizes of paths and data_type_list should be equal")
        if len(timestamps) != len(values_list):
            raise RuntimeError("the sizes of timestamps and values_list should be equal")
        if tags_list is not None and len(tags_list) != len(paths):
            raise RuntimeError("the sizes of paths, values_list, tags_list and data_type_list should be equal")

        # 保证时间戳递增
        index = [x for x in range(len(timestamps))]
        index = sorted(index, key=lambda x: timestamps[x])
        timestamps = sorted(timestamps)
        sorted_values_list = []
        for i in range(len(values_list)):
            sorted_values_list.append(values_list[index[i]])

        # 保证序列递增
        index = [x for x in range(len(paths))]
        index = sorted(index, key=lambda x: paths[x])
        paths = sorted(paths)
        # 重排数据类型
        sorted_data_type_list = []
        sorted_tags_list = []
        for i in index:
            sorted_data_type_list.append(data_type_list[i])

        if tags_list is not None:
            for i in index:
                sorted_tags_list.append(tags_list[i])

        # 重排数据
        for i in range(len(sorted_values_list)):
            values = []
            for j in range(len(paths)):
                values.append(sorted_values_list[i][index[j]])
            sorted_values_list[i] = values

        values_buffer_list = []
        bitmap_buffer_list = []
        for i in range(len(timestamps)):
            values = sorted_values_list[i]
            values_buffer_list.append(row_values_to_bytes(values, sorted_data_type_list))
            bitmap = Bitmap(len(values))
            for j in range(len(values)):
                if values[j] is not None:
                    bitmap.set(j)
            bitmap_buffer_list.append(bitmap_to_bytes(bitmap.get_bytes()))

        req = InsertNonAlignedRowRecordsReq(sessionId=self.__session_id, paths=paths,
                                            keys=timestamps_to_bytes(timestamps), valuesList=values_buffer_list,
                                            bitmapList=bitmap_buffer_list, dataTypeList=sorted_data_type_list,
                                            tagsList=sorted_tags_list, timePrecision=timePrecision)
        self.__execute("insertNonAlignedRowRecords", req)

    def insert_column_records(self, paths, timestamps, values_list, data_type_list, tags_list=None, timePrecision=None):
        if len(paths) == 0 or len(timestamps) == 0 or len(values_list) == 0 or len(data_type_list) == 0:
            raise RuntimeError("invalid insert request")
        if len(paths) != len(data_type_list):
            raise RuntimeError("the sizes of paths and data_type_list should be equal")
        if len(paths) != len(values_list):
            raise RuntimeError("the sizes of paths and values_list should be equal")
        if tags_list is not None and len(paths) != len(tags_list):
            raise RuntimeError("the sizes of paths, valuesList, dataTypeList and tagsList should be equal")

        # 保证时间戳递增
        index = [x for x in range(len(timestamps))]
        index = sorted(index, key=lambda x: timestamps[x])
        timestamps = sorted(timestamps)
        values_list = [[values[i] for i in index] for values in values_list]

        # 保证序列递增
        index = [x for x in range(len(paths))]
        index = sorted(index, key=lambda x: paths[x])
        paths = sorted(paths)
        # 重排数据类型
        sorted_values_list = []
        sorted_data_type_list = []
        sorted_tags_list = []
        for i in index:
            sorted_values_list.append(values_list[i])
            sorted_data_type_list.append(data_type_list[i])
        if tags_list is not None:
            for i in index:
                sorted_tags_list.append(tags_list[i])

        values_buffer_list = []
        bitmap_buffer_list = []
        for i in range(len(paths)):
            values = sorted_values_list[i]
            values_buffer_list.append(column_values_to_bytes(values, sorted_data_type_list[i]))
            bitmap = Bitmap(len(timestamps))
            for j in range(len(timestamps)):
                if values[j] is not None:
                    bitmap.set(j)
            bitmap_buffer_list.append(bitmap_to_bytes(bitmap.get_bytes()))

        req = InsertColumnRecordsReq(sessionId=self.__session_id, paths=paths,
                                     keys=timestamps_to_bytes(timestamps),
                                     valuesList=values_buffer_list,
                                     bitmapList=bitmap_buffer_list, dataTypeList=sorted_data_type_list,
                                     tagsList=sorted_tags_list, timePrecision=timePrecision)
        self.__execute("insertColumnRecords", req)

    def insert_non_aligned_column_records(self, paths, timestamps, values_list, data_type_list, tags_list=None,
                                          timePrecision=None):
        if len(paths) == 0 or len(timestamps) == 0 or len(values_list) == 0 or len(data_type_list) == 0:
            raise RuntimeError("invalid insert request")
        if len(paths) != len(data_type_list):
            raise RuntimeError("the sizes of paths and data_type_list should be equal")
        if len(paths) != len(values_list):
            raise RuntimeError("the sizes of paths and values_list should be equal")
        if tags_list is not None and len(paths) != len(tags_list):
            raise RuntimeError("the sizes of paths, valuesList, dataTypeList and tagsList should be equal")

        # 保证时间戳递增
        index = [x for x in range(len(timestamps))]
        index = sorted(index, key=lambda x: timestamps[x])
        timestamps = sorted(timestamps)
        values_list = [[values[i] for i in index] for values in values_list]

        # 保证序列递增
        index = [x for x in range(len(paths))]
        index = sorted(index, key=lambda x: paths[x])
        paths = sorted(paths)
        # 重排数据类型
        sorted_values_list = []
        sorted_data_type_list = []
        sorted_tags_list = []
        for i in index:
            sorted_values_list.append(values_list[i])
            sorted_data_type_list.append(data_type_list[i])
        if tags_list is not None:
            for i in index:
                sorted_tags_list.append(tags_list[i])

        values_buffer_list = []
        bitmap_buffer_list = []
        for i in range(len(paths)):
            values = sorted_values_list[i]
            values_buffer_list.append(column_values_to_bytes(values, sorted_data_type_list[i]))
            bitmap = Bitmap(len(timestamps))
            for j in range(len(timestamps)):
                if values[j] is not None:
                    bitmap.set(j)
            bitmap_buffer_list.append(bitmap_to_bytes(bitmap.get_bytes()))

        req = InsertNonAlignedColumnRecordsReq(sessionId=self.__session_id, paths=paths,
                                               keys=timestamps_to_bytes(timestamps),
                                               valuesList=values_buffer_list,
                                               bitmapList=bitmap_buffer_list, dataTypeList=sorted_data_type_list,
                                               tagsList=sorted_tags_list, timePrecision=timePrecision)
        self.__execute("insertNonAlignedColumnRecords", req)

    def insert_df(self, df: pd.DataFrame, prefix: str = ""):
        """
        insert dataframe data into IGinX
        :param df: dataframe that contains data
        :param prefix: (optional) path names in IGinX
               must contain '.'. If columns in dataframe does not meet the requirement, a prefix can be used
        """
        dataset = column_dataset_from_df(df, prefix)
        paths, keys, value_list, type_list = dataset.get_insert_args()
        self.insert_column_records(paths, keys, value_list, type_list)

    def query(self, paths, start_time, end_time, timePrecision=None, tags_list=None):
        """
        :param tags_list: (optional) only query time series with these tags, a list of {tag key: [tag values]}.
               The other query methods accept it as well
        """
        req = QueryDataReq(sessionId=self.__session_id, paths=Session.merge_and_sort_paths(paths),
                           startKey=start_time, endKey=end_time, tagsList=tags_list or None,
                           timePrecision=timePrecision)
        resp = self.__execute("queryData", req)
        paths = resp.paths
        data_types = resp.dataTypeList
        raw_data_set = resp.queryDataSet
        return QueryDataSet(paths, data_types, raw_data_set.keys, raw_data_set.valuesList, raw_data_set.bitmapList)

    def last_query(self, paths, start_time=0, timePrecision=None, tags_list=None):
        if len(paths) == 0:
            logger.warning("paths shouldn't be empty")
            return None
        req = LastQueryReq(sessionId=self.__session_id, paths=Session.merge_and_sort_paths(paths), startKey=start_time,
                           tagsList=tags_list or None, timePrecision=timePrecision)
        resp = self.__execute("lastQuery", req)
        paths = resp.paths
        data_types = resp.dataTypeList
        raw_data_set = resp.queryDataSet
        return QueryDataSet(paths, data_types, raw_data_set.keys, raw_data_set.valuesList,
                            raw_data_set.bitmapList)

    def downsample_query_no_interval(self, paths, type, precision, timePrecision=None, tags_list=None):
        return self.downsample_query(paths, MIN_KEY, MAX_KEY, type, precision, timePrecision, tags_list)


    def downsample_query(self, paths, start_time, end_time, type, precision, timePrecision=None, tags_list=None):
        req = DownsampleQueryReq(sessionId=self.__session_id, paths=paths, startKey=start_time, endKey=end_time,
                                 aggregateType=type,
                                 precision=precision, tagsList=tags_list or None, timePrecision=timePrecision)
        resp = self.__execute("downsampleQuery", req)
        paths = resp.paths
        data_types = resp.dataTypeList
        raw_data_set = resp.queryDataSet
        return QueryDataSet(paths, data_types, raw_data_set.keys, raw_data_set.valuesList,
                            raw_data_set.bitmapList)

    def aggregate_query(self, paths, start_time, end_time, type, timePrecision=None, tags_list=None):
        req = AggregateQueryReq(sessionId=self.__session_id, paths=paths, startKey=start_time, endKey=end_time,
                                aggregateType=type, tagsList=tags_list or None, timePrecision=timePrecision)
        resp = self.__execute("aggregateQuery", req)
        return AggregateQueryDataSet(resp=resp, type=type)

    def delete_data(self, path, start_time, end_time, timePrecision=None):
        self.batch_delete_data([path], start_time, end_time, timePrecision)

    def batch_delete_data(self, paths, start_time, end_time, timePrecision=None, tags_list=None,
                          tag_filter_type=None):
        """
        :param tags_list: (optional) only delete data with these tags, a list of {tag key: [tag values]}
        :param tag_filter_type: (optional) TagFilterType that tells how tags_list is matched, Or by default
        """
        req = DeleteDataInColumnsReq(sessionId=self.__session_id, paths=paths, startKey=start_time, endKey=end_time,
                                     timePrecision=timePrecision)
        if tags_list:
            req.tagsList = tags_list
            req.filterType = tag_filter_type
        self.__execute("deleteDataInColumns", req)

    def add_user(self, username, password, auths):
        req = AddUserReq(sessionId=self.__session_id, username=username, password=password, auths=auths)
        self.__execute("addUser", req)

    def delete_user(self, username):
        req = DeleteUserReq(sessionId=self.__session_id, username=username)
        self.__execute("deleteUser", req)

    def update_user(self, username, password=None, auths=None):
        req = UpdateUserReq(sessionId=self.__session_id, username=username)
        if password:
            req.password = password
        if auths:
            req.auths = auths
        self.__execute("updateUser", req)

    def get_cluster_info(self):
        req = GetClusterInfoReq(sessionId=self.__session_id)
        resp = self.__execute("getClusterInfo", req)
        return ClusterInfo(resp)

    def execute_sql(self, statement):
        req = ExecuteSqlReq(sessionId=self.__session_id, statement=statement)
        resp = self.__execute("executeSql", req)
        if resp.type == SqlType.RegisterTask and not os.path.isabs(resp.UDFModulePath):
            # IGinX leaves a relative path to the client, since they may have different working directories
            req.statement = replace_module_path(statement, resp.UDFModulePath)
            resp = self.__execute("executeSql", req)
        return resp

    def execute_statement(self, statement, fetch_size=2147483647):
        req = ExecuteStatementReq(sessionId=self.__session_id, statement=statement, fetchSize=fetch_size)
        resp = self.__execute("executeStatement", req)
        return StatementExecuteDataSet(self, resp.queryId, resp.columns, resp.dataTypeList, fetch_size,
                                       resp.queryDataSet.valuesList, resp.queryDataSet.bitmapList, resp.exportStreamDir,
                                       resp.exportCSV, resp.warningMsg)

    def load_csv(self, statement):
        req = ExecuteSqlReq(sessionId=self.__session_id, statement=statement)
        resp = self.__execute("executeSql", req)

        path = resp.loadCsvPath
        file = Path(path)
        if not file.is_file():
            raise ValueError(f"{path} is not a file!")
        if not path.endswith(".csv"):
            raise ValueError(f"The file name must end with [.csv], {path} doesn't satisfy the requirement!")

        chunk_size = 1024 * 1024
        filename = "{}-{}.csv".format(self.__session_id, time.time() * 1000)
        with open(file, 'rb') as f:
            offset = 0
            while chunk := f.read(chunk_size):
                chunk_data = FileChunk(
                    fileName=filename,
                    offset=offset,
                    data=chunk,
                    chunkSize=len(chunk)
                )
                self.upload_file_chunk(chunk_data)
                offset += len(chunk)

        return self.execute_load_csv(statement, filename)

    def upload_file_chunk(self, chunk):
        """
        Upload a FileChunk, to be loaded by execute_load_csv. Use load_csv to upload and load a whole file at once
        """
        req = UploadFileReq(sessionId=self.__session_id, fileChunk=chunk)
        self.__execute("uploadFileChunk", req)

    def execute_load_csv(self, statement, file_name):
        """
        Execute a LOAD DATA statement on a file that was uploaded as file_name by upload_file_chunk
        """
        req = LoadCSVReq(sessionId=self.__session_id, statement=statement, csvFileName=file_name)
        return self.__execute("loadCSV", req)

    def execute_register_task(self, statement, is_remote=None):
        """
        Register UDFs or transformers with a CREATE FUNCTION statement
        :param statement: its path is a python file or module directory on the client
        :param is_remote: whether to upload the module instead of letting IGinX read the path itself.
               By default, it is uploaded unless IGinX runs on this machine. Set it if IGinX runs in a container
        """
        if is_remote is None:
            is_remote = not is_local_host(self.__host)
        req = ExecuteSqlReq(sessionId=self.__session_id, statement=statement, remoteSession=is_remote)
        resp = self.__execute("executeSql", req)
        if resp.type != SqlType.RegisterTask:
            raise ValueError(f"not a CREATE FUNCTION statement: {statement}")
        path = resp.UDFModulePath
        if os.path.isabs(path) and not is_remote:
            # already registered
            return LoadUDFResp(status=resp.status, UDFModulePath=path)
        if not os.path.exists(path):
            raise FileNotFoundError(f"{path} does not exist!")

        req = LoadUDFReq(sessionId=self.__session_id, statement=replace_module_path(statement, path),
                         udfFile=zip_module(path) if is_remote else b"", isRemote=is_remote)
        return self.__execute("loadUDF", req)

    def commit_transform_job(self, task_info_list, export_type, file_name=None, schedule=None, stop_on_failure=True):
        """
        :param task_info_list: list of TaskInfo
        :param export_type: ExportType
        :param file_name: (optional) output file of IGinX, for ExportType.FILE
        :param schedule: (optional) when to run the job, immediately and once by default
        :param stop_on_failure: (optional) whether to stop a scheduled job once it fails
        :return: job id
        """
        req = CommitTransformJobReq(sessionId=self.__session_id, taskList=task_info_list, exportType=export_type,
                                    fileName=file_name, schedule=schedule, stopOnFailure=stop_on_failure)
        return self.__execute("commitTransformJob", req).jobId

    def commit_transform_job_by_yaml(self, file_path):
        """
        :param file_path: path of a YAML file on the client that describes the job
        :return: job id
        """
        req = load_transform_job(file_path)
        req.sessionId = self.__session_id
        return self.__execute("commitTransformJob", req).jobId

    def commit_transform_job_by_statement(self, statement):
        """
        :param statement: COMMIT TRANSFORM JOB statement, its path is a YAML file on the client.
               execute_sql only parses such a statement but does not commit the job
        :return: job id
        """
        resp = self.execute_sql(statement)
        if resp.type != SqlType.CommitTransformJob:
            raise ValueError(f"not a COMMIT TRANSFORM JOB statement: {statement}")
        return self.commit_transform_job_by_yaml(resp.jobYamlPath)

    def query_transform_job_status(self, job_id):
        """
        :return: JobState
        """
        req = QueryTransformJobStatusReq(sessionId=self.__session_id, jobId=job_id)
        return self.__execute("queryTransformJobStatus", req).jobState

    def show_eligible_job(self, job_state=None):
        """
        :param job_state: (optional) JobState of the jobs, all jobs by default
        :return: {JobState: [job ids]}
        """
        req = ShowEligibleJobReq(sessionId=self.__session_id, jobState=job_state)
        return self.__execute("showEligibleJob", req).jobStateMap

    def cancel_transform_job(self, job_id):
        req = CancelTransformJobReq(sessionId=self.__session_id, jobId=job_id)
        self.__execute("cancelTransformJob", req)

    def curve_match(self, paths, start_time, end_time, curve_query, curve_unit):
        """
        Find where the data is most similar to a curve
        :param curve_query: list of values that describe the curve
        :param curve_unit: interval between the keys of two adjacent values of the curve
        """
        req = CurveMatchReq(sessionId=self.__session_id, paths=paths, startKey=start_time, endKey=end_time,
                            curveQuery=curve_query, curveUnit=curve_unit)
        resp = self.__execute("curveMatch", req)
        return CurveMatchResult(resp.matchedKey, resp.matchedPath)

    # load all files in a directory into IGinX database
    def load_directory(self, dir_path, chunk_size=1024 * 10):
        all_files = [os.path.join(dir_path, f) for f in os.listdir(dir_path) if
                     os.path.isfile(os.path.join(dir_path, f))]
        for file_path in all_files:
            print(f"Reading file: {file_path}")
            self.load_file_by_chunks(file_path, chunk_size)
            print(f"Load file: {file_path} into IGinX succeeded.")

    # divide file into chunks(default:10KB)
    def load_file_by_chunks(self, file_path, chunk_size):
        step = self.decide_log_step(file_path)
        with open(file_path, 'rb') as file:
            index = 0
            while True:
                chunk = file.read(chunk_size)
                if not chunk:
                    break
                self.process_file_chunk(chunk, file_path, index, index % step == 0)
                index += 1

    def decide_log_step(self, file_path):
        file_size = Path(file_path).stat().st_size
        # 100MB以内
        if file_size < 100 * 1024 * 1024:
            return 10  # 每10块记录一次
        # 100MB到1GB
        elif file_size < 1 * 1024 * 1024 * 1024:
            return 100  # 每100块记录一次
        # 大于1GB
        else:
            return 1000  # 每1000块记录一次


    # insert file chunk data into IGinX
    # index will be key, chunk will be value
    def process_file_chunk(self, chunk, file_path, index, is_report):
        file_name = os.path.basename(file_path).replace("-", "_")
        file_dir = os.path.basename(os.path.dirname(file_path)).replace("-", "_")
        if file_name.__contains__("-") or file_dir.__contains__("-"):
            print(f"Warning occurred processing file {file_path}: File name: {file_name} and last dir: {file_dir}/ can't contain \"-\"")
            print(f"\t\t \"-\" will be replaced with \"_\"")
            file_name = file_name.replace("-", "_")
            file_dir = file_dir.replace("-", "_")
        data_path = file_dir + "." + str(file_name).replace(".", "_")
        # 若干个块一报，避免大文件报太多
        if is_report:
            print(f"Processing #{index} file chunk and more chunks...")
        self.insert_row_records(paths=[data_path], timestamps=[index], values_list=[[chunk]],
                                data_type_list=[DataType.BINARY])

    def export_to_file(self, statement):
        resp = self.execute_statement(statement)
        if resp.get_export_stream_dir():
            self.export_stream(resp)
        if resp.get_export_csv():
            self.export_csv(resp)

    def export_stream(self, resp):
        dir_path = resp.get_export_stream_dir()

        if not os.path.exists(dir_path):
            os.makedirs(dir_path)
        if not os.path.isdir(dir_path):
            raise ValueError(f"{dir_path} is not a directory!")

        final_cnt = len(resp.columns())
        columns = list(resp.columns())
        count_map = {}

        for i in range(len(columns)):
            origin_column = columns[i]
            if origin_column == "key":
                columns[i] = ""
                final_cnt -= 1
                continue

            count = count_map.get(origin_column, 0)
            count += 1
            count_map[origin_column] = count

            # 重复的列名在列名后面加上(1),(2)...
            if count >= 2:
                columns[i] = os.path.join(dir_path, f"{origin_column}({count - 1})")
            else:
                columns[i] = os.path.join(dir_path, origin_column)

            # 若将要写入的文件存在，删除之
            if os.path.exists(columns[i]):
                os.remove(columns[i])

        while resp.has_more():
            cache = self.cache_result_byte_array(resp, True)
            self.export_byte_stream(cache, columns)

        resp.close()

        print(f"Successfully wrote {final_cnt} file(s) to directory: \"{os.path.abspath(dir_path)}\".")

    def export_byte_stream(self, binary_data_list, columns):
        for i, column in enumerate(columns):
            if not column:
                continue

            try:
                # 如果文件不存在，则创建并打开文件；否则，以追加模式打开文件
                mode = 'ab' if os.path.exists(column) else 'wb'
                with open(column, mode) as fos:
                    for value in binary_data_list:
                        # 写入对应列的数据
                        fos.write(value[i-1])
            except IOError as e:
                raise RuntimeError(f"Encounter an error when writing file {column}, because {e}")

    def cache_result_byte_array(self, dataset, remove_key):
        cache = []
        row_index = 0
        fetch_size = 1000
        types = list(dataset.types())
        if remove_key:
            types.pop(0)

        while dataset.has_more() and row_index < fetch_size:
            byte_value = dataset.next_row_as_bytes(True)
            if byte_value:
                cache.append(byte_value)
            row_index += 1
        return cache

    # 仿照java代码编写，未经测试，需要注意
    def export_csv(self, resp):
        export_csv = resp.get_export_csv()

        path = export_csv.exportCsvPath
        if not path.endswith(".csv"):
            raise ValueError(f"The file name must end with [.csv], {path} doesn't satisfy the requirement!")

        # 删除原来的csv文件，新建一个新的csv文件
        if os.path.exists(path):
            os.remove(path)
        directory = os.path.dirname(path)
        if not os.path.exists(directory):
            os.makedirs(directory)
        with open(path, 'w', newline='') as file:  # newline='' 是为了防止在Windows上写入额外的空行
            writer = csv.writer(file)
            has_key = resp.columns()[0] == "key"

            if export_csv.isExportHeader:
                header_names = ["key"] if not has_key else []
                header_names.extend(resp.columns())
                writer.writerow(header_names)

            index = 0
            while resp.has_more():
                index += 1
                print(f"Writing #{index} 1000 records into file: {os.path.abspath(path)}...")
                cache = self.cache_result(resp, True)
                writer.writerows(cache)

        print(f"Successfully wrote csv file: \"{os.path.abspath(path)}\".")

    def cache_result(self, dataset, skip_header):
        has_key = dataset.columns()[0] == "key"
        cache = []
        if not skip_header:
            cache.append(dataset.columns())

        row_index = 0
        fetch_size = 1000

        while dataset.has_more() and row_index < fetch_size:
            row = dataset.next()
            if row:
                str_row = []
                if has_key:
                    key = datetime.fromtimestamp(row[0]).strftime("%Y-%m-%d %H:%M:%S")
                    str_row.append(key)
                    for i in range(1, len(row)):
                        if isinstance(row[i], bytes):
                            str_row.append(row[i].decode("utf-8"))
                        else:
                            str_row.append(str(row[i]))
                else:
                    str_row = [value.decode("utf-8") if isinstance(value, bytes) else str(value) for value in row]
                cache.append(str_row)
                row_index += 1

        return cache

    def get_debug_info(self, payload, typ):
        req = DebugInfoReq(payload=payload, payloadType=typ)
        resp = self.__execute("debugInfo", req)
        return resp.payload

    def _fetch(self, query_id, fetch_size):
        req = FetchResultsReq(sessionId=self.__session_id, queryId=query_id, fetchSize=fetch_size)
        resp = self.__execute("fetchResults", req)
        return (resp.hasMoreResults, resp.queryDataSet)

    def _close_statement(self, query_id):
        req = CloseStatementReq(sessionId=self.__session_id, queryId=query_id)
        self.__execute("closeStatement", req)

    @staticmethod
    def verify_status(status):
        if status.code != Session.SUCCESS_CODE:
            raise RuntimeError(f"Error occurs: {status.message}")

    @staticmethod
    def merge_and_sort_paths(paths):
        for path in paths:
            if path == '*':
                return ['*']

        prefixes = []
        for path in paths:
            index = path.find('*')
            if index != -1:
                prefixes.append(path[:index])

        if len(prefixes) == 0:
            return sorted(paths)

        merged_paths = []
        for path in paths:
            if '*' not in path:
                skip = False
                for prefix in prefixes:
                    if path.startswith(prefix):
                        skip = True
                        break
                if skip:
                    continue
            merged_paths.append(path)

        return sorted(merged_paths)
