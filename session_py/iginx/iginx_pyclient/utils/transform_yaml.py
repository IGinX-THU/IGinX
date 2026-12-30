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

"""Reads the same transform job YAML files as the Java session (YAMLReader and JobFromYAML)."""

from ..thrift.rpc.ttypes import (
    CommitTransformJobReq,
    DataFlowType,
    Email,
    ExportType,
    Notification,
    TaskInfo,
    TaskType,
)

JOB_KEYS = ["taskList", "exportType", "exportFile", "schedule", "stopOnFailure", "notification"]
TASK_KEYS = ["taskType", "dataFlowType", "timeout", "pyTaskName", "outputPrefix", "sqlList"]
NOTIFICATION_KEYS = ["email"]
EMAIL_KEYS = ["hostName", "smtpPort", "userName", "password", "from", "to"]


def load_transform_job(file_path):
    """
    :param file_path: path of the YAML file on the client
    :return: a CommitTransformJobReq whose sessionId still has to be set
    """
    # imported here so that the rest of the session works without PyYAML
    import yaml

    with open(file_path, "r", encoding="utf-8") as f:
        # BaseLoader keeps every scalar a string, so that values such as schedules are not turned into dates or numbers
        content = yaml.load(f, Loader=yaml.BaseLoader)

    job = _read_mapping(content, JOB_KEYS, "transform job")
    tasks = _to_list(_required(job, "taskList", "transform job"), "taskList")
    export_type = _required(job, "exportType", "transform job")

    return CommitTransformJobReq(
        taskList=[_to_task_info(task) for task in tasks],
        exportType=ExportType.LOG if export_type.lower() == "none" else _to_enum(ExportType, export_type, "exportType"),
        fileName=job.get("exportFile"),
        schedule=job.get("schedule"),
        stopOnFailure=_to_bool(job.get("stopOnFailure", "true"), "stopOnFailure"),
        notification=_to_notification(job.get("notification")),
    )


def _to_task_info(content):
    task = _read_mapping(content, TASK_KEYS, "task")
    task_type = _to_enum(TaskType, _required(task, "taskType", "task"), "taskType")
    timeout = int(task.get("timeout", 0))
    if task_type == TaskType.SQL:
        # a SQL task can only be a stream, so its dataFlowType is optional and ignored
        return TaskInfo(taskType=task_type, dataFlowType=DataFlowType.STREAM, timeout=timeout,
                        sqlList=_to_list(_required(task, "sqlList", "SQL task"), "sqlList"))
    return TaskInfo(taskType=task_type,
                    dataFlowType=_to_enum(DataFlowType, _required(task, "dataFlowType", "Python task"), "dataFlowType"),
                    timeout=timeout,
                    pyTaskName=_required(task, "pyTaskName", "Python task"),
                    outputPrefix=task.get("outputPrefix"))


def _to_notification(content):
    if content is None:
        return Notification()
    email = _read_mapping(content, NOTIFICATION_KEYS, "notification").get("email")
    if email is None:
        return Notification()
    email = _read_mapping(email, EMAIL_KEYS, "email")
    return Notification(email=Email(
        hostName=_required(email, "hostName", "email"),
        smtpPort=email.get("smtpPort", "465"),
        username=_required(email, "userName", "email"),
        password=_required(email, "password", "email"),
        fromAddr=_required(email, "from", "email"),
        toAddrs=_to_list(_required(email, "to", "email"), "to"),
    ))


def _read_mapping(content, keys, name):
    """Match keys regardless of case, drop empty values, and reject unknown keys rather than ignore a misspelled one."""
    if not isinstance(content, dict):
        raise ValueError(f"{name} must be a mapping")
    known_keys = {key.lower(): key for key in keys}
    result = {}
    for key, value in content.items():
        known_key = known_keys.get(key.lower())
        if known_key is None:
            raise ValueError(f"unknown key '{key}' in {name}")
        if value not in ("", "~", "null"):
            result[known_key] = value
    return result


def _required(mapping, key, name):
    if key not in mapping:
        raise ValueError(f"{key} of {name} is required")
    return mapping[key]


def _to_list(value, name):
    if not isinstance(value, list):
        raise ValueError(f"{name} must be a list")
    return value


def _to_enum(enum, value, name):
    result = enum._NAMES_TO_VALUES.get(value.upper())
    if result is None:
        raise ValueError(f"invalid {name}: {value}")
    return result


def _to_bool(value, name):
    if value.lower() not in ("true", "false"):
        raise ValueError(f"invalid {name}: {value}")
    return value.lower() == "true"
