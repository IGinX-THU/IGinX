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

import io
import os
import socket
import zipfile


def is_local_host(host):
    """Whether host is an address of this machine, which is the case exactly when a socket can be bound to it."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.bind((host, 0))
        return True
    except OSError:
        return False


def replace_module_path(statement, path):
    """Make the module path, which is the last literal of a CREATE FUNCTION statement, absolute."""
    head, found, tail = statement.rpartition(path)
    if not found:
        raise ValueError(f"can't find the path {path} in statement: {statement}")
    # forward slashes work on every platform, also when the server runs on another one than the client
    return head + os.path.abspath(path).replace(os.sep, "/") + tail


def zip_module(path):
    """Compress a python file, or a module directory together with its name, into bytes."""
    path = os.path.abspath(path)
    base = os.path.dirname(path)
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED, strict_timestamps=False) as z:
        if os.path.isdir(path):
            for directory, _, files in os.walk(path):
                z.write(directory, os.path.relpath(directory, base))
                for file in files:
                    file_path = os.path.join(directory, file)
                    z.write(file_path, os.path.relpath(file_path, base))
        else:
            z.write(path, os.path.basename(path))
    return buffer.getvalue()
