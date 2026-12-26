#!/usr/bin/env python3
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

"""Reject skipped or missing history and expansion methods even if Maven exits zero."""
import os
from pathlib import Path
import sys
import xml.etree.ElementTree as ET


def check(folder, method, layout):
    for suite in ("FileSystemHistoryDataGenerator", "FileSystemCapacityExpansionIT"):
        matches = []
        for report in folder.glob(f"TEST-*.{suite}.xml"):
            matches.extend(case for case in ET.parse(report).iter("testcase")
                           if case.get("name") == method)
        print(f"{layout} {suite}#{method} executed={len(matches)}")
        if len(matches) != 1 or any(matches[0].find(tag) is not None
                                    for tag in ("failure", "error", "skipped")):
            raise SystemExit(f"Expected exactly one successful {layout} {suite}#{method}")


if __name__ == "__main__":
    check(Path("test/target/surefire-reports"), sys.argv[1],
          os.environ.get("IGINX_FS_HISTORY_FORMAT", "DEFAULT"))
