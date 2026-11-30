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

"""Fail on missing, skipped-only or failed JUnit reports; accepts path:minimum pairs."""
import os
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

# OptimizerIT's existing @Before assumption deliberately excludes these methods
# when the matrix disables all optimizer rules. Keep this exception exact so a
# missing, renamed, added or accidentally skipped test cannot silently pass.
OPTIMIZER_CLASS = "cn.edu.tsinghua.iginx.integration.func.optimizer.OptimizerIT"
OPTIMIZER_METHODS = {
    "testModifyRules", "testFilterPushDownExplain", "testFilterFragmentOptimizer",
    "testColumnPruningAndFragmentPruning", "testConstantPropagation", "testConstantFolding",
    "testDistinctEliminate", "testJoinFactorizationRule", "testOuterJoinEliminate",
    "testInFilterTransformRule", "testAggPushdown", "testAllowNullColumnRule",
}


def verify_report(report, minimum, optimizer_disabled=False):
    if not report.is_file():
        raise ValueError("Missing test report: " + str(report))
    suite = ET.parse(report).getroot()
    executed = int(suite.get("tests", 0)) - int(suite.get("skipped", 0))
    cases = list(suite.iter("testcase"))
    if (int(suite.get("failures", 0)) or int(suite.get("errors", 0))
            or any(case.find("failure") is not None or case.find("error") is not None for case in cases)):
        raise ValueError("Unsuccessful test report: " + str(report))
    if optimizer_disabled and suite.get("name") == OPTIMIZER_CLASS:
        if (int(suite.get("tests", 0)) != len(OPTIMIZER_METHODS)
                or int(suite.get("skipped", 0)) != len(OPTIMIZER_METHODS)
                or len(cases) != len(OPTIMIZER_METHODS)
                or {case.get("name") for case in cases} != OPTIMIZER_METHODS
                or any(case.find("skipped") is None for case in cases)):
            raise ValueError("Unexpected disabled-optimizer report: " + str(report))
        print(f"{OPTIMIZER_CLASS}: {len(cases)} expected skips; optimizer explicitly disabled")
        return
    if executed < minimum:
        raise ValueError("Unsuccessful test report: " + str(report))
    print(f"{suite.get('name')}: {executed} executed")


def main():
    for spec in sys.argv[1:]:
        name, minimum = spec.rsplit(":", 1)
        try:
            verify_report(Path(name), int(minimum),
                          os.environ.get("IGINX_TEST_OPTIMIZER_DISABLED") == "true")
        except (ValueError, ET.ParseError) as error:
            raise SystemExit(str(error)) from error


if __name__ == "__main__":
    main()
