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

"""Fail closed when PR #716's selected tests or required jobs did not run."""

import json
import os
from pathlib import Path
import sys
import xml.etree.ElementTree as ET


BRANCHES = {
    "codex/pr716-a": "a",
    "codex/pr716-b1": "b1",
    "codex/pr716-d": "d",
    "codex/pr716-c1": "c1",
}
STACK_BASES = {
    "codex/pr716-a": "main",
    "codex/pr716-b1": "codex/pr716-a",
    "codex/pr716-d": "codex/pr716-b1",
    "codex/pr716-c1": "codex/pr716-d",
}
POOL_TEST = "cn.edu.tsinghua.iginx.engine.physical.AbstractTaskThreadPoolExecutorTest"
ETCD_TEST = "cn.edu.tsinghua.iginx.integration.mds.ETCDSyncProtocolTest"
# Each subsequent PR adds its own manifest and execution steps.
EXPECTED = {
    "c1": {
        "cn.edu.tsinghua.iginx.integration.func.udf.TransformIT#mixedStageKeepsFinitePythonBudget",
        "cn.edu.tsinghua.iginx.integration.func.udf.TransformIT#manualCancelWaitsForPythonExit",
        "cn.edu.tsinghua.iginx.transform.exec.TransformTimeoutAndOverlapTest#scheduledEveryJobDoesNotOverlapAndSkipsOverdueCatchUpRuns",
        "cn.edu.tsinghua.iginx.integration.func.udf.TransformIT#blockedSqlStopsAtNextBoundary",
    },
    "d": {
        "ci_integration_acceptance.CiIntegrationTests#test_nested_timeout_preserves_code_and_stack",
        "test_run_bounded.DeadlineTests#test_central_rate_limit_uses_mirror_but_assertions_do_not_retry",
        "ci_integration_acceptance.CiIntegrationTests#test_empty_repository_supports_offline_nested_maven",
    },
    "b1": {
        ETCD_TEST + "#proposalWrittenBeforeWatchRegistrationIsDelivered",
        ETCD_TEST + "#voteWrittenBeforeWatchRegistrationIsDelivered",
        ETCD_TEST + "#compactionSignalsRetryWithoutDuplicateCommit",
    },
    "a": {
        POOL_TEST + "#shutdownIdlePoolDoesNotCleanUpCallerThreadInterpreter",
        POOL_TEST + "#workerThreadCleansUpItsOwnInterpreterOnExitWithoutTouchingCaller",
        POOL_TEST + "#cleanupInterpreterRemovesThreadLocalState",
    },
}
FULL_JOBS = {
    "unit-test", "unit-mds", "case-regression", "standalone-test",
    "standalone-test-no-optimizer", "db-ce", "db-ce-no-optimizer",
    "standalone-test-no-mac-relational",
    "standalone-test-no-optimizer-no-mac-relational",
    "standalone-test-no-mac-no-privs-dameng",
    "standalone-test-no-optimizer-no-mac-no-privs-dameng",
    "standalone-test-oceanbase", "standalone-test-no-optimizer-oceanbase",
    "db-ce-dameng", "db-ce-no-optimizer-dameng", "db-ce-only-linux-relational",
    "db-ce-no-optimizer-only-linux-relational", "standalone-test-vectordb",
    "standalone-test-no-optimizer-vectordb", "db-ce-vectordb",
    "db-ce-no-optimizer-vectordb", "remote-test", "assembly-test",
    "free-thread-test", "tpc-h-test", "cluster-test", "restart-test",
}


def output(name, value):
    print("{}={}".format(name, value))
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as stream:
            stream.write("{}={}\n".format(name, value))


def select(event):
    pr = event.get("pull_request", {})
    base = pr.get("base", {})
    head = pr.get("head", {})
    repository = event.get("repository", {}).get("full_name")
    if (repository == "IGinX-THU/IGinX"
            and base.get("ref") in {"main", STACK_BASES.get(head.get("ref"))}
            and base.get("repo", {}).get("full_name") == repository
            and head.get("repo", {}).get("full_name") == repository):
        return BRANCHES.get(head.get("ref"), "full")
    return "full"


def verify_reports(part, directory, method=None):
    expected = EXPECTED[part]
    if method is not None:
        expected = {name for name in expected if name.endswith("#" + method)}
        if len(expected) != 1:
            raise ValueError("Unknown selected method: " + method)
    actual = []
    for path in sorted(Path(directory).glob("TEST-*.xml")):
        root = ET.parse(path).getroot()
        cases = list(root.iter("testcase"))
        if int(root.get("tests", "-1")) != len(cases):
            raise ValueError("Inconsistent test count in {}".format(path))
        for name in ("failures", "errors", "skipped"):
            if int(root.get(name, "0")):
                raise ValueError("{} contains {}".format(path, name))
        for case in cases:
            if any(case.find(name) is not None for name in ("failure", "error", "skipped")):
                raise ValueError("Unsuccessful test in {}".format(path))
            actual.append(case.attrib["classname"] + "#" + case.attrib["name"])
    if len(actual) != len(expected) or set(actual) != expected:
        raise ValueError("Expected {}, executed {}".format(sorted(expected), sorted(actual)))
    output("methods", json.dumps(sorted(actual), separators=(",", ":")))
    output("count", len(actual))


def aggregate(needs):
    if set(needs) != FULL_JOBS | {"select-tests", "pr716-targeted"}:
        raise ValueError("Required job inventory does not match the workflow")
    selection = needs["select-tests"]
    if selection["result"] != "success":
        raise ValueError("Test selection did not succeed")
    part = selection["outputs"]["mode"]
    if part == "full":
        for job in sorted(FULL_JOBS):
            if needs[job]["result"] != "success":
                raise ValueError("{}: {}".format(job, needs[job]["result"]))
    else:
        targeted = needs["pr716-targeted"]
        if targeted["result"] != "success":
            raise ValueError("Required targeted job did not succeed")
        methods = json.loads(targeted["outputs"].get("methods", "[]"))
        expected = EXPECTED[part]
        if (len(methods) != len(expected) or set(methods) != expected
                or targeted["outputs"].get("count") != str(len(expected))):
            raise ValueError("Targeted test evidence is incomplete")
        if any(needs[job]["result"] != "skipped" for job in FULL_JOBS):
            raise ValueError("Unexpected full-matrix execution in targeted mode")
    print("All required checks passed for {}".format(part))


if __name__ == "__main__":
    command = sys.argv[1]
    if command == "select":
        with open(os.environ["GITHUB_EVENT_PATH"], encoding="utf-8") as stream:
            output("mode", select(json.load(stream)))
    elif command == "verify":
        verify_reports(sys.argv[2], sys.argv[3], sys.argv[4] if len(sys.argv) > 4 else None)
    elif command == "aggregate":
        aggregate(json.loads(os.environ["NEEDS_JSON"]))
    else:
        raise ValueError("Unknown command: " + command)
