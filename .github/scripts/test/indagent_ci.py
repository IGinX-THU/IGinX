#!/usr/bin/env python3
"""Plan the nine stacked PRs; every other PR keeps the complete regression suite."""
import argparse
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[3]
BRANCHES = [
    "codex/indagent-pr-0-test-discovery",
    "codex/indagent-pr-1-entry-authorization",
    "codex/indagent-pr-2-session-revocation",
    "codex/indagent-pr-3-reserved-paths",
    "codex/indagent-pr-4-rest-mqtt",
    "codex/indagent-pr-5-zookeeper-acl",
    "codex/indagent-pr-6-etcd-auth",
    "codex/indagent-pr-7-filesystem-hmac",
    "codex/indagent-pr-8-replica-count",
]
REGRESSIONS = [
    ["SQLExecutorTest", "UserManagementIT", "SQLSessionIT"],
    ["UserManagementIT", "SQLSessionIT", "SQLSessionPoolIT", "LegacyBehaviorIT"],
    ["UserManagementIT", "SQLSessionPoolIT", "SessionV2IT"],
    ["SQLSessionIT", "TagIT", "CompactionIT", "TransformIT"],
    ["RestIT", "RestAnnotationIT", "UserManagementIT", "LegacyBehaviorIT"],
    ["UserManagementIT", "SQLSessionPoolIT", "SessionV2IT"],
    ["UserManagementIT", "SQLSessionPoolIT", "SessionV2IT"],
    # Match testConfig.properties: SQLSessionIT initializes the fragment layout
    # used by its EXPLAIN assertions; NewSessionIT inserts a different path set.
    ["SQLSessionIT", "NewSessionIT", "CompactionIT"],
]
FULL_JOBS = [
    "unit-test", "unit-mds", "case-regression", "standalone-test",
    "standalone-test-no-optimizer", "db-ce", "db-ce-no-optimizer",
    "standalone-test-no-mac-relational", "standalone-test-no-optimizer-no-mac-relational",
    "standalone-test-no-mac-no-privs-dameng", "standalone-test-no-optimizer-no-mac-no-privs-dameng",
    "standalone-test-oceanbase", "standalone-test-no-optimizer-oceanbase",
    "db-ce-dameng", "db-ce-no-optimizer-dameng", "db-ce-only-linux-relational",
    "db-ce-no-optimizer-only-linux-relational", "standalone-test-vectordb",
    "standalone-test-no-optimizer-vectordb", "db-ce-vectordb", "db-ce-no-optimizer-vectordb",
    "remote-test", "assembly-test", "free-thread-test", "tpc-h-test", "cluster-test", "restart-test",
]


def plan(stage, number, head, head_repo, repository):
    if stage not in range(9):
        raise ValueError("Unknown security patch stage")
    scoped = (
        repository == "IGinX-THU/IGinX" and head_repo == repository
        and number in range(694, 703) and head == BRANCHES[number - 694]
    )
    if scoped and stage != number - 694:
        raise ValueError("PR identity and cumulative test stage disagree")
    full = not scoped or stage == 8
    required = ["test-plan"] + (FULL_JOBS if full else ["unit-test", "focused-regression"])
    if stage:
        required = required + ["security-test"]
    return {
        "stage": stage, "full": full, "required": required,
        "verify_stack": scoped and stage == 8,
        "metadata": ["zookeeper", "etcd"] if stage >= 6 else ["zookeeper"],
        "classes": [] if full else REGRESSIONS[stage],
    }


def check_results(results, required, full=False):
    if not required or "test-plan" not in required:
        raise ValueError("A successful, nonempty test plan is required")
    failures = {job: results.get(job, {}).get("result", "missing")
                for job in required if results.get(job, {}).get("result") != "success"}
    # An unexpected failure must never be hidden by the focused/full distinction.
    failures.update({job: data.get("result") for job, data in results.items()
                     if data.get("result") not in ("success", "skipped")})
    if full:
        failures.update({job: data.get("result") for job, data in results.items()
                         if job != "focused-regression" and data.get("result") != "success"})
    if failures:
        raise ValueError("Required checks did not pass: " + json.dumps(failures, sort_keys=True))


def check_ancestry(head, tips, run):
    if set(tips) != set(BRANCHES[:-1]):
        raise ValueError("All eight predecessor branch tips are required")
    for branch, tip in tips.items():
        if run(["git", "merge-base", "--is-ancestor", tip, head]).returncode:
            raise ValueError(f"{head} does not include latest {branch} ({tip})")


def verify_stack(head, root=ROOT):
    def run(command):
        return subprocess.run(command, cwd=root, check=False, timeout=120)
    refs = [f"+refs/heads/{branch}:refs/remotes/origin/{branch}" for branch in BRANCHES[:-1]]
    subprocess.run(["git", "fetch", "--no-tags", "origin", *refs], cwd=root, check=True, timeout=120)
    tips = {branch: subprocess.check_output(
        ["git", "rev-parse", "refs/remotes/origin/" + branch], cwd=root, text=True).strip()
        for branch in BRANCHES[:-1]}
    check_ancestry(head, tips, run)
    return {"head": head, "predecessors": tips}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["plan", "gate"])
    args = parser.parse_args()
    if args.command == "gate":
        check_results(json.loads(os.environ["JOB_RESULTS"]), json.loads(os.environ["REQUIRED_JOBS"]),
                      os.environ.get("FULL_REGRESSION") == "true")
        if os.environ.get("VERIFY_STACK") == "true":
            verify_stack(os.environ["PR_HEAD_SHA"])
        print("All jobs required by this PR's test plan succeeded.")
        return
    stage_path = ROOT / "docs/quickStarts/security-patch-stage.json"
    stage = json.loads(stage_path.read_text(encoding="utf-8"))["stage"] if stage_path.exists() else 0
    result = plan(stage, int(os.environ.get("PR_NUMBER") or 0), os.environ.get("PR_HEAD", ""),
                  os.environ.get("PR_HEAD_REPO", ""), os.environ.get("GITHUB_REPOSITORY", ""))
    evidence = ROOT / "target/security-evidence"
    evidence.mkdir(parents=True, exist_ok=True)
    if result["verify_stack"]:
        stack = verify_stack(os.environ["PR_HEAD_SHA"])
        (evidence / "stack.json").write_text(json.dumps(stack, indent=2) + "\n", encoding="utf-8")
    (evidence / "ci-plan.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as out:
        for key in ("stage", "full", "required", "metadata", "verify_stack"):
            out.write(key + "=" + json.dumps(result[key]) + "\n")
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
        summary.write("## " + ("Complete regression" if result["full"] else "Focused PR regression") + "\n\n")
        summary.write("Stage: " + str(stage) + "; tested SHA: `" + os.environ.get("GITHUB_SHA", "") + "`\n\n")
        summary.write("Required jobs: " + ", ".join(result["required"]) + "\n\n")
        if result["classes"]:
            summary.write("Existing regression classes: " + ", ".join(result["classes"]) + "\n\n")
        summary.write("Security acceptance remains cumulative for all implemented stages.\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
