#!/usr/bin/env python3
"""Compile the audit's original revision; do not substitute only selected patched classes."""
from pathlib import Path
import argparse
import json
import os
import shutil
import subprocess
import zipfile
from jupiter_reports import clear_reports, filesystem_results, verify_jupiter, jupiter_classes
import paired_controls

ROOT = Path(__file__).resolve().parents[3]
BASELINE = "51b58d9f66643742ab37c66defe8d7634c4bedae"
DIRECTORY = ROOT / "target/security-baseline"


def run(command, cwd, log, allow_test_failures=False):
    print("Running:", " ".join(str(arg) for arg in command), flush=True)
    with (DIRECTORY / log).open("w", encoding="utf-8") as out:
        result = subprocess.run([os.sys.executable, str(ROOT / ".github/scripts/test/run_bounded.py"), "--timeout", "900", "--label", log, "--retry-downloads", "2", "--", *command], cwd=cwd, stdout=out, stderr=subprocess.STDOUT)
    if result.returncode and not allow_test_failures:
        print((DIRECTORY / log).read_text(encoding="utf-8", errors="replace")[-12000:])
        raise SystemExit(result.returncode)
    return result.returncode


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--jupiter", action="store_true", help="Compare all original FileSystem JUnit 5 tests; do not hide pre-existing failures")
    args = parser.parse_args()
    DIRECTORY.mkdir(parents=True, exist_ok=True)
    original = DIRECTORY / "original"
    archive = DIRECTORY / "original.zip"
    subprocess.run(["git", "archive", "--format=zip", "--output=" + str(archive), BASELINE], cwd=ROOT, check=True)
    with zipfile.ZipFile(archive) as source:
        for member in source.infolist():
            assert not Path(member.filename).is_absolute() and ".." not in Path(member.filename).parts
        source.extractall(original)
    maven = shutil.which("mvn.cmd" if os.name == "nt" else "mvn")
    assert maven, "Maven is required"
    run([maven, "-B", "-P!format", "-pl", "dependency,core,optimizer,dataSource/filesystem", "-am", "test-compile", "-DskipTests"], original, "build-original.log")
    if args.jupiter:
        command = [maven, "-B", "-P!format", "-pl", "dependency,dataSource/filesystem", "-am", "test-compile", "org.apache.maven.plugins:maven-surefire-plugin:3.5.2:test", "-Duser.timezone=Asia/Shanghai"]
        clear_reports(original)
        run(command + ["-Dmaven.test.failure.ignore=true"], original, "jupiter-original.log")
        clear_reports(ROOT)
        run(command + ["-Dmaven.test.failure.ignore=false", "-Dtest=" + ",".join(jupiter_classes()),
                       "-Dsurefire.failIfNoSpecifiedTests=false"], ROOT, "jupiter-current.log")
        before, after = filesystem_results(original), filesystem_results(ROOT)
        verify_jupiter(before, after)
        (DIRECTORY / "jupiter-comparison.json").write_text(json.dumps({"baseline": BASELINE, "before": before, "result": after}, indent=2) + "\n")
        print(f"FileSystem Jupiter: {len(after['methods'])} current methods, zero failures/errors/skips; original historical failures recorded separately.")
        return
    run([maven, "-B", "-P!format", "-pl", "dependency,dataSource/filesystem", "-am", "test", "-Dtest=BaselineNegativeControlsIT,MqttLegacyIT", "-Dsurefire.failIfNoSpecifiedTests=false", "-Diginx.acceptance.baselineRoot=" + str(original)], ROOT, "counterexamples.log")
    import sys
    subprocess.run([sys.executable, str(ROOT / ".github/scripts/test/assert_test_reports.py"), "dataSource/filesystem/target/surefire-reports/TEST-cn.edu.tsinghua.iginx.filesystem.security.BaselineNegativeControlsIT.xml:2", "dataSource/filesystem/target/surefire-reports/TEST-cn.edu.tsinghua.iginx.filesystem.security.MqttLegacyIT.xml:1"], cwd=ROOT, check=True)
    reports = ROOT / "dataSource/filesystem/target/surefire-reports"
    for phase in ("before", "after"):
        for group in paired_controls.GROUPS:
            (DIRECTORY / (group + "-" + phase + ".jsonl")).unlink(missing_ok=True)
        for name in paired_controls.METHODS:
            (reports / ("TEST-cn.edu.tsinghua.iginx.filesystem.security." + name + ".xml")).unlink(missing_ok=True)
        command = [maven, "-B", "-P!format", "-pl", "dependency,dataSource/filesystem", "-am", "test",
                   "-Dsurefire.failIfNoSpecifiedTests=false", "-Dtest=" + ",".join(paired_controls.METHODS), "-Duser.timezone=Asia/Shanghai"]
        if phase == "before":
            command.append("-Diginx.acceptance.baselineRoot=" + str(original))
        run(command, ROOT, "paired-" + phase + ".log")
        paired_controls.verify_reports(reports)
        for name in paired_controls.METHODS:
            shutil.copy2(reports / ("TEST-cn.edu.tsinghua.iginx.filesystem.security." + name + ".xml"),
                         DIRECTORY / (name + "-" + phase + ".xml"))
    reference = json.loads(paired_controls.REFERENCE.read_text(encoding="utf-8"))
    assert reference["baseline"] == BASELINE
    summary = paired_controls.verify(DIRECTORY, reference)
    import hashlib
    summary["server_classes"] = {}
    # The physical optimizer moved from the optimizer module to core after BASELINE.
    for name, before, after, source in (
            ("core", "core", "core", "cn/edu/tsinghua/iginx/IginxWorker.class"),
            ("optimizer", "optimizer", "core", "cn/edu/tsinghua/iginx/physical/optimizer/naive/NaivePhysicalOptimizer.class")):
        summary["server_classes"][name] = {
            phase: hashlib.sha256((folder / module / "target/classes" / source).read_bytes()).hexdigest()
            for phase, folder, module in (("before", original, before), ("after", ROOT, after))}
        assert len(set(summary["server_classes"][name].values())) == 2, "Baseline classes were substituted"
    (DIRECTORY / "paired-controls-summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"{summary['controls']} exact runtime controls verified before and after the patch")


if __name__ == "__main__":
    main()
