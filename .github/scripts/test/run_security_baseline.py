#!/usr/bin/env python3
"""Compile the audit's original revision; do not substitute only selected patched classes."""
from pathlib import Path
import argparse
import json
import os
import shutil
import subprocess
import zipfile
from jupiter_reports import clear_reports, filesystem_results, verify_jupiter

ROOT = Path(__file__).resolve().parents[3]
BASELINE = "51b58d9f6"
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
    run([maven, "-B", "-P!format", "-pl", "dependency,core,dataSource/filesystem", "-am", "test-compile", "-DskipTests"], original, "build-original.log")
    if args.jupiter:
        command = [maven, "-B", "-P!format", "-pl", "dependency,dataSource/filesystem", "-am", "test-compile", "org.apache.maven.plugins:maven-surefire-plugin:3.5.2:test", "-Duser.timezone=Asia/Shanghai"]
        clear_reports(original)
        run(command + ["-Dmaven.test.failure.ignore=true"], original, "jupiter-original.log")
        clear_reports(ROOT)
        run(command + ["-Dmaven.test.failure.ignore=false"], ROOT, "jupiter-current.log")
        before, after = filesystem_results(original), filesystem_results(ROOT)
        verify_jupiter(before, after)
        (DIRECTORY / "jupiter-comparison.json").write_text(json.dumps({"baseline": BASELINE, "before": before, "result": after}, indent=2) + "\n")
        print(f"FileSystem Jupiter: {len(after['methods'])} current methods, zero failures/errors/skips; original historical failures recorded separately.")
        return
    run([maven, "-B", "-P!format", "-pl", "dependency,dataSource/filesystem", "-am", "test", "-Dtest=BaselineNegativeControlsIT,MqttLegacyIT", "-DfailIfNoTests=false", "-Diginx.acceptance.baselineRoot=" + str(original)], ROOT, "counterexamples.log")
    import sys
    subprocess.run([sys.executable, str(ROOT / ".github/scripts/test/assert_test_reports.py"), "dataSource/filesystem/target/surefire-reports/TEST-cn.edu.tsinghua.iginx.filesystem.security.BaselineNegativeControlsIT.xml:2", "dataSource/filesystem/target/surefire-reports/TEST-cn.edu.tsinghua.iginx.filesystem.security.MqttLegacyIT.xml:1"], cwd=ROOT, check=True)


if __name__ == "__main__":
    main()
