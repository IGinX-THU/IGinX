#!/usr/bin/env python3
"""Execute whole existing regression classes and reject missing or skipped coverage."""
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET

from indagent_ci import REGRESSIONS, ROOT


def methods(name, sources):
    source = sources[name].read_text(encoding="utf-8")
    # These regression classes use ordinary JUnit 4 methods, including inherited ones.
    source = re.sub(r"/\*.*?\*/|//[^\n]*", "", source, flags=re.S)
    result = {}
    parent = re.search(r"\bclass\s+" + re.escape(name) + r"\s+extends\s+(\w+)", source)
    if parent:
        result.update(methods(parent.group(1), sources))
    pattern = r"((?:\s*@\w+(?:\([^)]*\))?\s*)+)(?:public\s+)?void\s+(\w+)\s*\("
    for match in re.finditer(pattern, source):
        if re.search(r"@Test\b", match.group(1)):
            result[match.group(2)] = bool(re.search(r"@Ignore\b", match.group(1)))
    if not result:
        raise ValueError("No JUnit methods found in " + name)
    return result


def verify_report(report, expected):
    suite = ET.parse(report).getroot()
    found, skipped = set(), set()
    for case in suite.iter("testcase"):
        name = case.get("name")
        if case.find("failure") is not None or case.find("error") is not None:
            raise ValueError("Failed method: " + str(name))
        if case.find("skipped") is not None:
            if not expected.get(name, False):
                raise ValueError("Unexpected skipped method: " + str(name))
            skipped.add(name)
        else:
            found.add(name)
    required = {name for name, ignored in expected.items() if not ignored}
    if not required or not required <= found:
        raise ValueError("Missing executed methods: " + str(required - found))
    return {"executed": sorted(found), "declared_ignored": sorted(skipped)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", type=int, choices=range(8))
    args = parser.parse_args()
    sources = {file.stem: file for file in (ROOT / "test/src/test/java").rglob("*.java")}
    maven = shutil.which("mvn.cmd" if os.name == "nt" else "mvn")
    if not maven:
        raise RuntimeError("Maven is required")
    reports = ROOT / "test/target/surefire-reports"
    evidence = ROOT / "target/security-evidence"
    evidence.mkdir(parents=True, exist_ok=True)
    results, failed = {}, []
    for name in REGRESSIONS[args.stage]:
        expected = methods(name, sources)
        # Remove only this class's old XML, so a successful no-op cannot pass verification.
        for report in reports.glob("TEST-*." + name + ".xml"):
            report.unlink()
        command = [sys.executable, str(ROOT / ".github/scripts/test/run_bounded.py"),
                   "--timeout", "900", "--label", name, "--retry-downloads", "2", "--",
                   maven, "-B", "-P!format", "test", "-Dtest=" + name, "-DfailIfNoTests=false"]
        code = subprocess.run(command, cwd=ROOT).returncode
        try:
            if code:
                raise ValueError("Maven exit=" + str(code))
            files = list(reports.glob("TEST-*." + name + ".xml"))
            if len(files) != 1:
                raise ValueError("Expected exactly one fresh report for " + name)
            results[name] = verify_report(files[0], expected)
        except (ValueError, OSError, ET.ParseError) as error:
            failed.append(name)
            results[name] = {"error": str(error)}
            print(name + ": " + str(error), flush=True)
        (evidence / "focused-regression.json").write_text(
            json.dumps({"stage": args.stage, "classes": results}, indent=2) + "\n", encoding="utf-8")
    if failed:
        raise SystemExit("Failed regressions: " + ", ".join(failed))


if __name__ == "__main__":
    main()
