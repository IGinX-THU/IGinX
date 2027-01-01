#!/usr/bin/env python3
"""Execute whole existing regression classes and reject missing or skipped coverage."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET

from indagent_ci import REGRESSIONS, ROOT


# Existing exclusions only. A newly ignored regression must not silently reduce coverage.
APPROVED_IGNORES = {
    "RestIT": {"pathValidTest"},
    "TransformIT": {"commitScheduledYamlTestByCronAndCancel", "commitScheduledYamlTestAt10sFromNow"},
}


def class_names(names, source_root):
    result = {}
    for name in names:
        files = list(source_root.rglob(name + ".java"))
        if len(files) != 1:
            raise ValueError("Expected exactly one source for " + name)
        # Maven's source layout gives the binary name; never parse Java source text.
        result[name] = ".".join(files[0].relative_to(source_root).with_suffix("").parts)
    return result


def read_discovery(manifest, classes):
    if not classes or len(set(classes.values())) != len(classes):
        raise ValueError("Expected a nonempty set of distinct regression classes")
    by_class = {qualified: name for name, qualified in classes.items()}
    result = {name: {} for name in classes}
    for line in manifest.read_text(encoding="utf-8").splitlines():
        fields = line.split("\t")
        if len(fields) != 3 or fields[0] not in by_class or not fields[1] or fields[2] not in ("true", "false"):
            raise ValueError("Invalid JUnit discovery record: " + line)
        name, method, ignored = by_class[fields[0]], fields[1], fields[2] == "true"
        if method in result[name]:
            raise ValueError("Duplicate discovered method: " + name + "." + method)
        if ignored and method not in APPROVED_IGNORES.get(name, set()):
            raise ValueError("Unapproved @Ignore: " + name + "." + method)
        result[name][method] = ignored
    for name, found in result.items():
        if not found or all(found.values()):
            raise ValueError("No runnable JUnit methods found in " + name)
    return result


def run_maven(maven, arguments, timeout, label, root=ROOT):
    command = [sys.executable, str(ROOT / ".github/scripts/test/run_bounded.py"),
               "--timeout", str(timeout), "--label", label, "--retry-downloads", "2", "--",
               maven, "-B", "-P!format", "test", "-Dsurefire.failIfNoSpecifiedTests=false", *arguments]
    return subprocess.run(command, cwd=root).returncode


def discover_methods(maven, classes, evidence, root=ROOT):
    manifest = evidence / "junit-discovery.tsv"
    manifest.unlink(missing_ok=True)
    # Surefire supplies the reactor's real test classpath without a new plugin or jar download.
    code = run_maven(maven, ["-Dtest=JUnitDiscoveryTest",
                            "-Diginx.regression.classes=" + ",".join(classes.values()),
                            "-Diginx.regression.output=" + str(manifest.resolve())],
                     180, "junit-discovery", root)
    if code:
        raise ValueError("JUnit discovery failed or timed out: Maven exit=" + str(code))
    return read_discovery(manifest, classes)


def verify_report(report, expected):
    suite = ET.parse(report).getroot()
    found, skipped = set(), set()
    for case in suite.iter("testcase"):
        name = case.get("name")
        if name not in expected or name in found or name in skipped:
            raise ValueError("Unexpected or duplicate reported method: " + str(name))
        if case.find("failure") is not None or case.find("error") is not None:
            raise ValueError("Failed method: " + str(name))
        if case.find("skipped") is not None:
            if not expected.get(name, False):
                raise ValueError("Unexpected skipped method: " + str(name))
            skipped.add(name)
        else:
            found.add(name)
    required = {name for name, ignored in expected.items() if not ignored}
    if not required or not required <= found or set(expected) != found | skipped:
        raise ValueError("Incomplete report; missing executed methods: " + str(required - found)
                         + "; missing records: " + str(set(expected) - (found | skipped)))
    return {"executed": sorted(found), "declared_ignored": sorted(skipped)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", type=int, choices=range(8))
    args = parser.parse_args()
    maven = shutil.which("mvn.cmd" if os.name == "nt" else "mvn")
    if not maven:
        raise RuntimeError("Maven is required")
    reports = ROOT / "test/target/surefire-reports"
    evidence = ROOT / "target/security-evidence"
    evidence.mkdir(parents=True, exist_ok=True)
    results, failed = {}, []
    try:
        classes = class_names(REGRESSIONS[args.stage], ROOT / "test/src/test/java")
        discovered = discover_methods(maven, classes, evidence)
    except (ValueError, OSError) as error:
        (evidence / "focused-regression.json").write_text(
            json.dumps({"stage": args.stage, "discovery_error": str(error)}, indent=2) + "\n", encoding="utf-8")
        raise SystemExit("JUnit discovery failed: " + str(error))
    for name in REGRESSIONS[args.stage]:
        expected = discovered[name]
        # Remove only this class's old XML, so a successful no-op cannot pass verification.
        for report in reports.glob("TEST-*." + name + ".xml"):
            report.unlink()
        code = run_maven(maven, ["-Dtest=" + name], 900, name)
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
