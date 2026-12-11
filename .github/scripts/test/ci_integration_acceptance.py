"""Selected acceptance checks using the real nested Windows Maven/JVM process chain."""

import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location("run_bounded", Path(__file__).with_name("run_bounded.py"))
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)
CLASS = "cn.edu.tsinghua.iginx.integration.controller."


def evidence_directory(label):
    parent = (ROOT / ".ci-diagnostics" if os.environ.get("GITHUB_ACTIONS") == "true"
              else Path(tempfile.mkdtemp(prefix="iginx-ci-acceptance-")))
    directory = parent / (label + "-" + str(time.time_ns()))
    print("Acceptance evidence: " + str(directory), flush=True)
    return directory


class CiIntegrationTests(unittest.TestCase):
    def selected(self, directory, scenario, extra=(), timeout=360):
        directory.mkdir(parents=True, exist_ok=True)
        evidence = directory / "nested.properties"
        environment = {
            "IGINX_CI_TASK_FILE": str(directory / "tasks.txt"),
            "IGINX_CI_CASE": scenario,
            "IGINX_CI_EVIDENCE": str(evidence),
            "IGINX_CI_MAVEN_PROJECTS": "dependency,test",
            "IGINX_CI_IT_TIMEOUT": "120" if scenario == "hang" else "360",
        }
        with patch.dict(os.environ, environment):
            code = runner.run(
                ["mvn", "-B", "-P-format", "-pl", "dependency,test", "-am",
                 "-Dtest=ControllerProcessIT#runNested", "-DfailIfNoTests=false", *extra, "test"],
                timeout, "controller-" + scenario, root=directory)
        return code, evidence

    def test_nested_timeout_preserves_code_and_stack(self):
        directory = evidence_directory("nested")
        code, evidence = self.selected(directory / "hang", "hang")
        self.assertEqual(1, code, "Controller Maven must report the nested timeout as a test failure")
        self.assertTrue(evidence.is_file(), "The nested JVM must enter the selected IT before timeout")
        pid = next(line.split("=", 1)[1] for line in evidence.read_text().splitlines()
                   if line.startswith("pid="))
        stacks = list((directory / "hang").rglob("jstack-" + pid + ".txt"))
        self.assertEqual(1, len(stacks), "Capture the hung Surefire JVM, not only the Maven launcher")
        self.assertIn("BoundedProcessIT.runWorkload", stacks[0].read_text(encoding="utf-8"))
        result_files = list((directory / "hang").rglob("result.json"))
        records = [json.loads(path.read_text()) for path in result_files]
        self.assertTrue(any(row["exit_code"] == 124 and row["reason"] == "timeout" for row in records))
        report = ROOT / "test/target/surefire-reports" / ("TEST-" + CLASS + "ControllerProcessIT.xml")
        self.assertIn("Controller timeout: exit code 124; tests: BoundedProcessIT#runWorkload",
                      report.read_text(encoding="utf-8"))
        shutil.copy2(report, directory / "controller-timeout.xml")
        if os.name == "nt":
            alive = subprocess.run(["tasklist", "/FI", "PID eq " + pid, "/FO", "CSV", "/NH"],
                                   capture_output=True, text=True, timeout=10)
            self.assertNotIn('"' + pid + '"', alive.stdout)
        else:
            alive = subprocess.run(["ps", "-o", "stat=", "-p", pid],
                                   capture_output=True, text=True, timeout=10)
            self.assertTrue(not alive.stdout.strip() or alive.stdout.strip().startswith("Z"))
        code, _ = self.selected(directory / "failure", "failure")
        self.assertEqual(1, code)
        self.assertIn("Controller failure: exit code 1; tests: BoundedProcessIT#runWorkload",
                      report.read_text(encoding="utf-8"))
        self.assertFalse(list((directory / "failure").rglob("timeout.txt")))
        shutil.copy2(report, directory / "controller-assertion.xml")

    def test_empty_repository_supports_offline_nested_maven(self):
        directory = evidence_directory("cold-repository")
        directory.mkdir(parents=True, exist_ok=True)
        # Keep the cold cache outside the diagnostic artifact, including on local runs.
        with tempfile.TemporaryDirectory(prefix="iginx-cold-maven-") as repository:
            self.assertEqual([], list(Path(repository).iterdir()))
            settings = str(ROOT / ".github/maven-central-mirror.xml")
            environment = {
                "IGINX_CI_MAVEN_SETTINGS": settings,
                "IGINX_CI_MAVEN_SETTINGS_FILE": str(directory / "selected-settings.json"),
                "IGINX_MAVEN_REPOSITORY": repository,
                "IGINX_MAVEN_OFFLINE": "false",
                "IGINX_MAVEN_USER_SETTINGS": "",
                "MAVEN_ARGS": "",
            }
            with patch.dict(os.environ, environment):
                self.assertEqual(0, runner.run(
                    ["mvn", "-B", "-P-format", "-pl", "dependency,test", "-am", "-DskipTests", "install"],
                    2400, "cold-prewarm", retries=2, root=directory))
                code, _ = self.selected(directory / "online", "smoke", timeout=600)
                self.assertEqual(0, code, "Prewarm the actual parent and nested Surefire provider")
                code, evidence = self.selected(directory / "offline", "smoke", extra=("-o",), timeout=600)
                self.assertEqual(0, code, "Both Maven processes must work offline using the cold-prewarmed cache")
                properties = evidence.read_text(encoding="iso-8859-1")
                self.assertIn("offline=true", properties)
                self.assertIn("google-central", Path(settings).read_text())
                for name in ("ControllerProcessIT", "BoundedProcessIT"):
                    report = ROOT / "test/target/surefire-reports" / ("TEST-" + CLASS + name + ".xml")
                    suite = ET.parse(report).getroot()
                    self.assertEqual("1", suite.attrib["tests"])
                    for counter in ("failures", "errors", "skipped"):
                        self.assertEqual("0", suite.attrib.get(counter, "0"))
                    shutil.copy2(report, directory / ("offline-" + name + ".xml"))
                logs = [path.read_text(encoding="utf-8", errors="replace")
                        for path in (directory / "offline").rglob("attempt-1.log")]
                self.assertGreaterEqual(len(logs), 2)
                self.assertFalse(any("Downloading from" in log for log in logs))


if __name__ == "__main__":
    unittest.main()
