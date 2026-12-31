import importlib.util
import json
import os
import signal
import subprocess
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("run_bounded", Path(__file__).with_name("run_bounded.py"))
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class DeadlineTests(unittest.TestCase):
    def test_nested_deadline_limits_and_propagates_the_parent_budget(self):
        with tempfile.TemporaryDirectory() as root, patch.dict(os.environ, {
                runner.PARENT_DEADLINE: str(time.time() + runner.CLEANUP_SECONDS + 8)}):
            script = "import os; print(os.environ['IGINX_CI_DEADLINE'])"
            code = runner.run([sys.executable, "-c", script], 3600, "nested", root=root)
            self.assertEqual(0, code)
            details = json.loads(next(Path(root).rglob("result.json")).read_text())
            self.assertGreater(details["budget_seconds"], 0)
            self.assertLessEqual(details["budget_seconds"], 8)
            self.assertEqual(float(next(Path(root).rglob("attempt-1.log")).read_text()),
                             details["deadline"])

    def test_exhausted_parent_skips_launch_and_retries(self):
        with tempfile.TemporaryDirectory() as root, patch.dict(os.environ, {
                runner.PARENT_DEADLINE: str(time.time() + 1)}), patch.object(runner.subprocess, "Popen") as launch:
            code = runner.run([sys.executable, "-c", "pass"], 3600, "exhausted", retries=2, root=root)
            launch.assert_not_called()
            self.assertEqual(124, code)
            details = json.loads(next(Path(root).rglob("result.json")).read_text())
            self.assertEqual("budget_exhausted", details["status"])
            self.assertEqual(0, details["budget_seconds"])

    def test_child_cleans_up_while_parent_still_has_time(self):
        parent = time.time() + runner.CLEANUP_SECONDS + 0.6
        with tempfile.TemporaryDirectory() as root, patch.dict(os.environ, {
                runner.PARENT_DEADLINE: str(parent), "GITHUB_ACTIONS": "false"}):
            code = runner.run([sys.executable, "-c", "import time; time.sleep(30)"], 3600, "nested", root=root)
            self.assertEqual(124, code)
            self.assertLess(time.time(), parent)
            details = json.loads(next(Path(root).rglob("result.json")).read_text())
            self.assertEqual("timed_out", details["status"])
            self.assertEqual(124, details["exit_code"])
            self.assertLessEqual(details["budget_seconds"], 0.61)

    def test_unicode_output_does_not_stop_draining_a_legacy_console(self):
        with tempfile.TemporaryDirectory() as root:
            # More than a pipe buffer: losing the copier must not hang the child
            # or truncate the evidence after the first non-ASCII SQL identifier.
            payload = ("中文列名\n" + "complete output\n" * 10000).encode("utf-8")
            child = ("import sys; sys.stdout.buffer.write(('\\u4e2d\\u6587\\u5217\\u540d\\n' + "
                     "'complete output\\n' * 10000).encode('utf-8')); sys.stdout.flush(); sys.exit(7)")
            script = (
                "import runpy, sys; runner = runpy.run_path(sys.argv[1]); "
                "sys.exit(runner['run']([sys.executable, '-c', sys.argv[3]], 10, 'unicode', root=sys.argv[2]))"
            )
            environment = dict(os.environ, PYTHONIOENCODING="cp1252:strict")
            result = subprocess.run(
                [sys.executable, "-c", script, str(Path(runner.__file__).resolve()), root, child],
                env=environment, capture_output=True, timeout=20)
            self.assertEqual(7, result.returncode, result.stderr.decode("utf-8", errors="replace"))
            self.assertNotIn(b"UnicodeEncodeError", result.stderr)
            self.assertEqual(payload, next(Path(root).rglob("attempt-1.log")).read_bytes())

    def test_exit_status_and_output_are_preserved(self):
        with tempfile.TemporaryDirectory() as root:
            code = runner.run([sys.executable, "-c", "print('evidence', flush=True); raise SystemExit(7)"], 10, "failure", root=root)
            self.assertEqual(7, code)
            logs = list(Path(root).rglob("attempt-1.log"))
            self.assertEqual(1, len(logs))
            self.assertIn("evidence", logs[0].read_text())

    def test_timeout_terminates_the_command(self):
        with tempfile.TemporaryDirectory() as root:
            code = runner.run([sys.executable, "-c", "import time; time.sleep(60)"], 0.2, "timeout", root=root)
            self.assertEqual(124, code)
            self.assertEqual(1, len(list(Path(root).rglob("timeout.txt"))))

    def test_build_clean_cannot_remove_diagnostics(self):
        # Exercise both successful builds and failures after clean, with the log still open.
        for exit_code in (0, 7):
            with self.subTest(exit_code=exit_code), tempfile.TemporaryDirectory() as root:
                target = Path(root) / "target"
                target.mkdir()
                (target / "old-build.txt").write_text("stale build")
                script = (
                    "import pathlib, shutil, sys, time; "
                    "root = pathlib.Path(sys.argv[1]).resolve(); target = root / 'target'; "
                    "assert target.resolve().parent == root; "
                    "print('before clean', flush=True); "
                    "deadline = time.monotonic() + 5\n"
                    "while not list(root.rglob('attempt-1.log')):\n"
                    "    assert time.monotonic() < deadline, 'log was not opened'\n"
                    "    time.sleep(0.01)\n"
                    "shutil.rmtree(target)\n"
                    "print('clean completed', flush=True)\n"
                    "raise SystemExit(int(sys.argv[2]))\n"
                )
                self.assertEqual(exit_code, runner.run(
                    [sys.executable, "-c", script, root, str(exit_code)], 10, "clean", root=root))
                self.assertFalse(target.exists())
                logs = list((Path(root) / ".ci-diagnostics").rglob("attempt-1.log"))
                self.assertEqual(1, len(logs))
                self.assertIn("before clean", logs[0].read_text())
                self.assertIn("clean completed", logs[0].read_text())

    def test_timeout_terminates_descendants_in_separate_sessions(self):
        with tempfile.TemporaryDirectory() as root:
            pidfile = Path(root) / "child.pid"
            script = (
                "import os, subprocess, sys, time; from pathlib import Path; "
                "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'], "
                "start_new_session=(os.name != 'nt')); "
                "Path(sys.argv[1]).write_text(str(child.pid)); time.sleep(60)"
            )
            code = runner.run([sys.executable, "-c", script, str(pidfile)], 1, "descendants", root=root)
            self.assertEqual(124, code)
            pid = int(pidfile.read_text())
            try:
                if os.name == "nt":
                    result = subprocess.run(["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
                                            capture_output=True, text=True, timeout=5)
                    self.assertNotIn(f'"{pid}"', result.stdout)
                else:
                    result = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)],
                                            capture_output=True, text=True, timeout=5)
                    self.assertTrue(not result.stdout.strip() or result.stdout.strip().startswith("Z"),
                                    "Detached descendant is still running: " + result.stdout)
            finally:
                try:
                    os.kill(pid, signal.SIGTERM)
                except (ProcessLookupError, PermissionError):
                    pass
                except OSError as error:
                    # Windows can report ERROR_INVALID_PARAMETER once taskkill removed the PID.
                    if os.name != "nt" or getattr(error, "winerror", None) != 87:
                        raise

    def test_assertions_are_never_retried_as_download_failures(self):
        network = "[ERROR] Could not transfer artifact: HTTP Status: 429"
        self.assertTrue(runner.download_failure(network))
        self.assertFalse(runner.download_failure(network + "\nTests run: 3, Failures: 1"))
        self.assertFalse(runner.download_failure("[ERROR] There are test failures"))

    def test_downloads_of_the_build_are_retried(self):
        driver = ("[ERROR] Failed to execute goal org.apache.maven.plugins:maven-antrun-plugin:3.0.0:run "
                  "(download-dameng-jdbc) on project iginx-dependency: An Ant BuildException has occured: "
                  "Can't get https://raw.githubusercontent.com/IGinX-THU/IGinX-resources/main/resources/"
                  "dameng-jdbc-1.8-SNAPSHOT.jar to /iginx/dependency/src/main/resources/dameng-jdbc-1.8-SNAPSHOT.jar")
        compiler = ("[ERROR] Failed to execute goal com.googlecode.maven-download-plugin:download-maven-plugin:"
                    "1.9.0:wget (get-thrift-executable-fallback) on project iginx-thrift: General error: : "
                    "Could not get content after 3 failed attempts. -> [Help 1]")
        for error in (driver, compiler):
            with self.subTest(error=error):
                self.assertTrue(runner.download_failure(error))
                self.assertFalse(runner.download_failure(error.replace("[ERROR]", "[INFO]")))
                self.assertFalse(runner.download_failure(error + "\nTests run: 1, Failures: 1"))
        self.assertFalse(runner.download_failure(driver.replace("Can't get https://", "Can't copy ")))
        self.assertFalse(runner.download_failure(compiler.replace("Could not get content after", "Checksum mismatch")))

    def test_central_rate_limit_uses_mirror_but_assertions_do_not_retry(self):
        with tempfile.TemporaryDirectory() as root:
            executable = Path(root) / ("mvn.cmd" if os.name == "nt" else "mvn")
            error = "[ERROR] Could not transfer artifact from https://repo.maven.apache.org/maven2: HTTP Status: 429"
            if os.name == "nt":
                executable.write_text('@echo off\nif "%1"=="--settings" (\n echo mirror-retry\n exit /b 0\n)\necho ' + error + '\nexit /b 1\n')
            else:
                executable.write_text('#!/bin/sh\nif [ "$1" = "--settings" ]; then echo mirror-retry; exit 0; fi\necho "' + error + '"\nexit 1\n')
                executable.chmod(0o700)
            with patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}), patch.object(runner.time, "sleep"):
                self.assertEqual(0, runner.run([str(executable), "test"], 60, "mirror", retries=1, root=root))
            logs = list(Path(root).rglob("attempt-2.log"))
            self.assertEqual(1, len(logs))
            self.assertIn("mirror-retry", logs[0].read_text())
            with patch.dict(os.environ, {"GITHUB_ACTIONS": "false"}):
                self.assertEqual([str(executable), "-U", "test"], runner.retry_command([str(executable), "test"], error))

    def test_collection_failure_refreshes_metadata_without_hiding_test_failures(self):
        error = ("[ERROR] Failed to execute goal on project iginx-core: "
                 "Could not collect dependencies for project cn.edu.tsinghua:iginx-core\n"
                 "[ERROR] No versions available for com.bugsnag:bugsnag:jar:[3.0,4.0) within specified range")
        for mode, expected_code, expected_attempts in (("recovered", 0, 2), ("persistent", 1, 2),
                                                       ("assertion", 1, 1)):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as root:
                root = Path(root)
                script = root / "maven.py"
                output = error + ("\nTests run: 1, Failures: 1" if mode == "assertion" else "")
                script.write_text(
                    "import json, sys\nfrom pathlib import Path\n"
                    f"calls = Path({str(root / 'calls.jsonl')!r})\n"
                    "with calls.open('a', encoding='utf-8') as stream:\n"
                    "    stream.write(json.dumps(sys.argv[1:]) + '\\n')\n"
                    f"if {mode!r} == 'recovered' and '-U' in sys.argv:\n"
                    "    print('refreshed version metadata'); sys.exit(0)\n"
                    f"print({output!r})\nsys.exit(1)\n", encoding="utf-8")
                executable = root / ("mvn.cmd" if os.name == "nt" else "mvn")
                if os.name == "nt":
                    executable.write_text(f'@"{sys.executable}" "{script}" %*\n@exit /b %errorlevel%\n')
                else:
                    executable.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{script}" "$@"\n')
                    executable.chmod(0o700)
                arguments = ["test", "-Dtest=OriginalIT", "-P-format", "-s", "custom-settings.xml"]
                with patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}), patch.object(runner.time, "sleep"):
                    code = runner.run([str(executable), *arguments], 60, "metadata", retries=1, root=root)
                self.assertEqual(expected_code, code)
                calls = [json.loads(line) for line in (root / "calls.jsonl").read_text().splitlines()]
                self.assertEqual(expected_attempts, len(calls))
                self.assertEqual(arguments, calls[0])
                if expected_attempts == 2:
                    self.assertEqual(["-U", *arguments], calls[1])

    def test_missing_release_retry_refreshes_maven_failure_cache(self):
        with tempfile.TemporaryDirectory() as root:
            executable = Path(root) / ("mvn.cmd" if os.name == "nt" else "mvn")
            error = "[ERROR] PluginResolutionException: release was not found during a previous attempt"
            if os.name == "nt":
                executable.write_text('@echo off\nif "%1"=="-U" (\n echo refreshed-repository\n exit /b 0\n)\necho ' + error + '\nexit /b 1\n')
            else:
                executable.write_text('#!/bin/sh\nif [ "$1" = "-U" ]; then echo refreshed-repository; exit 0; fi\necho "' + error + '"\nexit 1\n')
                executable.chmod(0o700)
            with patch.object(runner.time, "sleep"):
                self.assertEqual(0, runner.run([str(executable), "test"], 60, "missing-release", retries=1, root=root))
            logs = list(Path(root).rglob("attempt-2.log"))
            self.assertEqual(1, len(logs))
            self.assertIn("refreshed-repository", logs[0].read_text())
            command = [str(executable), "-U", "test"]
            self.assertEqual(command, runner.retry_command(command, error))

    def test_missing_central_artifact_uses_mirror_without_retrying_assertions(self):
        error = ("[ERROR] Could not find artifact org.apache.maven.plugins:maven-antrun-plugin:jar:3.0.0 "
                 "in central (https://repo.maven.apache.org/maven2)")
        for assertion_failed in (False, True):
            with self.subTest(assertion_failed=assertion_failed), tempfile.TemporaryDirectory() as root:
                root = Path(root)
                script = root / "maven.py"
                output = error + ("\nTests run: 1, Failures: 1" if assertion_failed else "")
                script.write_text(
                    "import sys\nif '--settings' in sys.argv:\n"
                    "    print('mirror-retry'); sys.exit(0)\n"
                    f"print({output!r})\nsys.exit(1)\n", encoding="utf-8")
                executable = root / ("mvn.cmd" if os.name == "nt" else "mvn")
                if os.name == "nt":
                    executable.write_text(f'@"{sys.executable}" "{script}" %*\n@exit /b %errorlevel%\n')
                else:
                    executable.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{script}" "$@"\n')
                    executable.chmod(0o700)
                with patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}), patch.object(runner.time, "sleep"):
                    code = runner.run([str(executable), "test"], 60, "missing-central", retries=1, root=root)
                self.assertEqual(1 if assertion_failed else 0, code)
                self.assertEqual(0 if assertion_failed else 1, len(list(root.rglob("attempt-2.log"))))
        with patch.dict(os.environ, {"GITHUB_ACTIONS": "false"}):
            self.assertEqual(["mvn", "-U", "test"], runner.retry_command(["mvn", "test"], error))
        with patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}):
            self.assertEqual(["mvn", "-U", "-s", "custom.xml", "test"],
                             runner.retry_command(["mvn", "-s", "custom.xml", "test"], error))

    def test_import_pom_missing_from_central_retries_without_relaxing_the_gate(self):
        error = ("[ERROR] Non-resolvable import POM: The following artifacts could not be resolved: "
                 "io.grpc:grpc-bom:pom:1.57.2 (absent): Could not find artifact "
                 "io.grpc:grpc-bom:pom:1.57.2 in central (https://repo.maven.apache.org/maven2) "
                 "@ cn.edu.tsinghua:iginx:${revision}, pom.xml, line 273, column 25")
        self.assertTrue(runner.download_failure(error))
        with patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}):
            retry = runner.retry_command(["mvn", "test", "-Dtest=EtcdClusterAuthIT"], error)
        self.assertEqual(["mvn", "--settings"], retry[:2])
        self.assertEqual(["-U", "test", "-Dtest=EtcdClusterAuthIT"], retry[3:])
        self.assertFalse(runner.download_failure(error + "\nTests run: 1, Failures: 1"))
        self.assertFalse(runner.download_failure(error.replace("in central", "in custom")))
        self.assertFalse(runner.download_failure(error.replace("[ERROR]", "[INFO]")))
        self.assertFalse(runner.download_failure(error.replace(
            "https://repo.maven.apache.org/maven2", "https://repo.maven.apache.org.evil.invalid/maven2")))

    def test_missing_artifact_mirror_requires_its_exact_central_repository(self):
        diagnostics = [
            "[INFO] Could not find artifact library:jar:1 in central (https://repo.maven.apache.org/maven2)",
            "[INFO] https://repo.maven.apache.org/maven2\n[ERROR] Could not find artifact library:jar:1 in custom (https://other.invalid)",
            "[ERROR] Could not find artifact library:jar:1 in custom (https://repo.maven.apache.org/maven2)",
        ]
        for url in ("http://repo.maven.apache.org/maven2", "https://repo.maven.apache.org.evil.invalid/maven2",
                    "https://repo.maven.apache.org@evil.invalid/maven2", "https://user@repo.maven.apache.org/maven2",
                    "https://evil.invalid/?mirror=https://repo.maven.apache.org/maven2",
                    "https://repo.maven.apache.org:8443/maven2", "https://repo.maven.apache.org:invalid/maven2"):
            diagnostics.append(f"[ERROR] Could not find artifact library:jar:1 in central ({url})")
        with patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}):
            for error in diagnostics:
                with self.subTest(error=error):
                    self.assertFalse(runner.central_missing_artifact(error))
                    self.assertEqual(["mvn", "-U", "test"], runner.retry_command(["mvn", "test"], error))

    def test_central_mirror_requires_the_exact_https_origin(self):
        urls = [
            "https://repo.maven.apache.org.evil.invalid/maven2",
            "https://evil-repo.maven.apache.org/maven2",
            "https://repo.maven.apache.org@evil.invalid/maven2",
            "https://evil.invalid/repo.maven.apache.org/maven2",
            "https://evil.invalid/?mirror=https://repo.maven.apache.org/maven2",
            "https://evil.invalid/#https://repo.maven.apache.org/maven2",
            "https://user@repo.maven.apache.org/maven2",
            "https://repo.maven.apache.org:8443/maven2",
            "http://repo.maven.apache.org/maven2",
            "https://repo.maven.apache.org:invalid/maven2",
            "https://[repo.maven.apache.org/maven2",
        ]
        with patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}):
            for url in urls:
                with self.subTest(url=url):
                    error = f"[ERROR] Could not transfer artifact from {url}: HTTP Status: 429"
                    self.assertEqual(["mvn", "-U", "test"], runner.retry_command(["mvn", "test"], error))

    def test_central_mirror_accepts_real_transfer_diagnostics(self):
        diagnostics = [
            "[ERROR] Could not transfer artifact from https://repo.maven.apache.org/maven2: HTTP Status: 429",
            "[ERROR] Could not transfer artifact from/to central (https://repo.maven.apache.org/maven2): status code: 429, reason phrase: Too Many Requests (429)",
            "[WARNING] Could not transfer metadata from/to central (https://REPO.MAVEN.APACHE.ORG:443/maven2): status: 429",
            "[ERROR] Transfer failed for https://repo.maven.apache.org/maven2/library.jar: HTTP 429",
        ]
        with patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}):
            for error in diagnostics:
                with self.subTest(error=error):
                    command = runner.retry_command(["mvn", "test"], error)
                    self.assertEqual("--settings", command[1])
                    self.assertEqual("maven-central-mirror.xml", Path(command[2]).name)
                    self.assertEqual(["-U", "test"], command[3:])

    def test_central_mirror_requires_429_on_the_same_transfer_line(self):
        diagnostics = [
            "[INFO] Repository: https://repo.maven.apache.org/maven2\n[ERROR] Could not transfer artifact from https://evil.invalid/maven2: HTTP Status: 429",
            "[ERROR] Could not transfer artifact from https://repo.maven.apache.org/maven2: HTTP Status: 503\n[ERROR] Could not transfer artifact from https://evil.invalid/maven2: HTTP Status: 429",
            "[ERROR] Could not transfer artifact from https://repo.maven.apache.org/maven2/library/429/library.jar: HTTP Status: 404",
            "[INFO] https://repo.maven.apache.org/maven2: HTTP Status: 429",
        ]
        with patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}):
            for error in diagnostics:
                with self.subTest(error=error):
                    self.assertEqual(["mvn", "-U", "test"], runner.retry_command(["mvn", "test"], error))

    def test_plugin_prefix_download_failure_is_retried_but_invalid_goal_is_not(self):
        error = "[ERROR] NoPluginFoundForPrefixException"
        self.assertFalse(runner.download_failure(error))
        warning = "[WARNING] Could not transfer metadata from https://repo.maven.apache.org: 429\n"
        self.assertTrue(runner.download_failure(warning + error))
        self.assertFalse(runner.download_failure(warning + error + "\nTests run: 1, Failures: 1"))


if __name__ == "__main__":
    unittest.main()
