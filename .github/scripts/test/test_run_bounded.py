import importlib.util
import os
import signal
import subprocess
from pathlib import Path
import sys
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("run_bounded", Path(__file__).with_name("run_bounded.py"))
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class DeadlineTests(unittest.TestCase):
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


if __name__ == "__main__":
    unittest.main()
