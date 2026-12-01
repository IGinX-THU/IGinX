import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

from test_influx_startup import bash_executable


SCRIPT = Path(__file__).resolve().parents[2] / "actions/service/oracle/wait_ready.sh"


class OracleStartupTests(unittest.TestCase):
    def startup(self, mode, budget="4"):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            shutil.copyfile(SCRIPT, root / "wait.sh")
            result = subprocess.run([bash_executable(), "-c", r'''
                timeout() { echo "$*" >> calls; shift 2; "$@"; }
                docker() {
                    case "$1" in
                    inspect)
                        [ "$MODE" != inspect-failure ] || return 1
                        if [ "$MODE" = exited ]; then echo exited; else echo running; fi;;
                    logs)
                        if [ "$MODE" = ready ] || { [ "$MODE" = final ] && [ "$SECONDS" -ge 4 ]; }; then
                            echo 'DATABASE IS READY TO USE'
                            for ((i=0; i<500; i++)); do echo 'later database output'; done
                        else echo 'database is not ready'; fi;;
                    stats) echo 'fixture diagnostics';;
                    esac
                }
                sleep() { SECONDS=$((SECONDS + $1)); }
                SECONDS=0
                source ./wait.sh oracle23-1521
            '''], cwd=root, capture_output=True, text=True, encoding="utf-8", timeout=15,
                env={**os.environ, "MODE": mode, "ORACLE_STARTUP_TIMEOUT": budget})
            logs = list((root / ".ci-diagnostics").glob("**/*.log"))
            calls = (root / "calls").read_text().splitlines() if (root / "calls").exists() else []
            return result, bool(logs), calls

    def test_ready_marker_survives_later_output(self):
        result, logs, calls = self.startup("ready")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertFalse(logs)
        self.assertTrue(calls)

    def test_final_poll_checks_readiness(self):
        result, _, _ = self.startup("final")
        self.assertEqual(0, result.returncode, result.stderr)

    def test_missing_readiness_is_bounded_and_retains_diagnostics(self):
        result, logs, calls = self.startup("never")
        self.assertEqual(1, result.returncode, result.stderr)
        self.assertIn("within 4s", result.stderr)
        self.assertTrue(logs)
        self.assertTrue(all(call.startswith("--kill-after=2s ") for call in calls))
        self.assertTrue(all(int(call.split()[1][:-1]) <= 10 for call in calls))

    def test_dead_container_or_failed_engine_is_not_treated_as_starting(self):
        for mode in ("exited", "inspect-failure"):
            with self.subTest(mode=mode):
                result, logs, _ = self.startup(mode)
                self.assertEqual(1, result.returncode, result.stderr)
                self.assertTrue(logs)
                self.assertNotIn("within 4s", result.stderr)

    def test_invalid_timeout_runs_no_docker_commands(self):
        result, _, calls = self.startup("ready", "invalid")
        self.assertEqual(1, result.returncode)
        self.assertEqual([], calls)


if __name__ == "__main__":
    unittest.main()
