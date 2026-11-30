import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "iginx/iginx_udf_path.sh"
READY = "IGinX is now in service......"


class UdfStartupTests(unittest.TestCase):
    def run_startup(self, output, stale=False):
        # Exercise the real startup script, delaying the launcher before it can
        # create its redirected log. No JVM or database service is needed.
        bash = shutil.which("bash")
        if os.name == "nt":
            bash = str(Path(shutil.which("git")).resolve().parents[1] / "bin/bash.exe")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sbin = root / "core/target/iginx-core-test/sbin"
            sbin.mkdir(parents=True)
            (sbin / "start_iginx.sh").write_text("#!/bin/sh\n" + output, encoding="utf-8")
            (root / "startup.sh").write_text(SCRIPT.read_text(encoding="utf-8"), encoding="utf-8")
            if stale:
                (root / "iginx-udf.log").write_text(READY + "\n", encoding="utf-8")
            result = subprocess.run(
                [bash, "-c", """
                    unset MSYSTEM
                    sh() {
                        case "$2" in
                            nohup*) (sleep 0.2; command sh "$@") & ;;
                            *) command sh "$@" ;;
                        esac
                    }
                    source ./startup.sh test
                """],
                cwd=root, env={**os.environ, "IGINX_START_TIMEOUT": "3"},
                capture_output=True, text=True, encoding="utf-8", timeout=35,
            )
            return result

    def test_waits_for_the_new_process_to_create_its_log(self):
        result = self.run_startup("echo '" + READY + "'\n")
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("IGinX started", result.stdout)

    def test_startup_without_ready_marker_fails(self):
        result = self.run_startup("echo 'startup failed'\n")
        self.assertNotEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("startup failed", result.stdout)

    def test_a_previous_process_ready_marker_cannot_pass_a_restart(self):
        result = self.run_startup("echo 'restart failed'\n", stale=True)
        self.assertNotEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("restart failed", result.stdout)

    def test_ready_marker_is_not_lost_when_more_logs_arrive(self):
        result = self.run_startup("echo '" + READY + "'\n" + "echo 'later log'\n" * 30)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("IGinX started", result.stdout)


if __name__ == "__main__":
    unittest.main()
